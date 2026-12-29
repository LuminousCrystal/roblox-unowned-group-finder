package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

// DiscordWebhook posts to a Discord-compatible webhook URL.
type DiscordWebhook struct {
	URL      string
	Username string
	Client   *http.Client

	// Batch tuning.
	FlushEvery time.Duration // default 2s
	MaxBatch   int           // default 10 lines per message

	mu       sync.Mutex
	buf      []string
	closed   bool
	stopCh   chan struct{}
	doneCh   chan struct{}
	redact   *regexp.Regexp
	inflight sync.WaitGroup
}

// New creates a notifier and starts its background flusher.
func New(url string) *DiscordWebhook {
	w := &DiscordWebhook{
		URL:        url,
		Username:   "groupfinder",
		Client:     &http.Client{Timeout: 10 * time.Second},
		FlushEvery: 2 * time.Second,
		MaxBatch:   10,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		redact:     regexp.MustCompile(`https?://[^\s]+`),
	}
	go w.flushLoop()
	return w
}

// Redact replaces any http(s) URLs in s with "***".
// Webhook URLs look like credentials to Discord; we never log them.
func Redact(s string) string {
	re := regexp.MustCompile(`https?://[^\s]+`)
	return re.ReplaceAllString(s, "***")
}

// Enqueue buffers a notification line for the next flush.
func (w *DiscordWebhook) Enqueue(line string) {
	if w == nil || w.URL == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	w.buf = append(w.buf, line)
	if len(w.buf) >= w.MaxBatch {
		batch := w.buf
		w.buf = nil
		w.send(batch)
	}
}

// send delivers a batch in the background; Close waits for it.
func (w *DiscordWebhook) send(batch []string) {
	w.inflight.Add(1)
	go func() {
		defer w.inflight.Done()
		_ = w.sendBatch(context.Background(), batch)
	}()
}

// Close flushes remaining buffered lines and stops the flusher.
func (w *DiscordWebhook) Close(ctx context.Context) error {
	if w == nil || w.URL == "" {
		return nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	batch := w.buf
	w.buf = nil
	w.mu.Unlock()

	close(w.stopCh)
	<-w.doneCh
	defer w.inflight.Wait()

	if len(batch) > 0 {
		return w.sendBatch(ctx, batch)
	}
	return nil
}

func (w *DiscordWebhook) flushLoop() {
	defer close(w.doneCh)
	t := time.NewTicker(w.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-w.stopCh:
			return
		case <-t.C:
			w.mu.Lock()
			if len(w.buf) == 0 {
				w.mu.Unlock()
				continue
			}
			batch := w.buf
			w.buf = nil
			w.mu.Unlock()
			w.send(batch)
		}
	}
}

func (w *DiscordWebhook) sendBatch(ctx context.Context, lines []string) error {
	if len(lines) == 0 {
		return nil
	}
	payload := map[string]any{
		"username": w.Username,
		"content":  strings.Join(lines, "\n"),
		// group names must not be able to ping anyone
		"allowed_mentions": map[string]any{"parse": []string{}},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return w.postWithRetry(ctx, b)
}

// postWithRetry performs the POST with retries on 429/5xx and Retry-After.
func (w *DiscordWebhook) postWithRetry(ctx context.Context, body []byte) error {
	const maxAttempts = 4
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := w.Client.Do(req)
		if err != nil {
			lastErr = err
			sleep(ctx, backoffFor(attempt))
			continue
		}
		// Drain a bit so connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 2048))
		resp.Body.Close()

		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			return nil
		case resp.StatusCode == 429:
			// Discord sends retry_after (seconds, float) in JSON or Retry-After header.
			delay := retryAfterFromResponse(resp)
			if delay <= 0 {
				delay = backoffFor(attempt)
			}
			lastErr = fmt.Errorf("429 rate limited (will retry in %s)", delay)
			sleep(ctx, delay)
			continue
		case resp.StatusCode >= 500:
			lastErr = fmt.Errorf("webhook 5xx: %d", resp.StatusCode)
			sleep(ctx, backoffFor(attempt))
			continue
		default:
			// 4xx other than 429 is fatal — don't retry.
			return fmt.Errorf("webhook status %d", resp.StatusCode)
		}
	}
	if lastErr == nil {
		lastErr = errors.New("webhook: exhausted retries")
	}
	log.Printf("webhook failed: %s", Redact(lastErr.Error()))
	return lastErr
}

func backoffFor(attempt int) time.Duration {
	d := 500 * time.Millisecond * time.Duration(1<<attempt)
	if d > 10*time.Second {
		d = 10 * time.Second
	}
	return d
}

func retryAfterFromResponse(resp *http.Response) time.Duration {
	if v := resp.Header.Get("Retry-After"); v != "" {
		// Try delta-seconds first.
		var secs float64
		if _, err := fmt.Sscanf(v, "%f", &secs); err == nil && secs > 0 {
			return time.Duration(secs * float64(time.Second))
		}
	}
	// Discord also sends {"retry_after": 1.23} in body; not parsed here to
	// keep the response reader bounded. Header is enough for our use.
	return 0
}

func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
