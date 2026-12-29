package scanner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/filter"
)

// userAgents rotates per request to reduce fingerprinting.
var userAgents = []string{
	"groupfinder/1.0 (+https://github.com/LuminousCrystal/roblox-unowned-group-finder)",
	"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
	"Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
}

// Client fetches group metadata with proxy rotation, rate limiting, and retries.
type Client struct {
	pool       *Pool
	limiter    *KeyedLimiter
	httpByKey  sync.Map // proxyKey -> *http.Client
	maxRetries int
	backoff    time.Duration
	backoffMax time.Duration
	nowFn      func() time.Time
	rng        *rand.Rand
	rngMu      sync.Mutex

	cooldown   time.Duration // wait step added after each 429
	strikes    atomic.Int64  // 429 pauses since the last success
	pauseUntil atomic.Int64  // unix nanos; shared by all workers
}

// ClientOptions configures a Client.
type ClientOptions struct {
	Pool       *Pool
	RatePerSec float64       // per-proxy token bucket refill rate; <=0 disables
	Burst      int           // per-proxy burst; defaults to max(1, ceil(RatePerSec))
	MaxRetries int           // extra attempts after the first; default 3
	Backoff    time.Duration // base backoff; default 200ms
	BackoffMax time.Duration // cap; default 30s
}

// NewClient builds a Client from options.
func NewClient(opt ClientOptions) *Client {
	if opt.MaxRetries <= 0 {
		opt.MaxRetries = 3
	}
	if opt.Backoff <= 0 {
		opt.Backoff = 200 * time.Millisecond
	}
	if opt.BackoffMax <= 0 {
		opt.BackoffMax = 30 * time.Second
	}
	burst := opt.Burst
	if burst <= 0 {
		burst = 1
		if opt.RatePerSec > 0 {
			burst = int(opt.RatePerSec)
			if burst < 1 {
				burst = 1
			}
		}
	}
	return &Client{
		pool:       opt.Pool,
		limiter:    NewKeyedLimiter(opt.RatePerSec, burst),
		maxRetries: opt.MaxRetries,
		backoff:    opt.Backoff,
		backoffMax: opt.BackoffMax,
		cooldown:   5 * time.Second,
		nowFn:      time.Now,
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// FetchGroup retrieves a Roblox group by ID.
// Returns (nil, nil) when the group does not exist (404).
// Returns (nil, ErrBlocked) when a 403/WAF HTML page is served.
func (c *Client) FetchGroup(ctx context.Context, id int64) (*filter.Group, error) {
	url := fmt.Sprintf("https://groups.roblox.com/v1/groups/%d", id)

	var lastErr error
	waitBudget := 60 * time.Second
	start := c.nowFn()
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !sleepCtx(ctx, time.Until(time.Unix(0, c.pauseUntil.Load()))) {
			return nil, ctx.Err()
		}
		proxy, wait, err := c.pool.Acquire(ctx)
		if err != nil {
			// No proxy available; wait if possible, else fail.
			if wait > 0 {
				if c.nowFn().Sub(start) > waitBudget {
					return nil, fmt.Errorf("no proxy available (budget %s exceeded)", waitBudget)
				}
				if !sleepCtx(ctx, wait) {
					return nil, ctx.Err()
				}
				attempt--
				continue
			}
			return nil, err
		}
		key := proxyKey(proxy)
		if err := c.limiter.Wait(ctx, key); err != nil {
			return nil, err
		}

		g, retryable, retryAfter, err := c.doOnce(ctx, proxy, url)
		now := c.nowFn()

		if (err == nil && g != nil) || errors.Is(err, errNotFound) {
			c.strikes.Store(0) // Roblox is answering again
		}

		if err == nil && g != nil {
			if proxy != nil {
				proxy.MarkSuccess(now)
			}
			return g, nil
		}
		if errors.Is(err, errNotFound) {
			// 404 is healthy: group doesn't exist.
			if proxy != nil {
				proxy.MarkSuccess(now)
			}
			return nil, nil
		}
		if errors.Is(err, ErrBlocked) {
			// 403/WAF: treat as proxy-health event, do not retry same proxy.
			if proxy != nil {
				proxy.MarkFailure(now, c.backoff*5)
			}
			lastErr = err
			continue
		}
		if !retryable {
			return nil, err
		}
		if errors.Is(err, errRateLimited) {
			// Wait longer each time: 5s, 10s, 15s ... up to 60s, and keep
			// trying this ID until Roblox answers or you press Ctrl+C.
			c.backOff(now, retryAfter)
			attempt--
			continue
		}

		// Retryable error (429, 5xx, network).
		if proxy != nil {
			proxy.MarkFailure(now, c.backoff)
		}
		lastErr = err

		delay := retryAfter
		if delay <= 0 {
			delay = Backoff(c.backoff, c.backoffMax, attempt)
		}
		if !sleepCtx(ctx, delay) {
			return nil, ctx.Err()
		}
	}
	if lastErr == nil {
		lastErr = errors.New("exhausted retries")
	}
	return nil, lastErr
}

// ErrBlocked indicates a 403 or WAF HTML response.
var ErrBlocked = errors.New("blocked by WAF/403")

// errNotFound is an internal sentinel for 404.
var errNotFound = errors.New("not found")

var errRateLimited = errors.New("429 rate limited")

// backOff pauses all workers. Several 429s during one pause count once.
func (c *Client) backOff(now time.Time, retryAfter time.Duration) {
	until := c.pauseUntil.Load()
	if now.UnixNano() < until {
		return
	}
	d := min(c.cooldown*time.Duration(c.strikes.Load()+1), time.Minute)
	d = max(d, retryAfter)
	if c.pauseUntil.CompareAndSwap(until, now.Add(d).UnixNano()) {
		c.strikes.Add(1)
	}
}

// Paused reports whether the client is waiting out a rate limit.
func (c *Client) Paused() bool { return time.Now().UnixNano() < c.pauseUntil.Load() }

// doOnce performs a single attempt through the given proxy (nil = direct).
func (c *Client) doOnce(ctx context.Context, p *Proxy, url string) (
	g *filter.Group, retryable bool, retryAfter time.Duration, err error) {

	hc := c.httpClientFor(p)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, 0, err
	}
	req.Header.Set("User-Agent", c.pickUA())
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		// Network errors: retryable.
		return nil, true, 0, err
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
	}()

	switch {
	case resp.StatusCode == http.StatusOK:
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return nil, true, 0, err
		}
		// Guard against WAF HTML masquerading as 200.
		if looksLikeHTML(resp.Header.Get("Content-Type"), body) {
			return nil, false, 0, fmt.Errorf("%w: html response", ErrBlocked)
		}
		var payload struct {
			ID          int64  `json:"id"`
			Name        string `json:"name"`
			Description string `json:"description"`
			MemberCount int    `json:"memberCount"`
			Owner       *struct {
				ID               int64  `json:"userId"`
				Username         string `json:"username"`
				DisplayName      string `json:"displayName"`
				HasVerifiedBadge bool   `json:"hasVerifiedBadge"`
			} `json:"owner"`
			PublicEntryAllowed bool `json:"publicEntryAllowed"`
			IsLocked           bool `json:"isLocked"`
			Errors             []struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"errors,omitempty"`
		}
		if err := json.Unmarshal(body, &payload); err != nil {
			return nil, false, 0, fmt.Errorf("decode group %s: %w", url, err)
		}
		if len(payload.Errors) > 0 {
			return nil, true, 0, fmt.Errorf("api error on %s: %s", url, payload.Errors[0].Message)
		}
		if payload.ID == 0 {
			return nil, true, 0, fmt.Errorf("empty group payload for %s", url)
		}
		var owner *filter.Owner
		if payload.Owner != nil {
			owner = &filter.Owner{
				ID:               payload.Owner.ID,
				Username:         payload.Owner.Username,
				DisplayName:      payload.Owner.DisplayName,
				HasVerifiedBadge: payload.Owner.HasVerifiedBadge,
			}
		}
		return &filter.Group{
			ID:                 payload.ID,
			Name:               payload.Name,
			Description:        payload.Description,
			Members:            payload.MemberCount,
			Owner:              owner,
			PublicEntryAllowed: payload.PublicEntryAllowed,
			IsLocked:           payload.IsLocked,
		}, false, 0, nil

	case resp.StatusCode == http.StatusNotFound, resp.StatusCode == http.StatusBadRequest:
		return nil, false, 0, errNotFound

	case resp.StatusCode == http.StatusTooManyRequests:
		ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), c.nowFn())
		if !ok {
			ra = 0
		}
		return nil, true, ra, errRateLimited

	case resp.StatusCode == http.StatusForbidden:
		return nil, false, 0, fmt.Errorf("%w: 403", ErrBlocked)

	case resp.StatusCode >= 500:
		// 5xx: retryable, but only if HTML check passes (WAF often 5xx).
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		if looksLikeHTML(resp.Header.Get("Content-Type"), body) {
			return nil, false, 0, fmt.Errorf("%w: 5xx html", ErrBlocked)
		}
		return nil, true, 0, fmt.Errorf("server error %d", resp.StatusCode)

	default:
		return nil, false, 0, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
}

func looksLikeHTML(ctype string, body []byte) bool {
	if strings.Contains(strings.ToLower(ctype), "text/html") {
		return true
	}
	trimmed := strings.TrimSpace(string(body))
	lower := strings.ToLower(trimmed)
	return strings.HasPrefix(lower, "<!doctype html") || strings.HasPrefix(lower, "<html")
}

func (c *Client) pickUA() string {
	c.rngMu.Lock()
	defer c.rngMu.Unlock()
	return userAgents[c.rng.Intn(len(userAgents))]
}

// httpClientFor lazily builds and caches an *http.Client per proxy key.
func (c *Client) httpClientFor(p *Proxy) *http.Client {
	key := proxyKey(p)
	if v, ok := c.httpByKey.Load(key); ok {
		return v.(*http.Client)
	}
	tr, err := TransportFor(p, 4)
	if err != nil {
		// Fallback to a direct client rather than panicking.
		tr, _ = TransportFor(nil, 4)
	}
	hc := &http.Client{
		Transport: tr,
		Timeout:   20 * time.Second,
	}
	actual, _ := c.httpByKey.LoadOrStore(key, hc)
	return actual.(*http.Client)
}

func proxyKey(p *Proxy) string {
	if p == nil {
		return "__direct__"
	}
	return p.String()
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// --- KeyedLimiter: one token bucket per proxy key ---

// KeyedLimiter enforces a token-bucket rate limit keyed by proxy.
type KeyedLimiter struct {
	rate  float64
	burst int
	mu    sync.Mutex
	m     map[string]*bucket
	nowFn func() time.Time
}

type bucket struct {
	tokens   float64
	lastFill time.Time
}

// NewKeyedLimiter creates a limiter. rate<=0 disables limiting.
func NewKeyedLimiter(ratePerSec float64, burst int) *KeyedLimiter {
	if burst <= 0 {
		burst = 1
	}
	return &KeyedLimiter{
		rate:  ratePerSec,
		burst: burst,
		m:     make(map[string]*bucket),
		nowFn: time.Now,
	}
}

// Wait blocks until a token is available for key or ctx is cancelled.
func (k *KeyedLimiter) Wait(ctx context.Context, key string) error {
	if k.rate <= 0 {
		return ctx.Err()
	}
	key = hashKey(key)
	for {
		now := k.nowFn()
		k.mu.Lock()
		b, ok := k.m[key]
		if !ok {
			b = &bucket{tokens: float64(k.burst), lastFill: now}
			k.m[key] = b
		}
		// Refill.
		elapsed := now.Sub(b.lastFill).Seconds()
		if elapsed > 0 {
			b.tokens += elapsed * k.rate
			if b.tokens > float64(k.burst) {
				b.tokens = float64(k.burst)
			}
			b.lastFill = now
		}
		if b.tokens >= 1 {
			b.tokens -= 1
			k.mu.Unlock()
			return ctx.Err()
		}
		need := (1 - b.tokens) / k.rate
		k.mu.Unlock()
		if !sleepCtx(ctx, time.Duration(need*float64(time.Second))) {
			return ctx.Err()
		}
	}
}

// hashKey hides credentials and bounds key size.
func hashKey(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}
