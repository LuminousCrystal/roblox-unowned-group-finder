package scanner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/config"
	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/filter"
	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/notify"
	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/storage"
)

// Scanner enumerates group IDs and persists matches.
type Scanner struct {
	cfg    *config.Config
	filter *filter.Filter
	store  *storage.Store
	client *Client
	stats  Stats
	done   *doneLog
	hits   *notify.DiscordWebhook

	webhookClient *http.Client
}

// Stats tracks runtime counters.
type Stats struct {
	Scanned atomic.Int64
	Matched atomic.Int64
	Errors  atomic.Int64
}

// New constructs a Scanner, building the proxy pool from cfg.Proxies.
func New(cfg *config.Config, st *storage.Store) (*Scanner, error) {
	var proxies []*Proxy
	for _, raw := range cfg.Proxies {
		p, err := NewProxy(raw)
		if err != nil {
			return nil, fmt.Errorf("proxy %q: %w", raw, err)
		}
		proxies = append(proxies, p)
	}

	// Direct fallback is always enabled so scans proceed if all proxies
	// are cooling down.
	pool := NewPool(proxies, true, StrategyLRU)

	client := NewClient(ClientOptions{
		Pool:       pool,
		RatePerSec: cfg.Rate,
		Burst:      1,
		MaxRetries: 3,
		Backoff:    200 * time.Millisecond,
		BackoffMax: 30 * time.Second,
	})

	flt, err := filter.New(filter.FilterConfig{
		Allow:          cfg.Keywords,
		AllowMode:      filter.MatchSubstring, // default; switch to MatchWord/MatchRegex if you want
		Deny:           cfg.Exclude,
		DenyMode:       filter.MatchSubstring,
		MinMembers:     cfg.MinMembers,
		RequireNoOwner: true,  // only unowned groups
		RequireOpen:    true,  // PublicEntryAllowed must be true
		SkipLocked:     true,  // skip IsLocked groups
		MatchDesc:      false, // match on Name only by default
	})
	if err != nil {
		return nil, fmt.Errorf("filter: %w", err)
	}

	outDir, err := cfg.ResolveOutDir()
	if err != nil {
		return nil, err
	}
	checked, err := openDoneLog(filepath.Join(outDir, "done.txt"), cfg.Fresh)
	if err != nil {
		return nil, fmt.Errorf("done log: %w", err)
	}

	return &Scanner{
		done:   checked,
		cfg:    cfg,
		filter: flt,
		store:  st,
		client: client,
		webhookClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}, nil
}

// Run executes the scan until the ID range is exhausted or ctx is cancelled.
func (s *Scanner) Run(ctx context.Context) error {
	ids, err := s.planIDs()
	if err != nil {
		return err
	}
	total := len(ids)
	todo := ids[:0]
	for _, id := range ids {
		if !s.done.seen[id] {
			todo = append(todo, id)
		}
	}
	ids = todo
	skipped := total - len(ids)
	if skipped > 0 {
		fmt.Printf("resuming: skipping %d IDs already checked\n", skipped)
	}
	if s.cfg.Webhook != "" {
		s.hits = notify.New(s.cfg.Webhook)
	}
	defer s.done.f.Close()
	jobs := make(chan int64)
	var wg sync.WaitGroup

	go func() {
		defer close(jobs)
		for _, id := range ids {
			select {
			case <-ctx.Done():
				return
			case jobs <- id:
			}
		}
	}()

	for i := 0; i < s.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				if ctx.Err() != nil {
					return
				}
				s.process(ctx, id)
			}
		}()
	}
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		t := time.NewTicker(300 * time.Millisecond)
		defer t.Stop()
		draw := func(frame int) {
			n, m, _ := s.Stats()
			n += int64(skipped)
			note := ""
			if s.client.Paused() {
				note = " (rate limited, waiting)"
			}
			fmt.Printf("\r\x1b[K%s %d/%d matched=%d%s", wormBar(n, int64(total), frame), n, total, m, note)
		}
		for frame := 0; ; frame++ {
			select {
			case <-stop:
				draw(frame)
				fmt.Println()
				return
			case <-t.C:
				draw(frame)
			}
		}
	}()

	wg.Wait()
	close(stop)
	<-finished
	if s.hits != nil {
		if err := s.hits.Close(context.Background()); err != nil {
			fmt.Println("webhook failed:", notify.Redact(err.Error()))
		}
	}
	return ctx.Err()
}

// Stats returns a snapshot of counters.
func (s *Scanner) Stats() (scanned, matched, errs int64) {
	return s.stats.Scanned.Load(), s.stats.Matched.Load(), s.stats.Errors.Load()
}

func (s *Scanner) planIDs() ([]int64, error) {
	n := s.cfg.End - s.cfg.Start + 1
	if n <= 0 {
		return nil, errors.New("empty id range")
	}
	const maxIDs = 5_000_000
	if n > maxIDs {
		return nil, fmt.Errorf("range too large (%d ids, max %d)", n, maxIDs)
	}
	ids := make([]int64, n)
	for i := int64(0); i < n; i++ {
		ids[i] = s.cfg.Start + i
	}
	if s.cfg.Mode == "random" {
		rand.New(rand.NewSource(time.Now().UnixNano())).Shuffle(len(ids), func(i, j int) {
			ids[i], ids[j] = ids[j], ids[i]
		})
	}
	return ids, nil
}

func (s *Scanner) process(ctx context.Context, id int64) {
	s.stats.Scanned.Add(1)
	g, err := s.client.FetchGroup(ctx, id)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.stats.Errors.Add(1)
			if s.cfg.Debug {
				fmt.Printf("\r\x1b[Kerror id=%d: %v\n", id, err)
			}
		}
		return
	}
	if g == nil || !s.filter.Match(*g) {
		s.done.add(id)
		return
	}
	added, err := s.store.Add(*g)
	if err != nil {
		s.stats.Errors.Add(1)
		return
	}
	if added {
		s.stats.Matched.Add(1)
		link := fmt.Sprintf("https://www.roblox.com/communities/%d", g.ID)
		line := fmt.Sprintf("found: %q (%d members) %s", g.Name, g.Members, link)
		fmt.Printf("\r\x1b[K%s\n", line)
		s.hits.Enqueue(line)
	}
	s.done.add(id)
}

// SendWebhook optionally posts a summary to a Discord-compatible webhook.
func (s *Scanner) SendWebhook(ctx context.Context) error {
	if s.cfg.Webhook == "" {
		return nil
	}
	scanned, matched, errs := s.Stats()
	body := map[string]any{
		"content": fmt.Sprintf(
			"groupfinder finished: scanned=%d matched=%d errors=%d unique=%d",
			scanned, matched, errs, s.store.Count()),
	}
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.Webhook, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.webhookClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook status %d", resp.StatusCode)
	}
	return nil
}
