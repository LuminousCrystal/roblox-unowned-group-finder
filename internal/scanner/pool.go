package scanner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Checkpoint is the resumable state of a scan.
type Checkpoint struct {
	NextID     int64              `json:"next_id"`
	Done       map[int64]struct{} `json:"done,omitempty"`
	UpdatedAt  time.Time          `json:"updated_at"`
	Mode       string             `json:"mode"`
	RangeStart int64              `json:"range_start"`
	RangeEnd   int64              `json:"range_end"`
}

// CheckpointStore persists a Checkpoint atomically.
type CheckpointStore struct {
	path string
	mu   sync.Mutex
}

func NewCheckpointStore(path string) *CheckpointStore {
	return &CheckpointStore{path: path}
}

func (cs *CheckpointStore) Load() (*Checkpoint, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	f, err := os.Open(cs.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var c Checkpoint
	if err := json.NewDecoder(bufio.NewReader(f)).Decode(&c); err != nil {
		return nil, nil
	}
	if c.Done == nil {
		c.Done = make(map[int64]struct{})
	}
	return &c, nil
}

func (cs *CheckpointStore) Save(c *Checkpoint) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	c.UpdatedAt = time.Now().UTC()
	if err := os.MkdirAll(filepath.Dir(cs.path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(cs.path), ".gf-ckpt-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { tmp.Close(); os.Remove(tmpName) }

	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	if err := enc.Encode(c); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, cs.path); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("rename checkpoint: %w", err)
	}
	return nil
}

func (cs *CheckpointStore) Remove() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	err := os.Remove(cs.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// WorkerPool runs ids through a handler with bounded concurrency and
// checkpointing. (Distinct from Pool, the proxy pool in proxy.go.)
type WorkerPool struct {
	workers   int
	handler   func(ctx context.Context, id int64) error
	store     *CheckpointStore
	ckptMu    sync.Mutex
	ckpt      *Checkpoint
	processed atomic.Int64
	saveEvery time.Duration
}

type WorkerPoolOptions struct {
	Workers    int
	Handler    func(ctx context.Context, id int64) error
	Store      *CheckpointStore
	Checkpoint *Checkpoint
	SaveEvery  time.Duration
}

func NewWorkerPool(opt WorkerPoolOptions) *WorkerPool {
	if opt.Workers < 1 {
		opt.Workers = 1
	}
	if opt.SaveEvery <= 0 {
		opt.SaveEvery = 2 * time.Second
	}
	if opt.Checkpoint == nil {
		opt.Checkpoint = &Checkpoint{Done: make(map[int64]struct{})}
	}
	if opt.Checkpoint.Done == nil {
		opt.Checkpoint.Done = make(map[int64]struct{})
	}
	return &WorkerPool{
		workers:   opt.Workers,
		handler:   opt.Handler,
		store:     opt.Store,
		ckpt:      opt.Checkpoint,
		saveEvery: opt.SaveEvery,
	}
}

func (p *WorkerPool) Processed() int64 { return p.processed.Load() }

func (p *WorkerPool) Run(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	jobs := make(chan int64)
	var wg sync.WaitGroup

	stopFlush := make(chan struct{})
	flushDone := make(chan struct{})
	go func() {
		defer close(flushDone)
		t := time.NewTicker(p.saveEvery)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopFlush:
				return
			case <-t.C:
				_ = p.saveLocked()
			}
		}
	}()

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

	for i := 0; i < p.workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				if ctx.Err() != nil {
					return
				}
				_ = p.handler(ctx, id)
				p.markDone(id)
				p.processed.Add(1)
			}
		}()
	}
	wg.Wait()
	close(stopFlush)
	<-flushDone

	if p.store != nil {
		if err := p.saveLocked(); err != nil {
			return fmt.Errorf("save checkpoint: %w", err)
		}
	}
	return ctx.Err()
}

func (p *WorkerPool) markDone(id int64) {
	p.ckptMu.Lock()
	defer p.ckptMu.Unlock()
	p.ckpt.Done[id] = struct{}{}
	if id >= p.ckpt.NextID {
		p.ckpt.NextID = id + 1
	}
}

func (p *WorkerPool) saveLocked() error {
	if p.store == nil {
		return nil
	}
	p.ckptMu.Lock()
	snapshot := &Checkpoint{
		NextID:     p.ckpt.NextID,
		Done:       make(map[int64]struct{}, len(p.ckpt.Done)),
		UpdatedAt:  p.ckpt.UpdatedAt,
		Mode:       p.ckpt.Mode,
		RangeStart: p.ckpt.RangeStart,
		RangeEnd:   p.ckpt.RangeEnd,
	}
	for id := range p.ckpt.Done {
		snapshot.Done[id] = struct{}{}
	}
	p.ckptMu.Unlock()
	return p.store.Save(snapshot)
}

// ResumeIDs returns the slice of IDs to process given a prior checkpoint.
func ResumeIDs(c *Checkpoint, start, end int64, mode string) []int64 {
	if c == nil {
		c = &Checkpoint{Done: map[int64]struct{}{}}
	}
	out := make([]int64, 0, end-start+1)
	for id := start; id <= end; id++ {
		if _, ok := c.Done[id]; ok {
			continue
		}
		if mode == "sequential" && id < c.NextID {
			continue
		}
		out = append(out, id)
	}
	return out
}
