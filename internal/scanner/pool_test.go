package scanner

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestResumeIDs_Sequential(t *testing.T) {
	c := &Checkpoint{
		NextID: 5,
		Done: map[int64]struct{}{
			1: {}, 2: {}, 3: {}, 4: {},
		},
	}
	got := ResumeIDs(c, 1, 8, "sequential")
	want := []int64{5, 6, 7, 8}
	if !equalInt64(got, want) {
		t.Fatalf("ResumeIDs = %v, want %v", got, want)
	}
}

func TestResumeIDs_Random(t *testing.T) {
	c := &Checkpoint{
		Done: map[int64]struct{}{2: {}, 4: {}},
	}
	got := ResumeIDs(c, 1, 5, "random")
	want := []int64{1, 3, 5}
	if !equalInt64(got, want) {
		t.Fatalf("ResumeIDs = %v, want %v", got, want)
	}
}

func TestResumeIDs_NilCheckpoint(t *testing.T) {
	got := ResumeIDs(nil, 1, 3, "sequential")
	want := []int64{1, 2, 3}
	if !equalInt64(got, want) {
		t.Fatalf("ResumeIDs = %v, want %v", got, want)
	}
}

func TestResumeIDs_AllDone(t *testing.T) {
	c := &Checkpoint{
		NextID: 4,
		Done:   map[int64]struct{}{1: {}, 2: {}, 3: {}},
	}
	got := ResumeIDs(c, 1, 3, "sequential")
	if len(got) != 0 {
		t.Fatalf("expected nothing remaining, got %v", got)
	}
}

func TestCheckpointSaveLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ckpt.json")
	cs := NewCheckpointStore(path)

	in := &Checkpoint{
		NextID:     7,
		Done:       map[int64]struct{}{1: {}, 2: {}, 6: {}},
		Mode:       "sequential",
		RangeStart: 1,
		RangeEnd:   10,
	}
	if err := cs.Save(in); err != nil {
		t.Fatalf("Save: %v", err)
	}
	out, err := cs.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if out == nil {
		t.Fatal("Load returned nil")
	}
	if out.NextID != in.NextID {
		t.Fatalf("NextID = %d, want %d", out.NextID, in.NextID)
	}
	if out.Mode != in.Mode {
		t.Fatalf("Mode = %q, want %q", out.Mode, in.Mode)
	}
	if out.RangeStart != in.RangeStart || out.RangeEnd != in.RangeEnd {
		t.Fatalf("Range = [%d,%d], want [%d,%d]",
			out.RangeStart, out.RangeEnd, in.RangeStart, in.RangeEnd)
	}
	if len(out.Done) != len(in.Done) {
		t.Fatalf("Done size = %d, want %d", len(out.Done), len(in.Done))
	}
	for id := range in.Done {
		if _, ok := out.Done[id]; !ok {
			t.Fatalf("missing id %d after reload", id)
		}
	}
}

func TestCheckpointMissingFile(t *testing.T) {
	dir := t.TempDir()
	cs := NewCheckpointStore(filepath.Join(dir, "does-not-exist.json"))
	out, err := cs.Load()
	if err != nil {
		t.Fatalf("Load on missing file should not error: %v", err)
	}
	if out != nil {
		t.Fatalf("expected nil checkpoint, got %+v", out)
	}
}

func TestCheckpointCorrupt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ckpt.json")
	cs := NewCheckpointStore(path)
	if err := os.WriteFile(path, []byte("not json at all"), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := cs.Load()
	if err != nil {
		t.Fatalf("Load should tolerate garbage: %v", err)
	}
	if out != nil {
		t.Fatalf("expected nil checkpoint, got %+v", out)
	}
}

func TestCheckpointRemove(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ckpt.json")
	cs := NewCheckpointStore(path)
	if err := cs.Save(&Checkpoint{NextID: 1, Done: map[int64]struct{}{}}); err != nil {
		t.Fatal(err)
	}
	if err := cs.Remove(); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("expected file removed, stat err=%v", err)
	}
	// Removing again is fine.
	if err := cs.Remove(); err != nil {
		t.Fatalf("second Remove: %v", err)
	}
}

func TestPoolProcessesAll(t *testing.T) {
	dir := t.TempDir()
	store := NewCheckpointStore(filepath.Join(dir, "ckpt.json"))
	ck := &Checkpoint{Done: map[int64]struct{}{}, Mode: "sequential", RangeStart: 1, RangeEnd: 5}

	var count atomic.Int64
	handler := func(ctx context.Context, id int64) error {
		count.Add(1)
		return nil
	}
	p := NewWorkerPool(WorkerPoolOptions{
		Workers:    3,
		Handler:    handler,
		Store:      store,
		Checkpoint: ck,
		SaveEvery:  10 * time.Millisecond,
	})
	ids := []int64{1, 2, 3, 4, 5}
	if err := p.Run(context.Background(), ids); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := count.Load(); got != 5 {
		t.Fatalf("processed = %d, want 5", got)
	}

	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("Load after run: %v", err)
	}
	if loaded == nil || len(loaded.Done) != 5 {
		t.Fatalf("checkpoint Done = %v, want 5 entries", loaded)
	}
	if loaded.NextID != 6 {
		t.Fatalf("NextID = %d, want 6", loaded.NextID)
	}
}

func TestPoolGracefulCancel(t *testing.T) {
	dir := t.TempDir()
	store := NewCheckpointStore(filepath.Join(dir, "ckpt.json"))
	ck := &Checkpoint{Done: map[int64]struct{}{}, Mode: "sequential", RangeStart: 1, RangeEnd: 5}

	ctx, cancel := context.WithCancel(context.Background())
	var count atomic.Int64
	handler := func(ctx context.Context, id int64) error {
		count.Add(1)
		if id == 2 {
			cancel() // trigger graceful stop mid-run
		}
		return nil
	}
	p := NewWorkerPool(WorkerPoolOptions{
		Workers:    1,
		Handler:    handler,
		Store:      store,
		Checkpoint: ck,
		SaveEvery:  10 * time.Millisecond,
	})
	ids := []int64{1, 2, 3, 4, 5}
	_ = p.Run(ctx, ids)

	loaded, err := store.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded == nil {
		t.Fatal("checkpoint nil after graceful stop")
	}
	if len(loaded.Done) < 1 {
		t.Fatalf("expected at least 1 done id, got %v", loaded.Done)
	}
	remaining := ResumeIDs(loaded, 1, 5, "sequential")
	if len(remaining)+len(loaded.Done) != 5 {
		t.Fatalf("remaining=%v done=%v overlap", remaining, loaded.Done)
	}
}

func TestPoolResumeContinues(t *testing.T) {
	dir := t.TempDir()
	store := NewCheckpointStore(filepath.Join(dir, "ckpt.json"))

	// Simulate a partial checkpoint.
	ck := &Checkpoint{
		NextID:     3,
		Done:       map[int64]struct{}{1: {}, 2: {}},
		Mode:       "sequential",
		RangeStart: 1,
		RangeEnd:   5,
	}
	if err := store.Save(ck); err != nil {
		t.Fatal(err)
	}

	// Resume.
	loaded, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	ids := ResumeIDs(loaded, 1, 5, "sequential")
	want := []int64{3, 4, 5}
	if !equalInt64(ids, want) {
		t.Fatalf("resume ids = %v, want %v", ids, want)
	}

	var seen atomic.Int64
	handler := func(ctx context.Context, id int64) error {
		seen.Add(1)
		return nil
	}
	p := NewWorkerPool(WorkerPoolOptions{
		Workers:    2,
		Handler:    handler,
		Store:      store,
		Checkpoint: loaded,
		SaveEvery:  10 * time.Millisecond,
	})
	if err := p.Run(context.Background(), ids); err != nil {
		t.Fatalf("Run resume: %v", err)
	}
	if got := seen.Load(); got != 3 {
		t.Fatalf("processed = %d, want 3", got)
	}

	final, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(final.Done) != 5 {
		t.Fatalf("Done = %d, want 5", len(final.Done))
	}
	if final.NextID != 6 {
		t.Fatalf("NextID = %d, want 6", final.NextID)
	}
}

func equalInt64(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
