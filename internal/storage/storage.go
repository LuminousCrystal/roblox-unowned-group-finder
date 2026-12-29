package storage

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/LuminousCrystal/roblox-unowned-group-finder/internal/filter"
)

// Store is a concurrency-safe JSONL hit log with dedup + atomic CSV export.
type Store struct {
	mu     sync.Mutex
	path   string
	seen   map[int64]struct{}
	file   *os.File
	writer *bufio.Writer
	closed bool
}

// Open prepares (or creates) the JSONL store at path, loading existing hits.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	seen := make(map[int64]struct{})

	// Load existing IDs for dedup.
	if f, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for sc.Scan() {
			var g filter.Group
			if err := json.Unmarshal(sc.Bytes(), &g); err == nil && g.ID > 0 {
				seen[g.ID] = struct{}{}
			}
		}
		f.Close()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &Store{
		path:   path,
		seen:   seen,
		file:   f,
		writer: bufio.NewWriter(f),
	}, nil
}

// Add persists a group if not already seen. Returns true if it was new.
func (s *Store) Add(g filter.Group) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, errors.New("store closed")
	}
	if _, ok := s.seen[g.ID]; ok {
		return false, nil
	}
	b, err := json.Marshal(g)
	if err != nil {
		return false, err
	}
	if _, err := s.writer.Write(b); err != nil {
		return false, err
	}
	if err := s.writer.WriteByte('\n'); err != nil {
		return false, err
	}
	if err := s.writer.Flush(); err != nil {
		return false, err
	}
	s.seen[g.ID] = struct{}{}
	return true, nil
}

// Count returns the number of unique hits recorded.
func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.seen)
}

// Close flushes and closes the underlying file.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if err := s.writer.Flush(); err != nil {
		s.file.Close()
		return err
	}
	return s.file.Close()
}

// ExportCSV atomically writes a CSV snapshot of all stored groups to dst.
func (s *Store) ExportCSV(dst string) error {
	// Read from disk to guarantee we capture flushed data.
	if err := s.flush(); err != nil {
		return err
	}

	src, err := os.Open(s.path)
	if err != nil {
		return err
	}
	defer src.Close()

	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".gf-export-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { tmp.Close(); os.Remove(tmpName) }

	w := csv.NewWriter(tmp)
	if err := w.Write([]string{"group_id", "name", "members", "description"}); err != nil {
		cleanup()
		return err
	}

	sc := bufio.NewScanner(src)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		var g filter.Group
		if err := json.Unmarshal(sc.Bytes(), &g); err != nil {
			continue
		}
		rec := []string{
			strconv.FormatInt(g.ID, 10),
			g.Name,
			strconv.Itoa(g.Members),
			g.Description,
		}
		if err := w.Write(rec); err != nil {
			cleanup()
			return err
		}
	}
	if err := sc.Err(); err != nil {
		cleanup()
		return err
	}
	w.Flush()
	if err := w.Error(); err != nil {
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
	if err := os.Rename(tmpName, dst); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("rename export: %w", err)
	}
	return nil
}

func (s *Store) flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	return s.writer.Flush()
}

// Ensure io is referenced (kept for future streaming helpers).
var _ = io.EOF
