package scanner

import (
	"bufio"
	"os"
	"strconv"
	"sync"
)

// doneLog records checked IDs so a later run can skip them.
type doneLog struct {
	mu   sync.Mutex
	seen map[int64]bool
	f    *os.File
}

func openDoneLog(path string, fresh bool) (*doneLog, error) {
	d := &doneLog{seen: map[int64]bool{}}
	flags := os.O_CREATE | os.O_APPEND | os.O_WRONLY
	if fresh {
		flags |= os.O_TRUNC
	} else if old, err := os.Open(path); err == nil {
		sc := bufio.NewScanner(old)
		for sc.Scan() {
			if id, err := strconv.ParseInt(sc.Text(), 10, 64); err == nil {
				d.seen[id] = true
			}
		}
		old.Close()
		if err := sc.Err(); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(path, flags, 0o644)
	d.f = f
	return d, err
}

func (d *doneLog) add(id int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, _ = d.f.WriteString(strconv.FormatInt(id, 10) + "\n")
}
