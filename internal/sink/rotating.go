package sink

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"ingestkit/internal/record"
)

// rotating writes JSONL (optionally gzipped) into time-partitioned files, e.g.
//
//	./out/bulk/dt={date}/hr={hour}/part-{seq}.jsonl.gz
//
// Placeholders: {date} YYYY-MM-DD, {hour} HH (UTC), {seq} rotation counter.
// Files are closed (gzip trailer written) on rotation, so finished files are
// immediately usable by training / batch-labeling jobs.
type rotating struct {
	mu       sync.Mutex
	tmpl     string
	gz       bool
	maxBytes int64

	cur     *os.File
	bw      *bufio.Writer
	gw      *gzip.Writer
	curKey  string // date+hour of the open file
	written int64
	seq     int
}

func newRotating(raw json.RawMessage) (Sink, error) {
	var o struct {
		Path     string `json:"path"`
		Gzip     bool   `json:"gzip"`
		MaxBytes int64  `json:"max_file_bytes"`
	}
	if err := json.Unmarshal(raw, &o); err != nil || o.Path == "" {
		return nil, fmt.Errorf("rotating sink requires options.path")
	}
	if o.MaxBytes == 0 {
		o.MaxBytes = 256 << 20
	}
	return &rotating{tmpl: o.Path, gz: o.Gzip, maxBytes: o.MaxBytes}, nil
}

func (s *rotating) open(now time.Time) error {
	s.seq++
	// Unique per process start so restarts never overwrite earlier parts.
	seq := fmt.Sprintf("%d-%04d", time.Now().UnixNano()/1e6, s.seq)
	p := strings.NewReplacer("{date}", now.Format("2006-01-02"), "{hour}", now.Format("15"), "{seq}", seq).Replace(s.tmpl)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	s.cur, s.written = f, 0
	s.curKey = now.Format("2006-01-02T15")
	s.bw = bufio.NewWriterSize(f, 1<<20)
	if s.gz {
		s.gw = gzip.NewWriter(s.bw)
	}
	return nil
}

func (s *rotating) closeCur() error {
	if s.cur == nil {
		return nil
	}
	var first error
	keep := func(err error) {
		if first == nil {
			first = err
		}
	}
	if s.gw != nil {
		keep(s.gw.Close())
		s.gw = nil
	}
	keep(s.bw.Flush())
	keep(s.cur.Close())
	s.cur = nil
	return first
}

func (s *rotating) Write(_ context.Context, batch []record.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	if s.cur != nil && (s.curKey != now.Format("2006-01-02T15") || s.written >= s.maxBytes) {
		if err := s.closeCur(); err != nil {
			return err
		}
	}
	if s.cur == nil {
		if err := s.open(now); err != nil {
			return err
		}
	}
	for _, r := range batch {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		b = append(b, '\n')
		var w interface{ Write([]byte) (int, error) } = s.bw
		if s.gw != nil {
			w = s.gw
		}
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		s.written += int64(n)
	}
	if s.gw != nil {
		return s.gw.Flush()
	}
	return s.bw.Flush()
}

func (s *rotating) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCur()
}

func init() { Register("rotating", newRotating) }
