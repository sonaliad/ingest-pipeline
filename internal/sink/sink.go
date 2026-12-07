// Package sink defines where data leaves the pipeline. To target a company's
// database later, implement Sink (Postgres, ClickHouse, Kafka, S3, ...) and
// Register it. Writes receive batches; make them idempotent using Record.ID.
package sink

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"ingestkit/internal/record"
)

type Sink interface {
	// Write must be safe to retry with the same batch (upsert on Record.ID).
	Write(ctx context.Context, batch []record.Record) error
	Close() error
}

type Factory func(opts json.RawMessage) (Sink, error)

var registry = map[string]Factory{}

func Register(typ string, f Factory) { registry[typ] = f }

func New(typ string, opts json.RawMessage) (Sink, error) {
	f, ok := registry[typ]
	if !ok {
		return nil, fmt.Errorf("unknown sink type %q", typ)
	}
	return f(opts)
}

// ---- stdout ---------------------------------------------------------------

type stdout struct{ mu sync.Mutex }

func (s *stdout) Write(_ context.Context, batch []record.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	enc := json.NewEncoder(os.Stdout)
	for _, r := range batch {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}
func (s *stdout) Close() error { return nil }

// ---- jsonl file -----------------------------------------------------------

type jsonl struct {
	mu sync.Mutex
	f  *os.File
	w  *bufio.Writer
}

func newJSONL(opts json.RawMessage) (Sink, error) {
	var o struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(opts, &o); err != nil || o.Path == "" {
		return nil, fmt.Errorf("jsonl sink requires options.path")
	}
	if err := os.MkdirAll(filepath.Dir(o.Path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(o.Path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &jsonl{f: f, w: bufio.NewWriterSize(f, 1<<20)}, nil
}

func (s *jsonl) Write(_ context.Context, batch []record.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range batch {
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		s.w.Write(b)
		s.w.WriteByte('\n')
	}
	return s.w.Flush()
}

func (s *jsonl) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.w.Flush()
	return s.f.Close()
}

func init() {
	Register("stdout", func(json.RawMessage) (Sink, error) { return &stdout{}, nil })
	Register("jsonl", newJSONL)
}
