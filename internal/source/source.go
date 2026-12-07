// Package source defines how data enters the pipeline. Add a new source by
// implementing Source and calling Register in an init().
package source

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"ingestkit/internal/record"
)

// Emit hands a record to the pipeline. It blocks when the queue is full.
type Emit func(ctx context.Context, r record.Record) error

type Source interface {
	Name() string
	// Run blocks until ctx is cancelled or the source is finished (e.g. a
	// one-shot file load). Returning nil means clean completion.
	Run(ctx context.Context, emit Emit) error
}

type Factory func(name string, opts json.RawMessage) (Source, error)

var registry = map[string]Factory{}

func Register(typ string, f Factory) { registry[typ] = f }

func New(typ, name string, opts json.RawMessage) (Source, error) {
	f, ok := registry[typ]
	if !ok {
		return nil, fmt.Errorf("unknown source type %q", typ)
	}
	return f(name, opts)
}

// NewRecord builds a record with ID and timestamp filled in.
func NewRecord(src string, payload json.RawMessage, meta map[string]string) record.Record {
	return record.Record{
		ID:         record.NewID(src, payload),
		Source:     src,
		ReceivedAt: time.Now().UTC(),
		Payload:    payload,
		Meta:       meta,
	}
}

// SplitJSON accepts a JSON array, a single object, or NDJSON/concatenated
// objects, and returns each element as raw JSON.
func SplitJSON(data []byte) ([]json.RawMessage, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, nil
	}
	if data[0] == '[' {
		var arr []json.RawMessage
		if err := json.Unmarshal(data, &arr); err != nil {
			return nil, err
		}
		return arr, nil
	}
	var out []json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		var m json.RawMessage
		if err := dec.Decode(&m); err == io.EOF {
			return out, nil
		} else if err != nil {
			return out, err
		}
		out = append(out, m)
	}
}
