// Package blob stores large payloads (HTML/DOM, screenshots) outside the
// record stream. Records carry a small Ref instead, which keeps queue memory
// and sink batches small. Add S3/GCS by implementing Store and calling Register.
package blob

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// Ref is what replaces the heavy field inside a record payload.
type Ref struct {
	URI    string `json:"blob_uri"`
	Size   int    `json:"size"`
	SHA256 string `json:"sha256"`
}

type Store interface {
	// Put must be idempotent: the same bytes yield the same Ref.
	Put(ctx context.Context, data []byte, ext string) (Ref, error)
}

type Factory func(opts json.RawMessage) (Store, error)

var registry = map[string]Factory{}

func Register(typ string, f Factory) { registry[typ] = f }

func New(typ string, opts json.RawMessage) (Store, error) {
	f, ok := registry[typ]
	if !ok {
		return nil, fmt.Errorf("unknown blob store type %q", typ)
	}
	return f(opts)
}

// ---- local filesystem, content-addressed ------------------------------------

type local struct{ dir string }

func (l *local) Put(_ context.Context, data []byte, ext string) (Ref, error) {
	sum := sha256.Sum256(data)
	h := hex.EncodeToString(sum[:])
	path := filepath.Join(l.dir, h[:2], h+ext)
	ref := Ref{URI: "file://" + path, Size: len(data), SHA256: h}
	if _, err := os.Stat(path); err == nil {
		return ref, nil // already stored: content-addressed dedupe
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return ref, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return ref, err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return ref, err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return ref, err
	}
	return ref, os.Rename(tmp.Name(), path) // atomic: readers never see partial files
}

func init() {
	Register("local", func(raw json.RawMessage) (Store, error) {
		var o struct {
			Dir string `json:"dir"`
		}
		if err := json.Unmarshal(raw, &o); err != nil || o.Dir == "" {
			return nil, fmt.Errorf("local blob store requires options.dir")
		}
		abs, err := filepath.Abs(o.Dir)
		if err != nil {
			return nil, err
		}
		return &local{dir: abs}, nil
	})
}
