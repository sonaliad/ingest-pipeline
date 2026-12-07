package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// HTTP source: POST JSON (object, array, or NDJSON) to /ingest.
type httpSource struct {
	name string
	opts struct {
		Addr         string `json:"addr"`
		MaxBodyBytes int64  `json:"max_body_bytes"`
	}
}

func init() {
	Register("http", func(name string, raw json.RawMessage) (Source, error) {
		s := &httpSource{name: name}
		s.opts.Addr = ":8080"
		s.opts.MaxBodyBytes = 32 << 20
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &s.opts); err != nil {
				return nil, fmt.Errorf("http source options: %w", err)
			}
		}
		return s, nil
	})
}

func (s *httpSource) Name() string { return s.name }

func (s *httpSource) Run(ctx context.Context, emit Emit) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ingest", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes))
		if err != nil {
			http.Error(w, "body too large or unreadable", http.StatusRequestEntityTooLarge)
			return
		}
		items, err := SplitJSON(body)
		if err != nil {
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		// If the queue stays full for 5s, tell the client to back off.
		rctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		accepted := 0
		for _, it := range items {
			rec := NewRecord(s.name, it, map[string]string{"remote": r.RemoteAddr})
			if err := emit(rctx, rec); err != nil {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				fmt.Fprintf(w, `{"accepted":%d,"error":"overloaded"}`, accepted)
				return
			}
			accepted++
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"accepted":%d}`, accepted)
	})

	srv := &http.Server{Addr: s.opts.Addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
