package source

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// File source: reads files matching a glob, as ndjson or csv. With
// poll_interval set it keeps watching for new files; otherwise it loads once
// and finishes.
type fileSource struct {
	name string
	opts struct {
		Glob         string `json:"glob"`
		Format       string `json:"format"`        // ndjson | csv
		PollInterval string `json:"poll_interval"` // e.g. "10s"; empty = one-shot
	}
}

func init() {
	Register("file", func(name string, raw json.RawMessage) (Source, error) {
		s := &fileSource{name: name}
		s.opts.Format = "ndjson"
		if err := json.Unmarshal(raw, &s.opts); err != nil {
			return nil, fmt.Errorf("file source options: %w", err)
		}
		if s.opts.Glob == "" {
			return nil, fmt.Errorf("file source %q: glob is required", name)
		}
		if s.opts.Format != "ndjson" && s.opts.Format != "csv" {
			return nil, fmt.Errorf("file source %q: unsupported format %q", name, s.opts.Format)
		}
		return s, nil
	})
}

func (s *fileSource) Name() string { return s.name }

func (s *fileSource) Run(ctx context.Context, emit Emit) error {
	var poll time.Duration
	if s.opts.PollInterval != "" {
		d, err := time.ParseDuration(s.opts.PollInterval)
		if err != nil {
			return err
		}
		poll = d
	}
	seen := map[string]bool{}
	for {
		files, err := filepath.Glob(s.opts.Glob)
		if err != nil {
			return err
		}
		for _, f := range files {
			if seen[f] {
				continue
			}
			if err := s.readFile(ctx, f, emit); err != nil {
				return fmt.Errorf("%s: %w", f, err)
			}
			seen[f] = true
			log.Printf("source %s: finished %s", s.name, f)
		}
		if poll == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(poll):
		}
	}
}

func (s *fileSource) readFile(ctx context.Context, path string, emit Emit) error {
	fh, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	if s.opts.Format == "csv" {
		return s.readCSV(ctx, path, fh, emit)
	}
	return s.readNDJSON(ctx, path, fh, emit)
}

func (s *fileSource) readNDJSON(ctx context.Context, path string, r io.Reader, emit Emit) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	line := 0
	for sc.Scan() {
		line++
		b := sc.Bytes()
		if len(b) == 0 {
			continue
		}
		meta := map[string]string{"file": path, "line": strconv.Itoa(line)}
		payload := append(json.RawMessage(nil), b...) // Scanner reuses its buffer
		if !json.Valid(payload) {
			// Keep the bad line; the pipeline routes records with meta "error" to the DLQ.
			payload, _ = json.Marshal(string(b))
			meta["error"] = "invalid json"
		}
		if err := emit(ctx, NewRecord(s.name, payload, meta)); err != nil {
			return err
		}
	}
	return sc.Err()
}

func (s *fileSource) readCSV(ctx context.Context, path string, r io.Reader, emit Emit) error {
	cr := csv.NewReader(r)
	header, err := cr.Read()
	if err != nil {
		return err
	}
	row := 1
	for {
		rec, err := cr.Read()
		if err == io.EOF {
			return nil
		}
		row++
		meta := map[string]string{"file": path, "line": strconv.Itoa(row)}
		if err != nil {
			payload, _ := json.Marshal(err.Error())
			meta["error"] = "bad csv row"
			if e := emit(ctx, NewRecord(s.name, payload, meta)); e != nil {
				return e
			}
			continue
		}
		obj := make(map[string]string, len(header))
		for i, h := range header {
			if i < len(rec) {
				obj[h] = rec[i]
			}
		}
		payload, _ := json.Marshal(obj)
		if err := emit(ctx, NewRecord(s.name, payload, meta)); err != nil {
			return err
		}
	}
}
