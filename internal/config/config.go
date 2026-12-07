// Package config loads the pipeline definition from a JSON file.
//
// A config defines one or more lanes. A lane is an independent
// queue -> workers -> transforms -> sink path with its own tuning, so
// latency-sensitive telemetry and heavy bulk payloads can run side by side.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

type Component struct {
	Type string `json:"type"`
	Name string `json:"name"`
	Lane string `json:"lane,omitempty"` // sources only; defaults to the first lane
	// Routes (sources only) sends records with a given schema_type to another lane.
	Routes  map[string]string `json:"routes,omitempty"`
	Options json.RawMessage   `json:"options"`
}

type Lane struct {
	Name          string      `json:"name"`
	QueueSize     int         `json:"queue_size"`
	Workers       int         `json:"workers"`
	BatchSize     int         `json:"batch_size"`      // max records per batch
	MaxBatchBytes int         `json:"max_batch_bytes"` // max payload bytes per batch; 0 = unlimited
	FlushInterval string      `json:"flush_interval"`
	MaxRetries    int         `json:"max_retries"`
	Transforms    []Component `json:"transforms"`
	Sink          Component   `json:"sink"`
	DLQ           Component   `json:"dlq"`

	Flush time.Duration `json:"-"`
}

type Config struct {
	AdminAddr string      `json:"admin_addr"`
	Lanes     []Lane      `json:"lanes"`
	Sources   []Component `json:"sources"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := &Config{AdminAddr: ":9090"}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if len(c.Sources) == 0 {
		return nil, fmt.Errorf("config: at least one source is required")
	}
	if len(c.Lanes) == 0 {
		return nil, fmt.Errorf("config: at least one lane is required")
	}
	names := map[string]bool{}
	for i := range c.Lanes {
		l := &c.Lanes[i]
		if l.Name == "" {
			return nil, fmt.Errorf("config: lane %d has no name", i)
		}
		if names[l.Name] {
			return nil, fmt.Errorf("config: duplicate lane %q", l.Name)
		}
		names[l.Name] = true
		if l.QueueSize == 0 {
			l.QueueSize = 10000
		}
		if l.Workers == 0 {
			l.Workers = 4
		}
		if l.BatchSize == 0 {
			l.BatchSize = 500
		}
		if l.FlushInterval == "" {
			l.FlushInterval = "2s"
		}
		if l.MaxRetries == 0 {
			l.MaxRetries = 5
		}
		if l.Flush, err = time.ParseDuration(l.FlushInterval); err != nil {
			return nil, fmt.Errorf("lane %q flush_interval: %w", l.Name, err)
		}
		if l.Sink.Type == "" {
			return nil, fmt.Errorf("lane %q: sink is required", l.Name)
		}
		if l.DLQ.Type == "" {
			return nil, fmt.Errorf("lane %q: dlq is required", l.Name)
		}
	}
	for _, s := range c.Sources {
		if s.Lane != "" && !names[s.Lane] {
			return nil, fmt.Errorf("source %q: unknown lane %q", s.Name, s.Lane)
		}
		for typ, ln := range s.Routes {
			if !names[ln] {
				return nil, fmt.Errorf("source %q: route %q points to unknown lane %q", s.Name, typ, ln)
			}
		}
	}
	return c, nil
}
