// Package queue is the buffer between sources and workers.
//
// The Queue interface is the seam where Kafka/Redpanda/NATS/SQS plugs in later.
// Memory is a bounded channel: when full, Publish blocks, which gives
// backpressure to sources (HTTP callers get 503, file readers slow down).
package queue

import (
	"context"
	"sync"

	"ingestkit/internal/record"
)

type Queue interface {
	Publish(ctx context.Context, r record.Record) error
	Subscribe() <-chan record.Record
	// Close signals no more publishes; consumers drain what remains.
	Close()
}

type Memory struct {
	ch   chan record.Record
	once sync.Once
}

func NewMemory(size int) *Memory {
	return &Memory{ch: make(chan record.Record, size)}
}

func (m *Memory) Publish(ctx context.Context, r record.Record) error {
	select {
	case m.ch <- r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Memory) Subscribe() <-chan record.Record { return m.ch }

func (m *Memory) Close() { m.once.Do(func() { close(m.ch) }) }
