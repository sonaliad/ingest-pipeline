// Package pipeline wires queue -> transforms -> batched sink, with retries and a DLQ.
package pipeline

import (
	"context"
	"errors"
	"expvar"
	"log"
	"sync"
	"time"

	"ingestkit/internal/queue"
	"ingestkit/internal/record"
	"ingestkit/internal/sink"
	"ingestkit/internal/transform"
)

// Metrics are expvar maps keyed by lane name.
var (
	Received = expvar.NewMap("records_received")
	Written  = expvar.NewMap("records_written")
	DeadLett = expvar.NewMap("records_dead_lettered")
	Retries  = expvar.NewMap("sink_retries")
)

type Options struct {
	Name          string // lane name, used for metrics and logs
	MaxBatchBytes int    // flush when buffered payload bytes reach this; 0 = unlimited
	Workers       int
	BatchSize     int
	FlushInterval time.Duration
	MaxRetries    int
}

type Pipeline struct {
	q          queue.Queue
	transforms []transform.Transform
	sink       sink.Sink
	dlq        sink.Sink
	opt        Options
	wg         sync.WaitGroup
}

func New(q queue.Queue, ts []transform.Transform, s, dlq sink.Sink, opt Options) *Pipeline {
	return &Pipeline{q: q, transforms: ts, sink: s, dlq: dlq, opt: opt}
}

// Start launches workers. They exit after the queue is closed and drained.
func (p *Pipeline) Start() {
	for i := 0; i < p.opt.Workers; i++ {
		p.wg.Add(1)
		go p.worker()
	}
}

// Wait blocks until all workers have flushed and exited.
func (p *Pipeline) Wait() { p.wg.Wait() }

func (p *Pipeline) worker() {
	defer p.wg.Done()
	in := p.q.Subscribe()
	batch := make([]record.Record, 0, p.opt.BatchSize)
	batchBytes := 0
	tick := time.NewTicker(p.opt.FlushInterval)
	defer tick.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		p.write(batch)
		batch = batch[:0]
		batchBytes = 0
	}
	for {
		select {
		case r, ok := <-in:
			if !ok {
				flush()
				return
			}
			Received.Add(p.opt.Name, 1)
			if out, ok := p.process(r); ok {
				batch = append(batch, out)
				batchBytes += len(out.Payload)
				if len(batch) >= p.opt.BatchSize || (p.opt.MaxBatchBytes > 0 && batchBytes >= p.opt.MaxBatchBytes) {
					flush()
				}
			}
		case <-tick.C:
			flush()
		}
	}
}

// process runs transforms. Bad records go to the DLQ and are not batched.
func (p *Pipeline) process(r record.Record) (record.Record, bool) {
	if msg := r.Meta["error"]; msg != "" { // flagged by the source
		p.deadLetter([]record.Record{r}, msg)
		return r, false
	}
	for _, t := range p.transforms {
		out, err := t.Apply(r)
		if errors.Is(err, transform.ErrDrop) {
			return r, false
		}
		if err != nil {
			p.deadLetter([]record.Record{r}, err.Error())
			return r, false
		}
		r = out
	}
	return r, true
}

// write retries with exponential backoff; on exhaustion the batch is dead-lettered.
func (p *Pipeline) write(batch []record.Record) {
	backoff := 200 * time.Millisecond
	var err error
	for attempt := 0; attempt <= p.opt.MaxRetries; attempt++ {
		if err = p.sink.Write(context.Background(), batch); err == nil {
			Written.Add(p.opt.Name, int64(len(batch)))
			return
		}
		Retries.Add(p.opt.Name, 1)
		log.Printf("lane %s: sink write failed (attempt %d/%d): %v", p.opt.Name, attempt+1, p.opt.MaxRetries+1, err)
		time.Sleep(backoff)
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
	p.deadLetter(batch, "sink failed: "+err.Error())
}

func (p *Pipeline) deadLetter(rs []record.Record, reason string) {
	out := make([]record.Record, len(rs))
	for i, r := range rs {
		cp := r
		cp.Meta = map[string]string{}
		for k, v := range r.Meta {
			cp.Meta[k] = v
		}
		cp.Meta["error"] = reason
		out[i] = cp
	}
	if err := p.dlq.Write(context.Background(), out); err != nil {
		log.Printf("lane %s: DLQ write failed, %d records lost: %v", p.opt.Name, len(out), err)
		return
	}
	DeadLett.Add(p.opt.Name, int64(len(out)))
}
