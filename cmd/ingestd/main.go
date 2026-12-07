package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"

	"expvar"

	"ingestkit/internal/config"
	"ingestkit/internal/pipeline"
	"ingestkit/internal/queue"
	"ingestkit/internal/record"
	"ingestkit/internal/sink"
	"ingestkit/internal/source"
	"ingestkit/internal/transform"
)

func main() {
	cfgPath := flag.String("config", "configs/example.json", "path to pipeline config")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}

	// Build one lane (queue + pipeline) per config lane.
	type lane struct {
		q  *queue.Memory
		p  *pipeline.Pipeline
		sk sink.Sink
		dq sink.Sink
	}
	lanes := map[string]*lane{}
	var order []*lane
	for _, lc := range cfg.Lanes {
		var ts []transform.Transform
		for _, c := range lc.Transforms {
			t, err := transform.New(c.Type, c.Options)
			if err != nil {
				log.Fatalf("lane %s: %v", lc.Name, err)
			}
			ts = append(ts, t)
		}
		snk, err := sink.New(lc.Sink.Type, lc.Sink.Options)
		if err != nil {
			log.Fatalf("lane %s: %v", lc.Name, err)
		}
		dlq, err := sink.New(lc.DLQ.Type, lc.DLQ.Options)
		if err != nil {
			log.Fatalf("lane %s: %v", lc.Name, err)
		}
		q := queue.NewMemory(lc.QueueSize)
		l := &lane{q: q, sk: snk, dq: dlq, p: pipeline.New(q, ts, snk, dlq, pipeline.Options{
			Name: lc.Name, Workers: lc.Workers, BatchSize: lc.BatchSize,
			MaxBatchBytes: lc.MaxBatchBytes, FlushInterval: lc.Flush, MaxRetries: lc.MaxRetries,
		})}
		lanes[lc.Name] = l
		order = append(order, l)
	}

	type boundSource struct {
		s      source.Source
		l      *lane
		routes map[string]*lane // schema_type -> lane override
	}
	var srcs []boundSource
	for _, c := range cfg.Sources {
		s, err := source.New(c.Type, c.Name, c.Options)
		if err != nil {
			log.Fatal(err)
		}
		l := order[0] // default: first lane
		if c.Lane != "" {
			l = lanes[c.Lane]
		}
		routes := map[string]*lane{}
		for typ, ln := range c.Routes {
			routes[typ] = lanes[ln]
		}
		srcs = append(srcs, boundSource{s, l, routes})
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	srcCtx, cancelSrc := context.WithCancel(sigCtx)
	defer cancelSrc()

	// Admin: health + metrics (expvar JSON at /metrics).
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.Handle("/metrics", expvar.Handler())
	go func() {
		if err := http.ListenAndServe(cfg.AdminAddr, mux); err != nil {
			log.Printf("admin server: %v", err)
		}
	}()

	for _, l := range order {
		l.p.Start()
	}

	var srcWG sync.WaitGroup
	for _, b := range srcs {
		srcWG.Add(1)
		go func(b boundSource) {
			defer srcWG.Done()
			emit := func(ctx context.Context, r record.Record) error {
				l := b.l
				if o, ok := b.routes[r.SchemaType]; ok {
					l = o
				}
				return l.q.Publish(ctx, r)
			}
			log.Printf("source %s started", b.s.Name())
			if err := b.s.Run(srcCtx, emit); err != nil {
				log.Printf("source %s failed: %v", b.s.Name(), err)
			}
		}(b)
	}

	// Stop on signal, or when every source has finished (e.g. one-shot file load).
	done := make(chan struct{})
	go func() { srcWG.Wait(); close(done) }()
	select {
	case <-sigCtx.Done():
		log.Println("shutdown signal received")
	case <-done:
		log.Println("all sources finished")
	}

	// Graceful drain: stop sources -> close queue -> workers flush -> close sinks.
	cancelSrc()
	srcWG.Wait()
	for _, l := range order {
		l.q.Close()
	}
	for _, l := range order {
		l.p.Wait()
	}
	for _, l := range order {
		if err := l.sk.Close(); err != nil {
			log.Printf("sink close: %v", err)
		}
		if err := l.dq.Close(); err != nil {
			log.Printf("dlq close: %v", err)
		}
	}
	log.Printf("done: received=%s written=%s dead_lettered=%s",
		pipeline.Received.String(), pipeline.Written.String(), pipeline.DeadLett.String())
}
