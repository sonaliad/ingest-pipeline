package source

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"ingestkit/internal/envelope"
	"ingestkit/internal/record"
	"ingestkit/internal/schema"
)

// edge is the hardened front door. Clients POST envelopes (see package
// envelope) to /v1/ingest/batch as a JSON array, a single object or NDJSON,
// optionally gzip-compressed. The edge:
//   - authenticates an API key and stamps the tenant on every record
//   - enforces size limits before parsing
//   - validates the envelope and the payload against the schema registry
//   - sends invalid events to the DLQ (they flow on flagged with meta "error")
//   - never stores client IPs or headers
//   - answers 429 + Retry-After when downstream is full
type edgeSource struct {
	name string
	opts struct {
		Addr                 string `json:"addr"`
		SchemasDir           string `json:"schemas_dir"`
		UnknownSchema        string `json:"unknown_schema"` // "reject" (default) | "accept"
		MaxBodyBytes         int64  `json:"max_body_bytes"`
		MaxDecompressedBytes int64  `json:"max_decompressed_bytes"`
		MaxEventBytes        int    `json:"max_event_bytes"`
		MaxBatchEvents       int    `json:"max_batch_events"`
		PublishTimeout       string `json:"publish_timeout"`
		AnyUUIDVersion       bool   `json:"any_uuid_version"`
		AllowAnonymous       bool   `json:"allow_anonymous"` // local dev only
		APIKeys              []struct {
			Tenant    string `json:"tenant"`
			KeyEnv    string `json:"key_env"`    // name of an env var holding the key
			KeySHA256 string `json:"key_sha256"` // or the hex sha256 of the key
		} `json:"api_keys"`
	}
	registry   *schema.Registry
	keys       map[string]string // sha256(key) -> tenant
	pubTimeout time.Duration
	rules      envelope.Rules
}

func init() {
	Register("edge", func(name string, raw json.RawMessage) (Source, error) {
		s := &edgeSource{name: name, keys: map[string]string{}}
		o := &s.opts
		o.Addr = ":8080"
		o.UnknownSchema = "reject"
		o.MaxBodyBytes = 1 << 20
		o.MaxDecompressedBytes = 16 << 20
		o.MaxEventBytes = 1 << 20
		o.MaxBatchEvents = 500
		o.PublishTimeout = "250ms"
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, o); err != nil {
				return nil, fmt.Errorf("edge source options: %w", err)
			}
		}
		var err error
		if s.pubTimeout, err = time.ParseDuration(o.PublishTimeout); err != nil {
			return nil, fmt.Errorf("edge %q publish_timeout: %w", name, err)
		}
		if o.UnknownSchema != "reject" && o.UnknownSchema != "accept" {
			return nil, fmt.Errorf("edge %q: unknown_schema must be reject or accept", name)
		}
		if o.SchemasDir != "" {
			if s.registry, err = schema.LoadDir(o.SchemasDir); err != nil {
				return nil, fmt.Errorf("edge %q: %w", name, err)
			}
		} else if o.UnknownSchema == "reject" {
			return nil, fmt.Errorf("edge %q: schemas_dir is required unless unknown_schema is \"accept\"", name)
		}
		for _, k := range o.APIKeys {
			if k.Tenant == "" {
				return nil, fmt.Errorf("edge %q: api key without tenant", name)
			}
			switch {
			case k.KeySHA256 != "":
				s.keys[strings.ToLower(k.KeySHA256)] = k.Tenant
			case k.KeyEnv != "":
				v := os.Getenv(k.KeyEnv)
				if v == "" {
					return nil, fmt.Errorf("edge %q: env var %s for tenant %q is empty", name, k.KeyEnv, k.Tenant)
				}
				s.keys[hashKey(v)] = k.Tenant
			default:
				return nil, fmt.Errorf("edge %q: tenant %q needs key_env or key_sha256", name, k.Tenant)
			}
		}
		if len(s.keys) == 0 && !o.AllowAnonymous {
			return nil, fmt.Errorf("edge %q: no api_keys configured (set allow_anonymous only for local dev)", name)
		}
		s.rules = envelope.Rules{AnyUUIDVersion: o.AnyUUIDVersion}
		return s, nil
	})
}

func hashKey(k string) string {
	h := sha256.Sum256([]byte(k))
	return hex.EncodeToString(h[:])
}

func (s *edgeSource) Name() string { return s.name }

func (s *edgeSource) authenticate(r *http.Request) (tenant string, ok bool) {
	tok := r.Header.Get("X-Api-Key")
	if a := r.Header.Get("Authorization"); tok == "" && strings.HasPrefix(a, "Bearer ") {
		tok = strings.TrimPrefix(a, "Bearer ")
	}
	if tok != "" {
		if t, found := s.keys[hashKey(tok)]; found {
			return t, true
		}
	}
	if s.opts.AllowAnonymous && len(s.keys) == 0 {
		return "anonymous", true
	}
	return "", false
}

type rejection struct {
	Index int    `json:"index"`
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func (s *edgeSource) handler(emit Emit) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/ingest/batch", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		tenant, ok := s.authenticate(r)
		if !ok {
			http.Error(w, "invalid or missing API key", http.StatusUnauthorized)
			return
		}

		// Size limits are enforced before any parsing.
		var rd io.Reader = http.MaxBytesReader(w, r.Body, s.opts.MaxBodyBytes)
		switch strings.ToLower(r.Header.Get("Content-Encoding")) {
		case "", "identity":
		case "gzip":
			gz, err := gzip.NewReader(rd)
			if err != nil {
				http.Error(w, "bad gzip body", http.StatusBadRequest)
				return
			}
			defer gz.Close()
			rd = gz
		default:
			http.Error(w, "unsupported Content-Encoding (use gzip)", http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(io.LimitReader(rd, s.opts.MaxDecompressedBytes+1))
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) || int64(len(body)) > s.opts.MaxDecompressedBytes {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		if err != nil {
			http.Error(w, "unreadable body", http.StatusBadRequest)
			return
		}

		rctx, cancel := context.WithTimeout(r.Context(), s.pubTimeout)
		defer cancel()

		items, err := SplitJSON(body)
		if err != nil {
			// Keep a sample of the garbage for debugging bad SDK releases.
			sample := body
			if len(sample) > 4096 {
				sample = sample[:4096]
			}
			_ = emit(rctx, s.badRecord(tenant, sample, "unparseable body: "+err.Error()))
			http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if len(items) > s.opts.MaxBatchEvents {
			http.Error(w, fmt.Sprintf("too many events (max %d)", s.opts.MaxBatchEvents), http.StatusRequestEntityTooLarge)
			return
		}

		accepted := 0
		var rejected []rejection
		for i, it := range items {
			rec, err := s.build(tenant, it)
			if err != nil {
				rec = s.badRecord(tenant, it, err.Error())
				rejected = append(rejected, rejection{i, err.Error()})
			} else {
				accepted++
			}
			if err := emit(rctx, rec); err != nil {
				// Downstream is full. Well-behaved SDKs back off; retrying the
				// batch is safe because event_id lets consumers dedupe.
				w.Header().Set("Retry-After", "1")
				writeJSON(w, http.StatusTooManyRequests, map[string]any{
					"accepted": accepted, "error": "overloaded, retry later"})
				return
			}
		}
		if len(rejected) > 20 {
			rejected = rejected[:20]
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"accepted": accepted, "rejected": len(items) - accepted, "errors": rejected})
	})
	return mux
}

// build validates one event and turns it into a record.
func (s *edgeSource) build(tenant string, raw json.RawMessage) (record.Record, error) {
	if len(raw) > s.opts.MaxEventBytes {
		return record.Record{}, fmt.Errorf("event larger than %d bytes", s.opts.MaxEventBytes)
	}
	env, err := envelope.Parse(raw)
	if err != nil {
		return record.Record{}, err
	}
	if err := env.Validate(s.rules); err != nil {
		return record.Record{}, err
	}
	if sc, found := s.registry.Lookup(env.SchemaType, env.SchemaVersion); found {
		if err := sc.Validate(env.Payload); err != nil {
			return record.Record{}, err
		}
	} else if s.opts.UnknownSchema == "reject" {
		return record.Record{}, fmt.Errorf("unknown schema %s version %s", env.SchemaType, env.SchemaVersion)
	}
	return record.Record{
		ID:         strings.ToLower(env.EventID),
		Source:     env.Source,
		Tenant:     tenant,
		SchemaType: env.SchemaType,
		SchemaVer:  env.SchemaVersion,
		EventTime:  env.TimestampMS,
		ReceivedAt: time.Now().UTC(),
		Payload:    env.Payload,
		Meta:       map[string]string{"edge": s.name},
	}, nil
}

// badRecord wraps an invalid event so the pipeline routes it to the DLQ.
func (s *edgeSource) badRecord(tenant string, raw []byte, reason string) record.Record {
	payload := json.RawMessage(append([]byte(nil), raw...))
	if !json.Valid(payload) {
		payload, _ = json.Marshal(string(raw))
	}
	rec := NewRecord(s.name, payload, map[string]string{"error": reason})
	rec.Tenant = tenant
	return rec
}

func (s *edgeSource) Run(ctx context.Context, emit Emit) error {
	srv := &http.Server{
		Addr:              s.opts.Addr,
		Handler:           s.handler(emit),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
	}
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
