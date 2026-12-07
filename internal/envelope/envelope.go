// Package envelope defines the universal wrapper every client event must use.
// The outer shape is rigid; only "payload" is free-form (and is validated
// against the schema registered for schema_type).
package envelope

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"
)

type Envelope struct {
	EventID       string          `json:"event_id"`       // UUID (v7), idempotency key
	SchemaType    string          `json:"schema_type"`    // e.g. "dom.snapshot"
	SchemaVersion string          `json:"schema_version"` // e.g. "1.2"; major selects the schema
	TimestampMS   int64           `json:"timestamp_ms"`   // client event time
	Source        string          `json:"source"`         // SDK / platform, e.g. "browser-ext"
	Payload       json.RawMessage `json:"payload"`
}

var (
	uuidRe    = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-([0-9a-f])[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	typeRe    = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)
	versionRe = regexp.MustCompile(`^[0-9]+(\.[0-9]+){0,2}$`)
	sourceRe  = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
)

// Rules tunes validation.
type Rules struct {
	AnyUUIDVersion bool          // default false: event_id must be UUIDv7
	MaxFutureSkew  time.Duration // default 24h: reject timestamps further ahead than this
	Now            func() time.Time
}

// Parse decodes one envelope strictly: unknown top-level fields are an error.
func Parse(raw []byte) (Envelope, error) {
	var e Envelope
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&e); err != nil {
		return e, fmt.Errorf("not a valid envelope: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return e, fmt.Errorf("not a valid envelope: trailing data")
	}
	return e, nil
}

func (e Envelope) Validate(r Rules) error {
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	skew := r.MaxFutureSkew
	if skew == 0 {
		skew = 24 * time.Hour
	}

	id := strings.ToLower(e.EventID)
	m := uuidRe.FindStringSubmatch(id)
	if m == nil {
		return fmt.Errorf("event_id must be a UUID")
	}
	if !r.AnyUUIDVersion && m[1] != "7" {
		return fmt.Errorf("event_id must be UUIDv7")
	}
	if len(e.SchemaType) > 64 || !typeRe.MatchString(e.SchemaType) {
		return fmt.Errorf("schema_type must look like \"dom.snapshot\" (lowercase, dot-separated, max 64)")
	}
	if !versionRe.MatchString(e.SchemaVersion) {
		return fmt.Errorf("schema_version must look like \"1\" or \"1.2\"")
	}
	if e.TimestampMS <= 0 {
		return fmt.Errorf("timestamp_ms is required and must be positive")
	}
	if time.UnixMilli(e.TimestampMS).After(now().Add(skew)) {
		return fmt.Errorf("timestamp_ms is too far in the future")
	}
	if len(e.Source) == 0 || len(e.Source) > 64 || !sourceRe.MatchString(e.Source) {
		return fmt.Errorf("source is required (letters, digits, . _ -; max 64)")
	}
	p := bytes.TrimSpace(e.Payload)
	if len(p) == 0 || string(p) == "null" {
		return fmt.Errorf("payload is required")
	}
	return nil
}
