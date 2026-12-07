// Package record defines the unit of data that flows through the pipeline.
package record

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Record is one ingested item. Payload is kept as raw JSON so the core never
// needs to know your domain schema.
type Record struct {
	ID         string            `json:"id"`            // deterministic; use as dedupe/upsert key in sinks
	Key        string            `json:"key,omitempty"` // partition key (set by a transform)
	Source     string            `json:"source"`
	Tenant     string            `json:"tenant,omitempty"`      // from the API key; never from the client
	SchemaType string            `json:"schema_type,omitempty"` // routes the record to lanes / consumers
	SchemaVer  string            `json:"schema_version,omitempty"`
	EventTime  int64             `json:"event_time_ms,omitempty"` // client event time
	ReceivedAt time.Time         `json:"received_at"`
	Payload    json.RawMessage   `json:"payload"`
	Meta       map[string]string `json:"meta,omitempty"`
}

// NewID derives a stable ID from source + payload, so re-ingesting the same
// data produces the same ID (idempotent sinks can then upsert).
func NewID(source string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(source))
	h.Write([]byte{0})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// SetMeta sets a metadata key, allocating the map if needed.
func (r *Record) SetMeta(k, v string) {
	if r.Meta == nil {
		r.Meta = map[string]string{}
	}
	r.Meta[k] = v
}
