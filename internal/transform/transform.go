// Package transform holds per-record processing steps (validate, enrich, route).
package transform

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"ingestkit/internal/blob"
	"ingestkit/internal/record"
)

// Transform processes one record. Return an error to send the record to the
// DLQ; return ErrDrop to silently discard it.
type Transform interface {
	Apply(r record.Record) (record.Record, error)
}

var ErrDrop = fmt.Errorf("drop record")

type Factory func(opts json.RawMessage) (Transform, error)

var registry = map[string]Factory{}

func Register(typ string, f Factory) { registry[typ] = f }

func New(typ string, opts json.RawMessage) (Transform, error) {
	f, ok := registry[typ]
	if !ok {
		return nil, fmt.Errorf("unknown transform type %q", typ)
	}
	return f(opts)
}

// ---- require_fields: validation -------------------------------------------

type requireFields struct {
	Fields []string `json:"fields"`
}

func (t *requireFields) Apply(r record.Record) (record.Record, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(r.Payload, &obj); err != nil {
		return r, fmt.Errorf("payload is not a JSON object")
	}
	var missing []string
	for _, f := range t.Fields {
		if v, ok := obj[f]; !ok || string(v) == "null" {
			missing = append(missing, f)
		}
	}
	if len(missing) > 0 {
		return r, fmt.Errorf("missing required fields: %s", strings.Join(missing, ","))
	}
	return r, nil
}

// ---- add_fields: static enrichment ----------------------------------------

type addFields struct {
	Fields map[string]any `json:"fields"`
}

func (t *addFields) Apply(r record.Record) (record.Record, error) {
	var obj map[string]any
	if err := json.Unmarshal(r.Payload, &obj); err != nil {
		return r, fmt.Errorf("payload is not a JSON object")
	}
	for k, v := range t.Fields {
		obj[k] = v
	}
	b, err := json.Marshal(obj)
	if err != nil {
		return r, err
	}
	r.Payload = b
	return r, nil
}

// ---- set_key: pick a partition/ordering key from the payload ---------------

type setKey struct {
	Field string `json:"field"`
}

func (t *setKey) Apply(r record.Record) (record.Record, error) {
	var obj map[string]any
	if err := json.Unmarshal(r.Payload, &obj); err != nil {
		return r, fmt.Errorf("payload is not a JSON object")
	}
	if v, ok := obj[t.Field]; ok {
		r.Key = fmt.Sprint(v)
	}
	return r, nil
}

func decode[T any](raw json.RawMessage, v *T) error {
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, v)
}

func init() {
	Register("require_fields", func(o json.RawMessage) (Transform, error) {
		t := &requireFields{}
		return t, decode(o, t)
	})
	Register("add_fields", func(o json.RawMessage) (Transform, error) {
		t := &addFields{}
		return t, decode(o, t)
	})
	Register("set_key", func(o json.RawMessage) (Transform, error) {
		t := &setKey{}
		return t, decode(o, t)
	})
}

// ---- offload_blob: move heavy fields out of the record ---------------------

type offloadBlob struct {
	Field    string `json:"field"`     // payload field holding the heavy value
	Encoding string `json:"encoding"`  // "text" (default) or "base64"
	Ext      string `json:"ext"`       // file extension, e.g. ".html", ".png"
	MinBytes int    `json:"min_bytes"` // leave smaller values inline
	Store    struct {
		Type    string          `json:"type"`
		Options json.RawMessage `json:"options"`
	} `json:"store"`
	store blob.Store
}

func (t *offloadBlob) Apply(r record.Record) (record.Record, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(r.Payload, &obj); err != nil {
		return r, fmt.Errorf("payload is not a JSON object")
	}
	raw, ok := obj[t.Field]
	if !ok {
		return r, nil // field absent: nothing to offload
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return r, nil // not a string (maybe already a ref): leave it alone
	}
	data := []byte(s)
	if t.Encoding == "base64" {
		var err error
		if data, err = base64.StdEncoding.DecodeString(s); err != nil {
			return r, fmt.Errorf("field %q: bad base64: %w", t.Field, err)
		}
	}
	if len(data) < t.MinBytes {
		return r, nil
	}
	ref, err := t.store.Put(context.Background(), data, t.Ext)
	if err != nil {
		return r, fmt.Errorf("blob put: %w", err)
	}
	b, _ := json.Marshal(ref)
	obj[t.Field] = b
	out, err := json.Marshal(obj)
	if err != nil {
		return r, err
	}
	r.Payload = out
	return r, nil
}

func init() {
	Register("offload_blob", func(o json.RawMessage) (Transform, error) {
		t := &offloadBlob{}
		if err := decode(o, t); err != nil {
			return nil, err
		}
		if t.Field == "" {
			return nil, fmt.Errorf("offload_blob requires options.field")
		}
		if t.Encoding != "" && t.Encoding != "text" && t.Encoding != "base64" {
			return nil, fmt.Errorf("offload_blob: unsupported encoding %q", t.Encoding)
		}
		s, err := blob.New(t.Store.Type, t.Store.Options)
		if err != nil {
			return nil, err
		}
		t.store = s
		return t, nil
	})
}
