package source

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ingestkit/internal/record"
)

const id1 = "01938f3e-7b1a-7c2d-8a3b-4c5d6e7f8091"
const id2 = "01938f3e-7b1a-7c2d-8a3b-4c5d6e7f8092"

func evt(id, typ string, payload string) string {
	return `{"event_id":"` + id + `","schema_type":"` + typ + `","schema_version":"1.0",` +
		`"timestamp_ms":1733580000000,"source":"browser-ext","payload":` + payload + `}`
}

type harness struct {
	h    http.Handler
	got  []record.Record
	full bool
}

func newEdge(t *testing.T, extra string) *harness {
	t.Helper()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "telemetry.event@1.json"),
		[]byte(`{"type":"object","required":["event"],"properties":{"event":{"type":"string"}}}`), 0o644)
	opts := `{"schemas_dir":"` + dir + `","api_keys":[{"tenant":"acme","key_sha256":"` + hashKey("secret") + `"}]` + extra + `}`
	s, err := New("edge", "edge", json.RawMessage(opts))
	if err != nil {
		t.Fatal(err)
	}
	hs := &harness{}
	hs.h = s.(*edgeSource).handler(func(_ context.Context, r record.Record) error {
		if hs.full {
			return errors.New("full")
		}
		hs.got = append(hs.got, r)
		return nil
	})
	return hs
}

func (hs *harness) post(body string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", "/v1/ingest/batch", strings.NewReader(body))
	req.RemoteAddr = "203.0.113.9:5555"
	req.Header.Set("X-Api-Key", "secret")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	hs.h.ServeHTTP(w, req)
	return w
}

func TestAcceptsValidBatch(t *testing.T) {
	hs := newEdge(t, "")
	w := hs.post("["+evt(id1, "telemetry.event", `{"event":"click"}`)+","+evt(id2, "telemetry.event", `{"event":"hit"}`)+"]", nil)
	if w.Code != 202 || len(hs.got) != 2 {
		t.Fatalf("code=%d got=%d body=%s", w.Code, len(hs.got), w.Body)
	}
	r := hs.got[0]
	if r.Tenant != "acme" || r.ID != id1 || r.SchemaType != "telemetry.event" || r.Meta["error"] != "" {
		t.Errorf("bad record: %+v", r)
	}
	for k, v := range r.Meta {
		if strings.Contains(v, "203.0.113.9") {
			t.Errorf("client IP leaked into meta[%s]", k)
		}
	}
}

func TestAuth(t *testing.T) {
	hs := newEdge(t, "")
	if w := hs.post("[]", map[string]string{"X-Api-Key": "wrong"}); w.Code != 401 {
		t.Errorf("wrong key: %d", w.Code)
	}
	if w := hs.post("[]", map[string]string{"X-Api-Key": "", "Authorization": "Bearer secret"}); w.Code != 202 {
		t.Errorf("bearer: %d", w.Code)
	}
}

func TestFailsClosedWithoutKeys(t *testing.T) {
	if _, err := New("edge", "e", json.RawMessage(`{"unknown_schema":"accept"}`)); err == nil {
		t.Fatal("expected error when no api_keys and not anonymous")
	}
	if _, err := New("edge", "e", json.RawMessage(`{"unknown_schema":"accept","allow_anonymous":true}`)); err != nil {
		t.Fatal(err)
	}
}

func TestInvalidEventsGoToDLQFlagged(t *testing.T) {
	hs := newEdge(t, "")
	body := "[" + evt(id1, "telemetry.event", `{"event":"ok"}`) + "," +
		evt(id2, "telemetry.event", `{"nope":1}`) + "," +
		evt(id2, "mystery.type", `{}`) + `,{"hello":"world"}]`
	w := hs.post(body, nil)
	if w.Code != 202 || len(hs.got) != 4 {
		t.Fatalf("code=%d got=%d %s", w.Code, len(hs.got), w.Body)
	}
	if hs.got[0].Meta["error"] != "" {
		t.Error("first should be valid")
	}
	for i := 1; i < 4; i++ {
		if hs.got[i].Meta["error"] == "" {
			t.Errorf("record %d should be flagged for the DLQ", i)
		}
	}
	var resp struct{ Accepted, Rejected int }
	json.Unmarshal(w.Body.Bytes(), &resp)
	if resp.Accepted != 1 || resp.Rejected != 3 {
		t.Errorf("resp=%+v", resp)
	}
}

func TestMalformedBodyIs400AndSampledToDLQ(t *testing.T) {
	hs := newEdge(t, "")
	w := hs.post(`{"event_id": oops`, nil)
	if w.Code != 400 || len(hs.got) != 1 || hs.got[0].Meta["error"] == "" {
		t.Fatalf("code=%d got=%d", w.Code, len(hs.got))
	}
}

func TestGzip(t *testing.T) {
	hs := newEdge(t, "")
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.Write([]byte(evt(id1, "telemetry.event", `{"event":"z"}`)))
	gz.Close()
	if w := hs.post(buf.String(), map[string]string{"Content-Encoding": "gzip"}); w.Code != 202 || len(hs.got) != 1 {
		t.Fatalf("code=%d got=%d", w.Code, len(hs.got))
	}
	if w := hs.post("x", map[string]string{"Content-Encoding": "zstd"}); w.Code != 415 {
		t.Errorf("zstd: %d", w.Code)
	}
	if w := hs.post("not gzip", map[string]string{"Content-Encoding": "gzip"}); w.Code != 400 {
		t.Errorf("bad gzip: %d", w.Code)
	}
}

func TestSizeLimits(t *testing.T) {
	hs := newEdge(t, `,"max_body_bytes":200,"max_decompressed_bytes":1000,"max_batch_events":2`)
	if w := hs.post(strings.Repeat("a", 500), nil); w.Code != 413 {
		t.Errorf("body limit: %d", w.Code)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.Write(bytes.Repeat([]byte(" "), 5000)) // tiny when compressed, huge when expanded
	gz.Close()
	if w := hs.post(buf.String(), map[string]string{"Content-Encoding": "gzip"}); w.Code != 413 {
		t.Errorf("gzip bomb: %d", w.Code)
	}
	hs2 := newEdge(t, `,"max_batch_events":2`)
	e := evt(id1, "telemetry.event", `{"event":"a"}`)
	if w := hs2.post("["+e+","+e+","+e+"]", nil); w.Code != 413 {
		t.Errorf("batch limit: %d", w.Code)
	}
}

func TestBackpressureIs429(t *testing.T) {
	hs := newEdge(t, "")
	hs.full = true
	w := hs.post(evt(id1, "telemetry.event", `{"event":"a"}`), nil)
	if w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatalf("code=%d retry-after=%q", w.Code, w.Header().Get("Retry-After"))
	}
}
