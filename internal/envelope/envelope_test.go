package envelope

import (
	"strings"
	"testing"
	"time"
)

const goodID = "01938f3e-7b1a-7c2d-8a3b-4c5d6e7f8091" // UUIDv7

func good() string {
	return `{"event_id":"` + goodID + `","schema_type":"dom.snapshot","schema_version":"1.2",` +
		`"timestamp_ms":1733580000000,"source":"browser-ext","payload":{"a":1}}`
}

func TestValid(t *testing.T) {
	e, err := Parse([]byte(good()))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Validate(Rules{}); err != nil {
		t.Fatal(err)
	}
}

func TestInvalid(t *testing.T) {
	cases := map[string]string{
		"not uuid":       strings.Replace(good(), goodID, "abc", 1),
		"uuid v4":        strings.Replace(good(), "7c2d", "4c2d", 1),
		"bad type":       strings.Replace(good(), "dom.snapshot", "Dom Snapshot", 1),
		"bad version":    strings.Replace(good(), `"1.2"`, `"v1"`, 1),
		"zero timestamp": strings.Replace(good(), "1733580000000", "0", 1),
		"future":         strings.Replace(good(), "1733580000000", "99999999999999", 1),
		"missing source": strings.Replace(good(), `"browser-ext"`, `""`, 1),
		"null payload":   strings.Replace(good(), `{"a":1}`, `null`, 1),
	}
	for name, raw := range cases {
		e, err := Parse([]byte(raw))
		if err == nil {
			err = e.Validate(Rules{Now: func() time.Time { return time.UnixMilli(1733580001000) }})
		}
		if err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestAnyUUIDVersion(t *testing.T) {
	e, _ := Parse([]byte(strings.Replace(good(), "7c2d", "4c2d", 1)))
	if err := e.Validate(Rules{AnyUUIDVersion: true}); err != nil {
		t.Fatal(err)
	}
}

func TestParseRejectsUnknownFieldsAndTrailing(t *testing.T) {
	if _, err := Parse([]byte(strings.Replace(good(), `"source"`, `"extra":1,"source"`, 1))); err == nil {
		t.Error("unknown field should fail")
	}
	if _, err := Parse([]byte(good() + `{}`)); err == nil {
		t.Error("trailing data should fail")
	}
}
