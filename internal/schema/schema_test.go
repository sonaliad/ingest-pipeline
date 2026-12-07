package schema

import (
	"os"
	"path/filepath"
	"testing"
)

func load(t *testing.T, files map[string]string) *Registry {
	t.Helper()
	dir := t.TempDir()
	for n, c := range files {
		if err := os.WriteFile(filepath.Join(dir, n), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	r, err := LoadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestValidate(t *testing.T) {
	r := load(t, map[string]string{"x.y@1.json": `{
	  "type":"object","required":["id"],"additionalProperties":false,
	  "properties":{
	    "id":{"type":"string","minLength":2,"pattern":"^[a-z]+$"},
	    "n":{"type":"integer","minimum":0,"maximum":10},
	    "k":{"enum":["a","b"]},
	    "tags":{"type":"array","items":{"type":"string"}}
	  }}`})
	s, ok := r.Lookup("x.y", "1.7")
	if !ok {
		t.Fatal("major lookup failed")
	}
	good := []string{`{"id":"ab"}`, `{"id":"ab","n":5,"k":"a","tags":["q"]}`}
	for _, g := range good {
		if err := s.Validate([]byte(g)); err != nil {
			t.Errorf("%s: %v", g, err)
		}
	}
	bad := []string{`{}`, `{"id":"A"}`, `{"id":"a"}`, `{"id":"ab","n":1.5}`, `{"id":"ab","n":11}`,
		`{"id":"ab","k":"c"}`, `{"id":"ab","tags":[1]}`, `{"id":"ab","zzz":1}`, `[]`, `nope`}
	for _, b := range bad {
		if err := s.Validate([]byte(b)); err == nil {
			t.Errorf("%s: expected error", b)
		}
	}
	if _, ok := r.Lookup("x.y", "2.0"); ok {
		t.Error("v2 should not resolve to the @1 schema")
	}
}

func TestLoadErrors(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"bad name": {"noversion.json": `{}`},
		"bad json": {"a@1.json": `{`},
		"bad type": {"a@1.json": `{"type":"strng"}`},
		"bad re":   {"a@1.json": `{"pattern":"("}`},
	} {
		dir := t.TempDir()
		for n, c := range files {
			os.WriteFile(filepath.Join(dir, n), []byte(c), 0o644)
		}
		if _, err := LoadDir(dir); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}
