// Package schema is the schema registry: JSON Schema files in a folder, named
// "<schema_type>@<major>.json" (e.g. dom.snapshot@1.json). Clients on 1.0, 1.2,
// ... all validate against the @1 file; a breaking change ships as @2.
//
// Only a practical subset of JSON Schema is supported (type, required,
// properties, items, enum, minLength, maxLength, minimum, maximum, pattern,
// additionalProperties:false). Unknown keywords are ignored.
package schema

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"unicode/utf8"
)

type Schema struct {
	Type                 string             `json:"type"`
	Required             []string           `json:"required"`
	Properties           map[string]*Schema `json:"properties"`
	Items                *Schema            `json:"items"`
	Enum                 []any              `json:"enum"`
	MinLength            *int               `json:"minLength"`
	MaxLength            *int               `json:"maxLength"`
	Minimum              *float64           `json:"minimum"`
	Maximum              *float64           `json:"maximum"`
	Pattern              string             `json:"pattern"`
	AdditionalProperties *bool              `json:"additionalProperties"`

	re *regexp.Regexp
}

var validTypes = map[string]bool{"": true, "string": true, "number": true, "integer": true,
	"boolean": true, "object": true, "array": true, "null": true}

func (s *Schema) compile() error {
	if !validTypes[s.Type] {
		return fmt.Errorf("unsupported type %q", s.Type)
	}
	if s.Pattern != "" {
		re, err := regexp.Compile(s.Pattern)
		if err != nil {
			return fmt.Errorf("bad pattern: %w", err)
		}
		s.re = re
	}
	for k, p := range s.Properties {
		if p == nil {
			return fmt.Errorf("property %q is null", k)
		}
		if err := p.compile(); err != nil {
			return fmt.Errorf("%s: %w", k, err)
		}
	}
	if s.Items != nil {
		return s.Items.compile()
	}
	return nil
}

// Validate checks a JSON payload and returns the first violation found.
func (s *Schema) Validate(payload []byte) error {
	var v any
	if err := json.Unmarshal(payload, &v); err != nil {
		return fmt.Errorf("payload is not valid JSON")
	}
	return s.check(v, "payload")
}

func typeOK(t string, v any) bool {
	switch t {
	case "", "string", "boolean", "object", "array", "null":
	case "number":
		_, ok := v.(float64)
		return ok
	case "integer":
		f, ok := v.(float64)
		return ok && f == math.Trunc(f)
	}
	switch t {
	case "":
		return true
	case "string":
		_, ok := v.(string)
		return ok
	case "boolean":
		_, ok := v.(bool)
		return ok
	case "object":
		_, ok := v.(map[string]any)
		return ok
	case "array":
		_, ok := v.([]any)
		return ok
	case "null":
		return v == nil
	}
	return false
}

func (s *Schema) check(v any, path string) error {
	if !typeOK(s.Type, v) {
		return fmt.Errorf("%s must be of type %s", path, s.Type)
	}
	if len(s.Enum) > 0 {
		found := false
		for _, e := range s.Enum {
			if reflect.DeepEqual(e, v) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s is not one of the allowed values", path)
		}
	}
	switch x := v.(type) {
	case string:
		n := utf8.RuneCountInString(x)
		if s.MinLength != nil && n < *s.MinLength {
			return fmt.Errorf("%s is shorter than %d", path, *s.MinLength)
		}
		if s.MaxLength != nil && n > *s.MaxLength {
			return fmt.Errorf("%s is longer than %d", path, *s.MaxLength)
		}
		if s.re != nil && !s.re.MatchString(x) {
			return fmt.Errorf("%s does not match pattern", path)
		}
	case float64:
		if s.Minimum != nil && x < *s.Minimum {
			return fmt.Errorf("%s is below minimum %v", path, *s.Minimum)
		}
		if s.Maximum != nil && x > *s.Maximum {
			return fmt.Errorf("%s is above maximum %v", path, *s.Maximum)
		}
	case map[string]any:
		for _, r := range s.Required {
			if val, ok := x[r]; !ok || val == nil {
				return fmt.Errorf("%s.%s is required", path, r)
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if p, ok := s.Properties[k]; ok {
				if err := p.check(x[k], path+"."+k); err != nil {
					return err
				}
			} else if s.AdditionalProperties != nil && !*s.AdditionalProperties {
				return fmt.Errorf("%s.%s is not allowed", path, k)
			}
		}
	case []any:
		if s.Items != nil {
			for i, it := range x {
				if err := s.Items.check(it, fmt.Sprintf("%s[%d]", path, i)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Registry maps "type@major" to a compiled schema.
type Registry struct{ schemas map[string]*Schema }

func LoadDir(dir string) (*Registry, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("schemas dir: %w", err)
	}
	r := &Registry{schemas: map[string]*Schema{}}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		base := strings.TrimSuffix(e.Name(), ".json")
		i := strings.LastIndex(base, "@")
		if i <= 0 || i == len(base)-1 {
			return nil, fmt.Errorf("schema file %q must be named <schema_type>@<major>.json", e.Name())
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		s := &Schema{}
		if err := json.Unmarshal(b, s); err != nil {
			return nil, fmt.Errorf("schema %s: %w", e.Name(), err)
		}
		if err := s.compile(); err != nil {
			return nil, fmt.Errorf("schema %s: %w", e.Name(), err)
		}
		r.schemas[base] = s
	}
	return r, nil
}

// Lookup finds the schema for a type and version ("1.2" -> major "1").
func (r *Registry) Lookup(schemaType, version string) (*Schema, bool) {
	if r == nil {
		return nil, false
	}
	major, _, _ := strings.Cut(version, ".")
	s, ok := r.schemas[schemaType+"@"+major]
	return s, ok
}

// Names lists registered "type@major" keys, sorted.
func (r *Registry) Names() []string {
	var out []string
	for k := range r.schemas {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
