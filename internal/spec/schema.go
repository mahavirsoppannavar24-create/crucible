package spec

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/invopop/jsonschema"
)

// SchemaBaseID is the $id prefix of the published schemas.
const SchemaBaseID = "https://crucible-verify.github.io/schema/v1alpha1/"

// JSONSchema returns the JSON Schema (draft 2020-12) for a document kind.
// The schema is generated from the Go types, so it cannot drift from what
// the loader accepts; the published copies under schema/ are regenerated
// with `crucible schema` and checked by tests.
func JSONSchema(kind string) ([]byte, error) {
	var v any
	switch kind {
	case KindScenario:
		v = &Scenario{}
	case KindEnvironment:
		v = &Environment{}
	case KindProject:
		v = &Project{}
	default:
		return nil, fmt.Errorf("spec: unknown kind %q", kind)
	}
	r := &jsonschema.Reflector{
		DoNotReference:             false,
		ExpandedStruct:             true,
		RequiredFromJSONSchemaTags: false,
		AllowAdditionalProperties:  false,
		Mapper:                     anyMapper,
	}
	s := r.Reflect(v)
	s.ID = jsonschema.ID(SchemaBaseID + lower(kind) + ".json")
	s.Title = "Crucible " + kind
	if p, ok := s.Properties.Get("apiVersion"); ok {
		p.Const = APIVersion
	}
	if p, ok := s.Properties.Get("kind"); ok {
		p.Const = kind
	}
	return json.MarshalIndent(s, "", "  ")
}

// anyMapper renders interface{} fields (request bodies, session input,
// plugin config, SQL args) as unconstrained values instead of objects.
func anyMapper(t reflect.Type) *jsonschema.Schema {
	if t.Kind() == reflect.Interface {
		return &jsonschema.Schema{}
	}
	return nil
}

func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}
