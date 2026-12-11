package celx

import (
	"bytes"
	"encoding/json"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/ext"

	"github.com/crucible-verify/crucible/internal/state"
)

// crucibleLib declares Crucible's custom functions:
//
//	<string>.glob(<string pattern>) -> bool
//	    Path pattern match with the same semantics as operation and fault
//	    paths: '*' within a segment, '**' across segments, '~re' anchored
//	    regular expression, otherwise exact.
//	parseJSON(<string>) -> dyn
//	    Parses a JSON document (for bodies that were not served with a JSON
//	    content type). Errors are CEL errors.
type crucibleLib struct{}

func library() cel.EnvOption { return cel.Lib(crucibleLib{}) }

func (crucibleLib) CompileOptions() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Function("glob",
			cel.MemberOverload("string_glob_string", []*cel.Type{cel.StringType, cel.StringType}, cel.BoolType,
				cel.BinaryBinding(func(lhs, rhs ref.Val) ref.Val {
					path, ok1 := lhs.(types.String)
					pattern, ok2 := rhs.(types.String)
					if !ok1 || !ok2 {
						return types.NewErr("glob: expected string operands")
					}
					m, err := compiledPattern(string(pattern))
					if err != nil {
						return types.NewErr("glob: %v", err)
					}
					return types.Bool(m(string(path)))
				}),
			),
		),
		cel.Function("parseJSON",
			cel.Overload("parseJSON_string", []*cel.Type{cel.StringType}, cel.DynType,
				cel.UnaryBinding(func(v ref.Val) ref.Val {
					s, ok := v.(types.String)
					if !ok {
						return types.NewErr("parseJSON: expected string")
					}
					out, err := ext.JSONParse(types.DefaultTypeAdapter, string(s))
					if err != nil {
						return types.NewErr("parseJSON: %v", err)
					}
					return out
				}),
			),
		),
	}
}

func (crucibleLib) ProgramOptions() []cel.ProgramOption { return nil }

func decodeJSON(s string) (any, error) {
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return state.Normalize(v), nil
}
