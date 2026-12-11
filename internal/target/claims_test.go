package target

import (
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/model"
)

func TestDecodeClaim(t *testing.T) {
	c, err := decodeClaim([]byte(`{"outcome":"partial","summary":"s","final":true,
		"effects":[{"kind":"update","resource":"event","id":"e1","attributes":{"n":3,"f":1.5,"nested":{"k":[1,2]}}}],
		"data":{"big":12345678901,"s":"x"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Outcome != model.ClaimPartial || !c.Final || c.Summary != "s" || len(c.Effects) != 1 {
		t.Fatalf("claim = %+v", c)
	}
	e := c.Effects[0]
	if e.Kind != "update" || e.Resource != "event" || e.ID != "e1" || e.Attributes["n"] != int64(3) || e.Attributes["f"] != 1.5 {
		t.Fatalf("effect = %+v", e)
	}
	if nested := e.Attributes["nested"].(map[string]any)["k"].([]any); nested[1] != int64(2) {
		t.Fatalf("nested = %#v", nested)
	}
	if c.Data["big"] != int64(12345678901) {
		t.Fatalf("data = %#v", c.Data)
	}
}

func TestDecodeClaimRejectsInvalidClaims(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"not an object":    {`"x"`, "not a valid claim object"},
		"array":            {`[]`, "not a valid claim object"},
		"missing outcome":  {`{"summary":"x"}`, `"outcome" is required`},
		"bad outcome":      {`{"outcome":"Success"}`, `"Success" is not one of`},
		"unknown member":   {`{"outcome":"success","effect":[]}`, "unknown field"},
		"unknown effect":   {`{"outcome":"success","effects":[{"kind":"create","resorce":"x"}]}`, "unknown field"},
		"missing kind":     {`{"outcome":"success","effects":[{"resource":"x"}]}`, `effects[0]: "kind" is required`},
		"bad kind":         {`{"outcome":"success","effects":[{"kind":"read"}]}`, `kind "read" is not one of`},
		"trailing data":    {`{"outcome":"success"} {}`, "trailing data"},
		"wrong type":       {`{"outcome":"success","final":"yes"}`, "not a valid claim object"},
		"effects not list": {`{"outcome":"success","effects":{}}`, "not a valid claim object"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeClaim([]byte(tc.in))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
	for _, o := range []string{"success", "failure", "partial", "pending", "unknown"} {
		if _, err := decodeClaim([]byte(`{"outcome":"` + o + `"}`)); err != nil {
			t.Errorf("outcome %s: %v", o, err)
		}
	}
}
