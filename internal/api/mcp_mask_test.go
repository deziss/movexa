package api

import (
	"encoding/json"
	"testing"
)

func TestMaskSecrets(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"secret keys masked", `{"password":"p1","token":"t1","root":"/x"}`, `{"password":"***","root":"/x","token":"***"}`},
		{"nested under a config", `{"config":{"auth_header":"Bearer z"}}`, `{"config":{"auth_header":"***"}}`},
		{"null stays null", `{"secret_ref":null}`, `{"secret_ref":null}`},
		{"url password masked", `{"dsn":"postgres://u:pw@h/db"}`, `{"dsn":"postgres://u:***@h/db"}`},
		{"plain url untouched", `{"url":"https://example.com/a"}`, `{"url":"https://example.com/a"}`},
		{"paths of a transfer item stay", `{"src_key":"a/b.txt","dst_key":"c/b.txt","token":"t"}`, `{"src_key":"a/b.txt","dst_key":"c/b.txt","token":"***"}`},
		{"paths of a plan item stay", `{"key":"a.txt","op":"create","src":{"Key":"a.txt","ModTime":"x","ETag":""}}`, `{"key":"a.txt","op":"create","src":{"Key":"a.txt","ModTime":"x","ETag":""}}`},
		{"key of a config is a secret", `{"config":{"key":"k1","account_key":"k2"}}`, `{"config":{"key":"***","account_key":"***"}}`},
		{"a yes or no is not a secret", `{"has_oauth_token":true}`, `{"has_oauth_token":true}`},
		{"list of objects", `[{"private_key":"k"}]`, `[{"private_key":"***"}]`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var in any
			if err := json.Unmarshal([]byte(c.in), &in); err != nil {
				t.Fatal(err)
			}
			got, _ := json.Marshal(maskSecrets(in))
			var want, gotV any
			_ = json.Unmarshal([]byte(c.want), &want)
			_ = json.Unmarshal(got, &gotV)
			wb, _ := json.Marshal(want)
			if string(got) != string(wb) {
				t.Fatalf("maskSecrets(%s) = %s, want %s", c.in, got, wb)
			}
		})
	}
}

func TestPlanIsCut(t *testing.T) {
	items := make([]map[string]any, mcpDefaultLimit+5)
	for i := range items {
		items[i] = map[string]any{"key": "f", "op": "create"}
	}
	body, _ := json.Marshal(map[string]any{"total_bytes": 9, "items": items})
	v, fail := mcpPlan(body)
	if fail != nil {
		t.Fatal(fail)
	}
	plan := v.(map[string]any)
	if n := len(plan["items"].([]any)); n != mcpDefaultLimit {
		t.Fatalf("%d items, want %d", n, mcpDefaultLimit)
	}
	if plan["items_total"] != mcpDefaultLimit+5 || plan["truncated"] != true {
		t.Fatalf("the cut is not said: %v %v", plan["items_total"], plan["truncated"])
	}
}
