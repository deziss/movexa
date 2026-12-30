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
