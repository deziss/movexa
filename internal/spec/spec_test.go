package spec

import (
	"testing"

	"github.com/deziss/movexa/pkg/movexatypes"
)

func TestParseSize(t *testing.T) {
	cases := map[string]int64{
		"1024":    1024,
		"1B":      1,
		"16MiB":   16 * (1 << 20),
		"500KB":   500 * 1000,
		"2GiB":    2 * (1 << 30),
		"1TiB":    1 << 40,
		"1.5MiB":  int64(1.5 * (1 << 20)),
		" 8 MiB ": 8 * (1 << 20),
		"8mib":    8 * (1 << 20),
	}
	for in, want := range cases {
		got, err := ParseSize(in)
		if err != nil {
			t.Errorf("ParseSize(%q): unexpected error: %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("ParseSize(%q) = %d, want %d", in, got, want)
		}
	}
}

func TestParseSizeInvalid(t *testing.T) {
	for _, in := range []string{"", "abc", "16XiB", "-5MiB"} {
		if _, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q): expected error, got none", in)
		}
	}
}

func TestParseRate(t *testing.T) {
	got, err := ParseRate("100MiB/s")
	if err != nil {
		t.Fatalf("ParseRate: %v", err)
	}
	if want := int64(100 * (1 << 20)); got != want {
		t.Fatalf("ParseRate(100MiB/s) = %d, want %d", got, want)
	}
	got2, err := ParseRate("100MiB")
	if err != nil {
		t.Fatalf("ParseRate (no /s): %v", err)
	}
	if got2 != got {
		t.Fatalf("ParseRate(100MiB) = %d, want same as ParseRate(100MiB/s) = %d", got2, got)
	}
}

func TestDecodeAppliesDefaults(t *testing.T) {
	yamlSpec := []byte(`
version: "1"
name: demo
source: { uri: "file:///tmp/src" }
dest: { uri: "file:///tmp/dst" }
`)
	got, err := Decode(yamlSpec)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Mode != movexatypes.ModeOneshot {
		t.Errorf("Mode = %q, want oneshot (default)", got.Mode)
	}
	if got.Transport != "auto" {
		t.Errorf("Transport = %q, want auto (default)", got.Transport)
	}
	if got.Verify.Mode != movexatypes.VerifyChecksum {
		t.Errorf("Verify.Mode = %q, want checksum (default)", got.Verify.Mode)
	}
	if got.Options.Concurrency != 4 {
		t.Errorf("Options.Concurrency = %d, want 4 (default)", got.Options.Concurrency)
	}
}

func TestDecodeRejectsMissingRequiredFields(t *testing.T) {
	cases := map[string][]byte{
		"missing name":   []byte(`{"version":"1","source":{"uri":"file:///a"},"dest":{"uri":"file:///b"}}`),
		"missing source": []byte(`{"version":"1","name":"x","dest":{"uri":"file:///b"}}`),
		"missing dest":   []byte(`{"version":"1","name":"x","source":{"uri":"file:///a"}}`),
		"bad mode":       []byte(`{"version":"1","name":"x","source":{"uri":"file:///a"},"dest":{"uri":"file:///b"},"mode":"bogus"}`),
	}
	for name, raw := range cases {
		if _, err := Decode(raw); err == nil {
			t.Errorf("%s: expected Decode to return an error, got none", name)
		}
	}
}

func TestDecodeFullExampleSpec(t *testing.T) {
	yamlSpec := []byte(`
version: "1"
name: photos-to-minio
source:
  uri: "file:///home/anshu/Pictures"
dest:
  uri: "s3://backups/photos?endpoint=http://minio:9000&region=us-east-1&path_style=true"
  secret: "env:MOVEXA_S3_SECRET_KEY"
mode: incremental
transport: auto
filters:
  exclude: ["**/.DS_Store", "**/*.tmp"]
  min_size: "1KiB"
options:
  concurrency: 8
  part_size: "16MiB"
  compression: auto
  dedup: false
  retries: 5
  bw_limit: "100MiB/s"
verify:
  mode: checksum
  hash: blake3
  perms: false
`)
	got, err := Decode(yamlSpec)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got.Name != "photos-to-minio" || got.Mode != movexatypes.ModeIncremental {
		t.Fatalf("got = %+v", got)
	}
	if got.Dest.Secret != "env:MOVEXA_S3_SECRET_KEY" {
		t.Fatalf("Dest.Secret = %q, want env:MOVEXA_S3_SECRET_KEY", got.Dest.Secret)
	}
	if got.Options.Concurrency != 8 {
		t.Fatalf("Options.Concurrency = %d, want 8", got.Options.Concurrency)
	}
	if len(got.Filters.Exclude) != 2 {
		t.Fatalf("Filters.Exclude = %v, want 2 entries", got.Filters.Exclude)
	}
}
