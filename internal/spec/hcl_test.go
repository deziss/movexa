package spec

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/deziss/movexa/pkg/movexatypes"
)

func TestDecodeHCLAppliesDefaults(t *testing.T) {
	hclSpec := []byte(`
version = "1"
name    = "demo"
source { uri = "file:///tmp/src" }
dest   { uri = "file:///tmp/dst" }
`)
	got, err := DecodeHCL(hclSpec)
	if err != nil {
		t.Fatalf("DecodeHCL: %v", err)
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

func TestDecodeHCLRejectsMissingOrInvalidFields(t *testing.T) {
	cases := map[string][]byte{
		"missing name": []byte(`
version = "1"
source { uri = "file:///a" }
dest   { uri = "file:///b" }
`),
		"missing source block": []byte(`
version = "1"
name    = "x"
dest   { uri = "file:///b" }
`),
		"missing dest block": []byte(`
version = "1"
name    = "x"
source { uri = "file:///a" }
`),
		"bad mode": []byte(`
version = "1"
name    = "x"
mode    = "bogus"
source { uri = "file:///a" }
dest   { uri = "file:///b" }
`),
	}
	for name, raw := range cases {
		if _, err := DecodeHCL(raw); err == nil {
			t.Errorf("%s: expected DecodeHCL to return an error, got none", name)
		}
	}
}

func TestDecodeHCLFullExampleSpec(t *testing.T) {
	hclSpec := []byte(`
version   = "1"
name      = "photos-to-minio"
mode      = "incremental"
transport = "auto"

source {
  uri = "file:///home/anshu/Pictures"
}

dest {
  uri    = "s3://backups/photos?endpoint=http://minio:9000&region=us-east-1&path_style=true"
  secret = "env:MOVEXA_S3_SECRET_KEY"
}

filters {
  exclude  = ["**/.DS_Store", "**/*.tmp"]
  min_size = "1KiB"
}

options {
  concurrency = 8
  part_size   = "16MiB"
  compression = "auto"
  dedup       = false
  retries     = 5
  bw_limit    = "100MiB/s"
}

verify {
  mode  = "checksum"
  hash  = "blake3"
  perms = false
}
`)
	got, err := DecodeHCL(hclSpec)
	if err != nil {
		t.Fatalf("DecodeHCL: %v", err)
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

// TestYAMLAndHCLProduceEquivalentJobSpec is the core proof of this
// adapter's promise: a YAML spec and an HCL spec describing the same job
// decode to an identical movexatypes.JobSpec, defaults and all — not just
// "both happen to work independently."
func TestYAMLAndHCLProduceEquivalentJobSpec(t *testing.T) {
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
	hclSpec := []byte(`
version   = "1"
name      = "photos-to-minio"
mode      = "incremental"
transport = "auto"

source {
  uri = "file:///home/anshu/Pictures"
}

dest {
  uri    = "s3://backups/photos?endpoint=http://minio:9000&region=us-east-1&path_style=true"
  secret = "env:MOVEXA_S3_SECRET_KEY"
}

filters {
  exclude  = ["**/.DS_Store", "**/*.tmp"]
  min_size = "1KiB"
}

options {
  concurrency = 8
  part_size   = "16MiB"
  compression = "auto"
  dedup       = false
  retries     = 5
  bw_limit    = "100MiB/s"
}

verify {
  mode  = "checksum"
  hash  = "blake3"
  perms = false
}
`)

	fromYAML, err := Decode(yamlSpec)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	fromHCL, err := DecodeHCL(hclSpec)
	if err != nil {
		t.Fatalf("DecodeHCL: %v", err)
	}
	if !reflect.DeepEqual(fromYAML, fromHCL) {
		t.Fatalf("YAML and HCL decodes of an equivalent spec differ:\nYAML: %+v\nHCL:  %+v", fromYAML, fromHCL)
	}
}

func TestLoadDispatchesByExtension(t *testing.T) {
	dir := t.TempDir()

	yamlPath := filepath.Join(dir, "spec.yaml")
	yamlBody := "version: \"1\"\nname: from-yaml\nsource: { uri: \"file:///a\" }\ndest: { uri: \"file:///b\" }\n"
	if err := os.WriteFile(yamlPath, []byte(yamlBody), 0o644); err != nil {
		t.Fatal(err)
	}
	fromYAML, err := Load(yamlPath)
	if err != nil {
		t.Fatalf("Load(%s): %v", yamlPath, err)
	}
	if fromYAML.Name != "from-yaml" {
		t.Fatalf("Load(.yaml).Name = %q, want from-yaml", fromYAML.Name)
	}

	hclPath := filepath.Join(dir, "spec.hcl")
	hclBody := "version = \"1\"\nname = \"from-hcl\"\nsource { uri = \"file:///a\" }\ndest { uri = \"file:///b\" }\n"
	if err := os.WriteFile(hclPath, []byte(hclBody), 0o644); err != nil {
		t.Fatal(err)
	}
	fromHCL, err := Load(hclPath)
	if err != nil {
		t.Fatalf("Load(%s): %v", hclPath, err)
	}
	if fromHCL.Name != "from-hcl" {
		t.Fatalf("Load(.hcl).Name = %q, want from-hcl", fromHCL.Name)
	}

	// A ".HCL" extension (case-insensitive) should dispatch the same way —
	// this would fail loudly as a YAML parse error if Load's extension
	// check were case-sensitive, since the body isn't valid YAML/JSON.
	upperPath := filepath.Join(dir, "spec.HCL")
	if err := os.WriteFile(upperPath, []byte(hclBody), 0o644); err != nil {
		t.Fatal(err)
	}
	fromUpperHCL, err := Load(upperPath)
	if err != nil {
		t.Fatalf("Load(%s): %v", upperPath, err)
	}
	if fromUpperHCL.Name != "from-hcl" {
		t.Fatalf("Load(.HCL).Name = %q, want from-hcl", fromUpperHCL.Name)
	}
}
