// hcl.go implements Movexa's HCL job-spec adapter — Phase 2's promised
// alternative to spec.go's YAML/JSON path (see docs/DEFERRED.md). LoadHCL
// and DecodeHCL parse into hclJobSpec, a private mirror of
// movexatypes.JobSpec carrying gohcl struct tags, translate it field-by-
// field into the real JobSpec via toJobSpec, and then run it through the
// EXACT SAME applyDefaults/validate spec.go's YAML path already uses — so
// an HCL spec and an equivalent YAML spec produce identical, equally-
// validated JobSpec values. hclJobSpec is kept separate from
// movexatypes.JobSpec rather than adding "hcl" struct tags alongside that
// type's existing yaml/json ones: JobSpec is a shared contract type other
// packages (internal/engine, internal/store, internal/api) depend on, and
// tying it to this one encoding's tag conventions isn't this adapter's
// business.
//
// Load additionally dispatches to LoadHCL automatically for a ".hcl" file
// extension, so internal/cli's existing `movexa run`/`movexa plan`
// commands accept HCL spec files with no call-site changes. DecodeHCL has
// no such automatic counterpart wired into Decode: Decode is used by the
// REST API against an in-memory body with no filename to sniff an
// extension from, and nothing currently asks that API to accept HCL
// bodies — a caller that specifically wants to decode HCL bytes calls
// DecodeHCL directly.
package spec

import (
	"fmt"
	"os"

	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclparse"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// LoadHCL reads and decodes an HCL job spec file, applying the same
// defaults and validation as Load's YAML path.
func LoadHCL(path string) (movexatypes.JobSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return movexatypes.JobSpec{}, fmt.Errorf("spec: read %s: %w", path, err)
	}
	return decodeHCL(raw, path)
}

// DecodeHCL parses raw HCL bytes into a JobSpec, applying the same
// defaults and validation as Decode's YAML path. See the package doc
// comment for why this has no automatic format-sniffing counterpart the
// way Load has for file paths.
func DecodeHCL(raw []byte) (movexatypes.JobSpec, error) {
	return decodeHCL(raw, "job-spec.hcl")
}

// decodeHCL is LoadHCL/DecodeHCL's shared implementation. filename is used
// only for diagnostic messages/positions (hclparse.ParseHCL never reads it
// as a real path) — LoadHCL passes the real path for accurate errors,
// DecodeHCL a synthetic placeholder since it has no path.
func decodeHCL(raw []byte, filename string) (movexatypes.JobSpec, error) {
	file, diags := hclparse.NewParser().ParseHCL(raw, filename)
	if diags.HasErrors() {
		return movexatypes.JobSpec{}, fmt.Errorf("spec: parse: %w", diags)
	}

	var h hclJobSpec
	if diags := gohcl.DecodeBody(file.Body, nil, &h); diags.HasErrors() {
		return movexatypes.JobSpec{}, fmt.Errorf("spec: decode: %w", diags)
	}

	s := h.toJobSpec()
	applyDefaults(&s)
	if err := validate(s); err != nil {
		return movexatypes.JobSpec{}, err
	}
	return s, nil
}

// hclJobSpec is gohcl's decode target for a top-level job spec block
// structure:
//
//	version = "v1"
//	name    = "nightly-backup"
//	mode    = "incremental"
//
//	source { uri = "file:///data/photos" }
//	dest   { uri = "s3://backups/photos?endpoint=..." secret = "env:MOVEXA_S3_SECRET_KEY" }
//	verify  { mode = "checksum" hash = "blake3" }
//	options { concurrency = 8 part_size = "16MiB" }
//	filters { include = ["*.jpg", "*.png"] }
//
// Every field is optional at the gohcl-decode level, including source/dest
// (pointer blocks, nil when absent) — matching yaml.Unmarshal's own
// behavior on movexatypes.JobSpec, which never rejects a missing map key
// for a non-pointer field, only leaves it its zero value. validate() (in
// spec.go, shared with the YAML path) is the SOLE place either encoding's
// spec is rejected for missing/invalid required fields, so a given mistake
// produces the same error regardless of which encoding wrote the spec —
// see toJobSpec's nil-handling and TestYAMLAndHCLProduceEquivalentJobSpec.
type hclJobSpec struct {
	Version    string           `hcl:"version,optional"`
	Name       string           `hcl:"name,optional"`
	Mode       string           `hcl:"mode,optional"`
	Transport  string           `hcl:"transport,optional"`
	Schedule   string           `hcl:"schedule,optional"`
	Source     *hclEndpointSpec `hcl:"source,block"`
	Dest       *hclEndpointSpec `hcl:"dest,block"`
	Verify     *hclVerifySpec   `hcl:"verify,block"`
	Options    *hclOptions      `hcl:"options,block"`
	Filters    *hclFilters      `hcl:"filters,block"`
	Encryption *hclEncryption   `hcl:"encryption,block"`
}

type hclEndpointSpec struct {
	URI    string `hcl:"uri,optional"`
	Secret string `hcl:"secret,optional"`
}

type hclVerifySpec struct {
	Mode  string `hcl:"mode,optional"`
	Hash  string `hcl:"hash,optional"`
	Perms bool   `hcl:"perms,optional"`
}

type hclOptions struct {
	Concurrency int    `hcl:"concurrency,optional"`
	PartSize    string `hcl:"part_size,optional"`
	Compression string `hcl:"compression,optional"`
	Dedup       bool   `hcl:"dedup,optional"`
	Retries     int    `hcl:"retries,optional"`
	BWLimit     string `hcl:"bw_limit,optional"`
	Encrypt     bool   `hcl:"encrypt,optional"`
	Atomic      bool   `hcl:"atomic,optional"`
}

type hclEncryption struct {
	Enabled bool   `hcl:"enabled,optional"`
	Cipher  string `hcl:"cipher,optional"`
	KEK     string `hcl:"kek,optional"`
}

type hclFilters struct {
	Include []string `hcl:"include,optional"`
	Exclude []string `hcl:"exclude,optional"`
	MinSize string   `hcl:"min_size,optional"`
	MaxSize string   `hcl:"max_size,optional"`
}

func (h hclJobSpec) toJobSpec() movexatypes.JobSpec {
	s := movexatypes.JobSpec{
		Version:   h.Version,
		Name:      h.Name,
		Mode:      movexatypes.SyncMode(h.Mode),
		Transport: h.Transport,
		Schedule:  h.Schedule,
	}
	if h.Source != nil {
		s.Source = h.Source.toEndpointSpec()
	}
	if h.Dest != nil {
		s.Dest = h.Dest.toEndpointSpec()
	}
	if h.Verify != nil {
		s.Verify = h.Verify.toVerifySpec()
	}
	if h.Options != nil {
		s.Options = h.Options.toOptions()
	}
	if h.Filters != nil {
		s.Filters = h.Filters.toFilters()
	}
	if h.Encryption != nil {
		s.Encryption = movexatypes.EncryptionSpec{
			Enabled: h.Encryption.Enabled,
			Cipher:  h.Encryption.Cipher,
			KEK:     h.Encryption.KEK,
		}
	}
	return s
}

func (h hclEndpointSpec) toEndpointSpec() movexatypes.EndpointSpec {
	return movexatypes.EndpointSpec{
		URI:    h.URI,
		Secret: connector.SecretRef(h.Secret),
	}
}

func (h hclVerifySpec) toVerifySpec() movexatypes.VerifySpec {
	return movexatypes.VerifySpec{
		Mode:  movexatypes.VerifyMode(h.Mode),
		Hash:  connector.HashAlgo(h.Hash),
		Perms: h.Perms,
	}
}

func (h hclOptions) toOptions() movexatypes.Options {
	return movexatypes.Options{
		Concurrency: h.Concurrency,
		PartSize:    h.PartSize,
		Compression: h.Compression,
		Dedup:       h.Dedup,
		Retries:     h.Retries,
		BWLimit:     h.BWLimit,
		Encrypt:     h.Encrypt,
		Atomic:      h.Atomic,
	}
}

func (h hclFilters) toFilters() movexatypes.Filters {
	return movexatypes.Filters{
		Include: h.Include,
		Exclude: h.Exclude,
		MinSize: h.MinSize,
		MaxSize: h.MaxSize,
	}
}
