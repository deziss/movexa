// Package spec decodes a Movexa job spec file into pkg/movexatypes.JobSpec.
// YAML/JSON (Decode, via sigs.k8s.io/yaml — JSON is valid YAML) and HCL
// (DecodeHCL, see hcl.go) are both supported, converging on the same
// JobSpec shape and the same applyDefaults/validate logic below, so a spec
// means the same thing regardless of which encoding wrote it.
package spec

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"

	"github.com/deziss/movexa/pkg/movexatypes"
)

// Load reads and decodes a job spec file, applying defaults and validating
// required fields. A ".hcl" extension (case-insensitive) dispatches to the
// HCL adapter (see hcl.go); anything else is decoded as YAML/JSON.
func Load(path string) (movexatypes.JobSpec, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return movexatypes.JobSpec{}, fmt.Errorf("spec: read %s: %w", path, err)
	}
	if strings.EqualFold(filepath.Ext(path), ".hcl") {
		return decodeHCL(raw, path)
	}
	return Decode(raw)
}

// Decode parses raw YAML bytes into a JobSpec, applying defaults and
// validating required fields. Exported separately from Load so callers with
// an in-memory spec (the REST API's POST /jobs, which accepts a YAML or
// JSON body — JSON is valid YAML) don't need a temp file.
func Decode(raw []byte) (movexatypes.JobSpec, error) {
	var s movexatypes.JobSpec
	if err := yaml.Unmarshal(raw, &s); err != nil {
		return movexatypes.JobSpec{}, fmt.Errorf("spec: parse: %w", err)
	}
	applyDefaults(&s)
	if err := validate(s); err != nil {
		return movexatypes.JobSpec{}, err
	}
	return s, nil
}

func applyDefaults(s *movexatypes.JobSpec) {
	if s.Source.URI != "" && !strings.Contains(s.Source.URI, "://") && (strings.HasPrefix(s.Source.URI, "/") || strings.HasPrefix(s.Source.URI, "./") || strings.HasPrefix(s.Source.URI, "~")) {
		s.Source.URI = "file://" + s.Source.URI
	}
	if strings.HasPrefix(s.Source.URI, "file://") && !strings.HasPrefix(s.Source.URI, "file:///") {
		s.Source.URI = strings.Replace(s.Source.URI, "file://", "file:///", 1)
	}
	if s.Dest.URI != "" && !strings.Contains(s.Dest.URI, "://") && (strings.HasPrefix(s.Dest.URI, "/") || strings.HasPrefix(s.Dest.URI, "./") || strings.HasPrefix(s.Dest.URI, "~")) {
		s.Dest.URI = "file://" + s.Dest.URI
	}
	if strings.HasPrefix(s.Dest.URI, "file://") && !strings.HasPrefix(s.Dest.URI, "file:///") {
		s.Dest.URI = strings.Replace(s.Dest.URI, "file://", "file:///", 1)
	}
	if s.Mode == "" {
		s.Mode = movexatypes.ModeOneshot
	}
	if s.Transport == "" {
		s.Transport = "auto"
	}
	if s.Verify.Mode == "" {
		s.Verify.Mode = movexatypes.VerifyChecksum
	}
	if s.Verify.Hash == "" {
		s.Verify.Hash = "blake3"
	}
	if s.Options.Concurrency <= 0 {
		s.Options.Concurrency = 4
	}
	if s.Options.Retries <= 0 {
		s.Options.Retries = 3
	}
}

func validate(s movexatypes.JobSpec) error {
	var errs []string
	if s.Name == "" {
		errs = append(errs, "name is required")
	}
	if s.Source.URI == "" {
		errs = append(errs, "source.uri is required")
	}
	if s.Dest.URI == "" {
		errs = append(errs, "dest.uri is required")
	}
	switch s.Mode {
	case movexatypes.ModeOneshot, movexatypes.ModeMirror, movexatypes.ModeIncremental, movexatypes.ModeContinuous:
	default:
		errs = append(errs, fmt.Sprintf("mode %q is not one of oneshot|mirror|incremental|continuous", s.Mode))
	}
	switch s.Verify.Mode {
	case movexatypes.VerifyNone, movexatypes.VerifySize, movexatypes.VerifyQuick, movexatypes.VerifyChecksum, movexatypes.VerifyDeep:
	default:
		errs = append(errs, fmt.Sprintf("verify.mode %q is not one of none|size|quick|checksum|deep", s.Verify.Mode))
	}
	if s.Options.PartSize != "" {
		if _, err := ParseSize(s.Options.PartSize); err != nil {
			errs = append(errs, fmt.Sprintf("options.part_size: %v", err))
		}
	}
	if s.Options.BWLimit != "" {
		if _, err := ParseRate(s.Options.BWLimit); err != nil {
			errs = append(errs, fmt.Sprintf("options.bw_limit: %v", err))
		}
	}
	if s.Filters.MinSize != "" {
		if _, err := ParseSize(s.Filters.MinSize); err != nil {
			errs = append(errs, fmt.Sprintf("filters.min_size: %v", err))
		}
	}
	if s.Filters.MaxSize != "" {
		if _, err := ParseSize(s.Filters.MaxSize); err != nil {
			errs = append(errs, fmt.Sprintf("filters.max_size: %v", err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("spec: invalid job spec: %s", strings.Join(errs, "; "))
	}
	return nil
}

var sizeRe = regexp.MustCompile(`(?i)^\s*([0-9]+(?:\.[0-9]+)?)\s*([kmgt]i?b?|b)?\s*$`)

var units = map[string]float64{
	"":    1,
	"b":   1,
	"kb":  1e3,
	"mb":  1e6,
	"gb":  1e9,
	"tb":  1e12,
	"kib": 1 << 10,
	"mib": 1 << 20,
	"gib": 1 << 30,
	"tib": 1 << 40,
}

// ParseSize parses a human-readable size like "16MiB", "500KB", "2GiB", or a
// bare number of bytes, into a byte count. Both IEC (KiB/MiB/GiB/TiB, base
// 1024) and SI (KB/MB/GB/TB, base 1000) units are accepted, case-insensitive.
func ParseSize(s string) (int64, error) {
	m := sizeRe.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("%q is not a valid size (e.g. \"16MiB\", \"500KB\", \"1024\")", s)
	}
	n, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		return 0, fmt.Errorf("%q: %w", s, err)
	}
	mult, ok := units[strings.ToLower(m[2])]
	if !ok {
		return 0, fmt.Errorf("%q: unknown unit %q", s, m[2])
	}
	return int64(n * mult), nil
}

// ParseRate parses a human-readable rate like "100MiB/s" into bytes per
// second. A bare size with no "/s" suffix is also accepted (treated as a
// per-second rate) so "100MiB" and "100MiB/s" behave the same.
func ParseRate(s string) (int64, error) {
	trimmed := strings.TrimSuffix(strings.TrimSpace(s), "/s")
	return ParseSize(trimmed)
}
