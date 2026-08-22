package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"sort"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/selector"
	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

const (
	minChunkSize = 8 << 20   // 8MiB
	maxChunkSize = 512 << 20 // 512MiB
	targetChunks = 16
	// chunkThreshold: items at or below this size are never chunked
	// (ItemWhole) regardless of transport — chunking a file smaller than one
	// chunk buys nothing.
	chunkThreshold = minChunkSize
	// multipartThreshold: below this, a "multipart"-capable destination
	// still just gets a single whole-object write — S3's own multipart
	// minimum part size is 5MiB, so anything under that can't even be
	// split into two valid parts.
	multipartThreshold = 5 << 20
)

// PlanResult is what Plan returns: the materialized movexatypes.Plan plus
// the two Sessions it opened (kept open — Transfer, called next by the
// caller, reuses them instead of re-resolving secrets/re-dialing). Callers
// must Close both when done with the run.
type PlanResult struct {
	Plan     movexatypes.Plan
	Src, Dst connector.Session
}

// Endpoints bundles everything OpenEndpoints resolved: the live Sessions
// (what callers move bytes through), the parsed Endpoints, and the
// Connectors themselves (needed for Capabilities() when building a
// transport.Profile — see planWithSessions).
type Endpoints struct {
	Src, Dst         connector.Session
	SrcEp, DstEp     connector.Endpoint
	SrcConn, DstConn connector.Connector
}

// Close closes both sessions, ignoring individual errors — used on cleanup
// paths where the caller already has a more specific error to report.
func (ep Endpoints) Close() {
	if ep.Src != nil {
		ep.Src.Close()
	}
	if ep.Dst != nil {
		ep.Dst.Close()
	}
}

// OpenEndpoints opens jobSpec's source and destination as live Sessions —
// the shared "connect to both sides" step Plan, and standalone `movexa
// verify`/`movexa resume` invocations (which don't have Plan's Sessions
// sitting around from the same process), all need. On error, whichever
// session DID open successfully is closed before returning, so callers
// never need to guess whether cleanup is required on the error path.
func (e *Engine) OpenEndpoints(ctx context.Context, jobSpec movexatypes.JobSpec) (Endpoints, error) {
	srcEp, srcConn, err := connector.OpenURI(jobSpec.Source.URI, jobSpec.Source.Secret)
	if err != nil {
		return Endpoints{}, fmt.Errorf("engine: source: %w", err)
	}
	src, err := srcConn.Open(ctx, srcEp)
	if err != nil {
		return Endpoints{}, fmt.Errorf("engine: open source %s: %w", srcEp, err)
	}

	dstEp, dstConn, err := connector.OpenURI(jobSpec.Dest.URI, jobSpec.Dest.Secret)
	if err != nil {
		src.Close()
		return Endpoints{}, fmt.Errorf("engine: dest: %w", err)
	}
	dst, err := dstConn.Open(ctx, dstEp)
	if err != nil {
		src.Close()
		return Endpoints{}, fmt.Errorf("engine: open dest %s: %w", dstEp, err)
	}
	return Endpoints{Src: src, Dst: dst, SrcEp: srcEp, DstEp: dstEp, SrcConn: srcConn, DstConn: dstConn}, nil
}

// Plan runs Discover+Plan for jobSpec against runID (already created via
// Store.CreateRun by the caller — see internal/cli/plan.go). It opens both
// endpoints, streams both trees (see discoverAll's Phase 1 in-memory
// simplification), diffs them, picks a transport via internal/selector
// (unless jobSpec.Transport pins one explicitly), sizes chunks per item,
// persists plan_items and transfer_items, and transitions the run to
// 'planned'. See docs/ENGINE.md's Plan section.
func (e *Engine) Plan(ctx context.Context, runID uuid.UUID, jobSpec movexatypes.JobSpec) (PlanResult, error) {
	ep, err := e.OpenEndpoints(ctx, jobSpec)
	if err != nil {
		return PlanResult{}, err
	}

	result, err := e.planWithSessions(ctx, runID, jobSpec, ep.SrcEp, ep.DstEp, ep.SrcConn, ep.DstConn, ep.Src, ep.Dst)
	if err != nil {
		ep.Close()
		return PlanResult{}, err
	}
	return result, nil
}

func (e *Engine) planWithSessions(
	ctx context.Context, runID uuid.UUID, jobSpec movexatypes.JobSpec,
	srcEp, dstEp connector.Endpoint, srcConn, dstConn connector.Connector,
	src, dst connector.Session,
) (PlanResult, error) {
	srcObjs, err := discoverAll(ctx, src)
	if err != nil {
		return PlanResult{}, err
	}
	dstObjs, err := discoverAll(ctx, dst)
	if err != nil {
		return PlanResult{}, err
	}

	items, fileProfile, err := diff(jobSpec, srcObjs, dstObjs)
	if err != nil {
		return PlanResult{}, err
	}

	srcCaps := srcConn.Capabilities()
	dstCaps := dstConn.Capabilities()
	profile := transport.Profile{
		SameBackend: srcEp.Scheme == dstEp.Scheme,
		Src:         srcCaps,
		Dst:         dstCaps,
		Continuous:  jobSpec.Mode == movexatypes.ModeContinuous,
		Net:         networkProfile(srcCaps, dstCaps),
		Files:       fileProfile,
	}
	chosen, decision, err := pickTransport(jobSpec.Transport, profile)
	if err != nil {
		return PlanResult{}, err
	}

	if _, err := e.Store.BulkInsertPlanItems(ctx, e.Scope, runID, items); err != nil {
		return PlanResult{}, fmt.Errorf("engine: persist plan items: %w", err)
	}

	var totalBytes int64
	var seeds []store.TransferItemSeed
	for _, it := range items {
		if it.Op != movexatypes.OpCreate && it.Op != movexatypes.OpUpdate {
			continue
		}
		totalBytes += it.Bytes
		mode := itemModeFor(chosen.Name(), profile, it.Bytes)
		var chunkSize int64
		if mode == movexatypes.ItemChunked {
			chunkSize = chunkSizeFor(it.Bytes)
		}
		seeds = append(seeds, store.TransferItemSeed{
			SrcKey: it.Key, DstKey: it.Key, Size: it.Bytes, Mode: mode, ChunkSize: chunkSize,
		})
	}
	if len(seeds) > 0 {
		if _, err := e.Store.BulkInsertTransferItems(ctx, e.Scope, runID, seeds); err != nil {
			return PlanResult{}, fmt.Errorf("engine: persist transfer items: %w", err)
		}
	}

	decisionJSON, err := json.Marshal(decision)
	if err != nil {
		return PlanResult{}, fmt.Errorf("engine: marshal decision: %w", err)
	}
	if _, err := e.Store.SetRunPlanned(ctx, e.Scope, runID, chosen.Name(), decisionJSON, totalBytes, int32(len(seeds))); err != nil {
		return PlanResult{}, fmt.Errorf("engine: set run planned: %w", err)
	}

	plan := movexatypes.Plan{
		RunID: runID, Transport: chosen.Name(), Reason: decision.Reason,
		Items: items, TotalBytes: totalBytes, Counts: countOps(items),
	}
	return PlanResult{Plan: plan, Src: src, Dst: dst}, nil
}

// diff compares source and destination listings and decides an Op + Reason
// per key. Directory entries never get their own PlanItem — parent
// directories are created implicitly by the destination connector when the
// first file under them is written (see connectors/local's NewWriter,
// which MkdirAlls the parent). Phase 1 simplification: "incremental" mode
// falls back to the same size/mtime comparison as oneshot when neither
// connector implements connector.Verifier for a cheap content checksum —
// see docs/DEFERRED.md.
func diff(jobSpec movexatypes.JobSpec, srcObjs, dstObjs map[string]connector.Object) ([]movexatypes.PlanItem, transport.FileProfile, error) {
	keys := make([]string, 0, len(srcObjs))
	for k := range srcObjs {
		keys = append(keys, k)
	}
	sort.Strings(keys) // deterministic plan output.

	var items []movexatypes.PlanItem
	var sizes []int64

	for _, key := range keys {
		srcObj := srcObjs[key]
		if srcObj.Kind == connector.KindDir {
			continue
		}
		if !passesFilters(jobSpec.Filters, key, srcObj.Size) {
			continue
		}

		dstObj, exists := dstObjs[key]
		switch {
		case !exists:
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpCreate, Reason: "new", Src: srcObj, Bytes: srcObj.Size})
			sizes = append(sizes, srcObj.Size)
		case srcObj.Size != dstObj.Size:
			d := dstObj
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpUpdate, Reason: "size-diff", Src: srcObj, Dst: &d, Bytes: srcObj.Size})
			sizes = append(sizes, srcObj.Size)
		case srcObj.ModTime.After(dstObj.ModTime):
			d := dstObj
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpUpdate, Reason: "mtime-newer", Src: srcObj, Dst: &d, Bytes: srcObj.Size})
			sizes = append(sizes, srcObj.Size)
		default:
			d := dstObj
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpSkip, Reason: "identical", Src: srcObj, Dst: &d, Bytes: 0})
		}
	}

	if jobSpec.Mode == movexatypes.ModeMirror {
		dstKeys := make([]string, 0, len(dstObjs))
		for k := range dstObjs {
			dstKeys = append(dstKeys, k)
		}
		sort.Strings(dstKeys)
		for _, key := range dstKeys {
			dstObj := dstObjs[key]
			if dstObj.Kind == connector.KindDir {
				continue
			}
			if _, existsInSrc := srcObjs[key]; existsInSrc {
				continue
			}
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpDelete, Reason: "dest-only", Dst: &dstObj})
		}
	}

	return items, fileProfileFrom(sizes), nil
}

func passesFilters(f movexatypes.Filters, key string, size int64) bool {
	base := path.Base(key)
	if len(f.Include) > 0 {
		matched := false
		for _, pat := range f.Include {
			if ok, _ := path.Match(pat, base); ok {
				matched = true
				break
			}
			if ok, _ := path.Match(pat, key); ok {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	for _, pat := range f.Exclude {
		if ok, _ := path.Match(pat, base); ok {
			return false
		}
		if ok, _ := path.Match(pat, key); ok {
			return false
		}
	}
	if f.MinSize != "" {
		if min, err := spec.ParseSize(f.MinSize); err == nil && size < min {
			return false
		}
	}
	if f.MaxSize != "" {
		if max, err := spec.ParseSize(f.MaxSize); err == nil && size > max {
			return false
		}
	}
	return true
}

func fileProfileFrom(sizes []int64) transport.FileProfile {
	if len(sizes) == 0 {
		return transport.FileProfile{}
	}
	sorted := append([]int64(nil), sizes...)
	slices.Sort(sorted)

	var total, largest int64
	for _, s := range sorted {
		total += s
		if s > largest {
			largest = s
		}
	}
	median := sorted[len(sorted)/2]
	return transport.FileProfile{
		Count:        int64(len(sorted)),
		TotalBytes:   total,
		LargestBytes: largest,
		MedianBytes:  median,
	}
}

// networkProfile derives a coarse NetworkProfile from both connectors'
// reported Locality. NAT detection isn't implemented in Phase 1 (NATBoth is
// always false) — see docs/DEFERRED.md; this only affects whether the croc
// selector rule can ever fire, and croc isn't registered until a later
// build step anyway.
func networkProfile(src, dst connector.Caps) transport.NetworkProfile {
	worse := max(src.Location, dst.Location)
	class := transport.NetLAN
	if worse >= connector.LocalityWAN {
		class = transport.NetWAN
	}
	return transport.NetworkProfile{Class: class}
}

// pickTransport honors an explicit non-"auto" request from the job spec
// (failing fast if that transport isn't registered in this build — silently
// falling back would violate the principle that `movexa plan` shows exactly
// what will happen), otherwise defers to internal/selector.Select.
func pickTransport(requested string, profile transport.Profile) (transport.Transport, transport.Decision, error) {
	if requested != "" && requested != "auto" {
		t := transport.Get(requested)
		if t == nil {
			return nil, transport.Decision{}, fmt.Errorf("engine: requested transport %q is not registered in this build", requested)
		}
		return t, transport.Decision{Transport: t.Name(), Score: 0, Reason: "explicitly requested by job spec"}, nil
	}
	t, dec := selector.Select(profile)
	if t == nil {
		return nil, transport.Decision{}, fmt.Errorf("engine: transport selection failed: %s", dec.Reason)
	}
	return t, dec, nil
}

func itemModeFor(transportName string, profile transport.Profile, size int64) movexatypes.ItemMode {
	switch {
	case transportName == "servercopy" && profile.SameBackend && profile.Src.ServerCopy && profile.Dst.ServerCopy:
		return movexatypes.ItemServerSide
	case transportName == "multipart" && profile.Dst.Multipart && size > multipartThreshold:
		return movexatypes.ItemMultipart
	case size > chunkThreshold:
		return movexatypes.ItemChunked
	default:
		return movexatypes.ItemWhole
	}
}

// chunkSizeFor computes an adaptive chunk size targeting ~targetChunks
// chunks per item, clamped to [minChunkSize, maxChunkSize]. Only meaningful
// for ItemChunked/ItemMultipart items — callers don't need it for ItemWhole.
func chunkSizeFor(size int64) int64 {
	cs := max(size/targetChunks, minChunkSize)
	return min(cs, maxChunkSize)
}

func countOps(items []movexatypes.PlanItem) movexatypes.PlanCounts {
	var c movexatypes.PlanCounts
	for _, it := range items {
		switch it.Op {
		case movexatypes.OpCreate:
			c.Create++
		case movexatypes.OpUpdate:
			c.Update++
		case movexatypes.OpDelete:
			c.Delete++
		case movexatypes.OpSkip:
			c.Skip++
		}
	}
	return c
}
