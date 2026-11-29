package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"sort"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/crypto"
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
	// Encryption, plan side, in one paragraph: discover through the ciphertext
	// view so every size downstream is a ciphertext size, mint the run's data
	// key, and persist its envelope in the same statement that makes the run
	// claimable. See this file's counterpart crypto.go for why the view is the
	// whole integration, and crypto.SourceSession for what it changes about the
	// session it wraps.
	//
	// Ordering matters: keys are minted before discovery only so that a KEK that
	// cannot be resolved fails before we touch either endpoint's listing.
	var (
		keys      *crypto.Run
		envelope  []byte
		srcView   = src
		encrypted = jobSpec.EncryptionEnabled()
	)
	if encrypted {
		var err error
		keys, envelope, err = planKeys(ctx, jobSpec, runID)
		if err != nil {
			return PlanResult{}, err
		}
		if err := checkTransportEncryptable(jobSpec.Transport); err != nil {
			return PlanResult{}, err
		}
		srcView, err = encryptedSource(src, keys)
		if err != nil {
			return PlanResult{}, err
		}
	}

	srcObjs, err := discoverAll(ctx, srcView)
	if err != nil {
		return PlanResult{}, err
	}
	dstObjs, err := discoverAll(ctx, dst)
	if err != nil {
		return PlanResult{}, err
	}

	items, fileProfile, err := diff(jobSpec, srcObjs, dstObjs, encrypted)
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
		Encrypt:     encrypted,
		Net:         networkProfile(srcCaps, dstCaps),
		Files:       fileProfile,
	}
	chosen, decision, err := pickTransport(jobSpec.Transport, profile)
	if err != nil {
		return PlanResult{}, err
	}
	// The selector honors Profile.Encrypt (see internal/selector), but an
	// explicitly pinned transport never reaches Select, so the check has to be
	// here as well rather than only above where it can short-circuit early.
	if encrypted {
		if err := checkTransportEncryptable(chosen.Name()); err != nil {
			return PlanResult{}, err
		}
	}

	if _, err := e.Store.BulkInsertPlanItems(ctx, e.Scope, runID, items); err != nil {
		return PlanResult{}, fmt.Errorf("engine: persist plan items: %w", err)
	}

	var totalBytes, wireBytes int64
	var seeds []store.TransferItemSeed
	for _, it := range items {
		if it.Op != movexatypes.OpCreate && it.Op != movexatypes.OpUpdate {
			continue
		}
		totalBytes += it.Bytes
		mode := itemModeFor(chosen.Name(), profile, it.Bytes)
		var chunkSize int64
		switch mode {
		case movexatypes.ItemChunked:
			chunkSize = chunkSizeFor(it.Bytes)
		case movexatypes.ItemMultipart:
			// Left zero: transports/multipart picks its own part size and
			// clamps it to S3's 5 MiB minimum. Encryption cannot leave it zero
			// (see below), because that clamp produces part boundaries which are
			// not crypto-frame boundaries.
			chunkSize = 0
		}

		// itemSize/wireSize are what transfer_items.size and the run's progress
		// total must hold: ciphertext on an encrypted run, since that is the
		// number of bytes that actually land at the destination and therefore the
		// number Verify's L0 size check compares against. it.Bytes stays
		// plaintext for the human-facing Plan.
		itemSize, wireSize := it.Bytes, it.Bytes
		if encrypted {
			plainChunk := chunkSize
			if mode == movexatypes.ItemMultipart {
				// chunkSize was left zero above because the multipart transport
				// derives its own part size; encryption has to pick one, since a
				// transport-chosen size (clamped to S3's 5 MiB minimum) would not
				// be a whole number of crypto frames and the part boundaries would
				// fall inside authenticated frames. chunkSizeFor's 8 MiB floor is
				// already above that 5 MiB minimum, so the ciphertext chunk clears
				// it without the transport's clamp ever firing.
				plainChunk = chunkSizeFor(it.Bytes)
			}
			itemSize, chunkSize = encryptedChunking(it.Bytes, plainChunk)
			wireSize = itemSize
		}
		wireBytes += wireSize

		seeds = append(seeds, store.TransferItemSeed{
			SrcKey: it.Key, DstKey: it.Key, Size: itemSize, Mode: mode, ChunkSize: chunkSize,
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
	// runs.total_bytes is wireBytes, not totalBytes, and has to be: Transfer
	// accumulates bytes_done from transfer_items.size, so mixing a plaintext total
	// with a ciphertext done-count would have `movexa status` report a transfer
	// running past 100% of itself on every encrypted run.
	if _, err := e.Store.SetRunPlanned(ctx, e.Scope, runID, chosen.Name(), decisionJSON, wireBytes, int32(len(seeds)), envelope); err != nil {
		return PlanResult{}, fmt.Errorf("engine: set run planned: %w", err)
	}

	plan := movexatypes.Plan{
		RunID: runID, Transport: chosen.Name(), Reason: decision.Reason,
		Items: items, TotalBytes: totalBytes, WireBytes: wireBytes, Counts: countOps(items),
		Encrypted: encrypted,
	}
	if keys != nil {
		plan.Cipher = string(keys.Cipher)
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
//
// encrypted says srcObjs came from a crypto.SourceSession, so its
// connector.Object.Size values are *ciphertext* sizes. Two consequences, and
// they point in opposite directions, which is why both are spelled out:
//
//   - The size COMPARISON stays raw (source size vs destination size, whatever
//     unit each is in), because on an encrypted run the destination is holding
//     ciphertext too. Converting the source to plaintext and comparing that
//     against the destination would flag every correctly-copied file as
//     "size-diff" forever, so an encrypted job would never converge. A leftover
//     plaintext file from before encryption was enabled has a different size
//     than the ciphertext the run wants, so it is correctly re-copied.
//   - What gets REPORTED (PlanItem.Bytes, filters, run totals) is the
//     PLAINTEXT size, because that is the size of the operator's file. Framing
//     overhead is Movexa's business, not something `movexa plan` should quote
//     as if the user's file had grown. PlanItem.Src keeps the ciphertext object,
//     which is what Transfer later moves.
func diff(jobSpec movexatypes.JobSpec, srcObjs, dstObjs map[string]connector.Object, encrypted bool) ([]movexatypes.PlanItem, transport.FileProfile, error) {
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
		// plainSize is the size of the operator's file, which is what filters and
		// every byte count downstream mean. Unencrypted, it is srcObj.Size.
		plainSize := srcObj.Size
		if encrypted {
			n, err := crypto.PlaintextSize(srcObj.Size)
			if err != nil {
				return nil, transport.FileProfile{}, fmt.Errorf("engine: %s: ciphertext size %d: %w", key, srcObj.Size, err)
			}
			plainSize = n
		}
		if !passesFilters(jobSpec.Filters, key, plainSize) {
			continue
		}

		dstObj, exists := dstObjs[key]
		switch {
		case !exists:
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpCreate, Reason: "new", Src: srcObj, Bytes: plainSize})
			sizes = append(sizes, plainSize)
		case srcObj.Size != dstObj.Size:
			d := dstObj
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpUpdate, Reason: "size-diff", Src: srcObj, Dst: &d, Bytes: plainSize})
			sizes = append(sizes, plainSize)
		case srcObj.ModTime.After(dstObj.ModTime):
			d := dstObj
			items = append(items, movexatypes.PlanItem{Key: key, Op: movexatypes.OpUpdate, Reason: "mtime-newer", Src: srcObj, Dst: &d, Bytes: plainSize})
			sizes = append(sizes, plainSize)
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
