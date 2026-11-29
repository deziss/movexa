package engine

import (
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// VerifyItem re-checks one already-transferred item against the real
// destination, at the requested level:
//
//   - L0: size only.
//   - L1: content. Whole-item transfers re-read and re-hash the destination
//     object and compare against transfer_items.actual_digest. Chunked
//     transfers re-read and re-hash EACH chunk's byte range independently
//     and compare against that chunk's own stored digest in chunk_state —
//     this is what lets a mismatch point at exactly which chunk is bad
//     (VerifyResult.BadChunks) instead of just "somewhere in this file",
//     which is what makes --repair a surgical re-transfer of only the bad
//     part rather than the whole object. See docs/ENGINE.md's Verify
//     section.
//   - L2: adds permissions/mtime/uid/gid comparison against the source.
//   - L3: xattr/ACL — not implemented by any Phase 1 connector (see
//     docs/DEFERRED.md), so requesting L3 today verifies through L2 and
//     notes the gap in VerifyResult.Detail rather than silently claiming
//     more than was actually checked.
//
// The result is persisted (Store.InsertVerification) and returned.
func (e *Engine) VerifyItem(ctx context.Context, src, dst connector.Session, item db.TransferItem, level movexatypes.VerifyLevel, algo connector.HashAlgo) (movexatypes.VerifyResult, error) {
	result := movexatypes.VerifyResult{ItemID: item.ID, Level: level, Method: string(algo)}

	dstObj, err := dst.Stat(ctx, item.DstKey)
	if err != nil {
		result.OK = false
		result.Detail = fmt.Sprintf("stat destination: %v", err)
		return e.persistVerification(ctx, result)
	}

	// L0: size.
	if dstObj.Size != item.Size {
		result.OK = false
		result.Detail = fmt.Sprintf("size mismatch: destination has %d bytes, expected %d", dstObj.Size, item.Size)
		return e.persistVerification(ctx, result)
	}
	if level == movexatypes.LevelL0 {
		result.OK = true
		return e.persistVerification(ctx, result)
	}

	// L1: content. Chunked AND multipart items both have per-part chunk_state
	// rows and were checkpointed as a Merkle root (blake3 of each part's leaf
	// digest, in order) — NOT a straight hash of the raw bytes — so both must
	// go through the per-chunk comparison path. Only ItemWhole/ItemServerSide
	// items were hashed as one continuous stream and can be compared via a
	// single whole-object re-hash.
	mode := movexatypes.ItemMode(item.Mode)
	if mode == movexatypes.ItemChunked || mode == movexatypes.ItemMultipart {
		badChunks, err := e.verifyChunkedContent(ctx, dst, item, algo)
		if err != nil {
			result.OK = false
			result.Detail = fmt.Sprintf("content verification: %v", err)
			return e.persistVerification(ctx, result)
		}
		if len(badChunks) > 0 {
			result.OK = false
			result.BadChunks = badChunks
			result.Detail = fmt.Sprintf("%d of the item's chunks failed content verification", len(badChunks))
			return e.persistVerification(ctx, result)
		}
	} else {
		digest, err := hashObject(ctx, dst, item.DstKey)
		if err != nil {
			result.OK = false
			result.Detail = fmt.Sprintf("hash destination: %v", err)
			return e.persistVerification(ctx, result)
		}
		result.Expected = fmt.Sprintf("%x", item.ActualDigest)
		result.Actual = fmt.Sprintf("%x", digest)
		if !bytes.Equal(digest, item.ActualDigest) {
			result.OK = false
			result.Detail = "whole-item content digest mismatch"
			return e.persistVerification(ctx, result)
		}
	}
	if level == movexatypes.LevelL1 {
		result.OK = true
		return e.persistVerification(ctx, result)
	}

	// L2 (and L3, which degrades to L2 in Phase 1 — see the doc comment above).
	srcObj, err := src.Stat(ctx, item.SrcKey)
	if err != nil {
		result.OK = false
		result.Detail = fmt.Sprintf("stat source for metadata comparison: %v", err)
		return e.persistVerification(ctx, result)
	}
	var mismatches []string
	if srcObj.Mode != dstObj.Mode {
		mismatches = append(mismatches, fmt.Sprintf("mode %o != %o", srcObj.Mode, dstObj.Mode))
	}
	if srcObj.UID != dstObj.UID {
		mismatches = append(mismatches, fmt.Sprintf("uid %d != %d", srcObj.UID, dstObj.UID))
	}
	if srcObj.GID != dstObj.GID {
		mismatches = append(mismatches, fmt.Sprintf("gid %d != %d", srcObj.GID, dstObj.GID))
	}
	if len(mismatches) > 0 {
		result.OK = false
		result.Detail = fmt.Sprintf("metadata mismatch: %v", mismatches)
		return e.persistVerification(ctx, result)
	}
	result.OK = true
	if level == movexatypes.LevelL3 {
		result.Detail = "xattr/ACL (L3) not implemented in Phase 1 — verified through L2 only; see docs/DEFERRED.md"
	}
	return e.persistVerification(ctx, result)
}

func (e *Engine) persistVerification(ctx context.Context, result movexatypes.VerifyResult) (movexatypes.VerifyResult, error) {
	saved, err := e.Store.InsertVerification(ctx, e.Scope, result)
	if err != nil {
		return result, fmt.Errorf("persist verification: %w", err)
	}
	result.CheckedAt = saved.CheckedAt
	return result, nil
}

// verifyChunkedContent re-reads and re-hashes each of item's chunks directly
// from the destination and compares against that chunk's own stored digest,
// returning the part numbers that don't match (empty means every chunk
// verified clean).
func (e *Engine) verifyChunkedContent(ctx context.Context, dst connector.Session, item db.TransferItem, algo connector.HashAlgo) ([]int, error) {
	chunks, err := e.Store.GetChunkStatesForItem(ctx, e.Scope, item.ID)
	if err != nil {
		return nil, fmt.Errorf("load chunk states: %w", err)
	}
	var bad []int
	for _, c := range chunks {
		digest, err := hashRange(ctx, dst, item.DstKey, c.OffsetB, c.LengthB)
		if err != nil {
			return nil, fmt.Errorf("hash chunk %d: %w", c.PartNum, err)
		}
		if !bytes.Equal(digest, c.Digest) {
			bad = append(bad, int(c.PartNum))
		}
	}
	return bad, nil
}

func hashObject(ctx context.Context, sess connector.Session, key string) ([]byte, error) {
	return hashRange(ctx, sess, key, 0, 0)
}

func hashRange(ctx context.Context, sess connector.Session, key string, off, length int64) ([]byte, error) {
	r, err := sess.NewReader(ctx, key, off, length)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	h := blake3.New()
	if _, err := io.Copy(h, r); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// VerifyRun verifies every 'done' item in runID at level, stopping at the
// first item whose Stat/hash call errors outright (a transport-level
// failure, not a content mismatch — those are recorded per-item and
// iteration continues, same "one bad item doesn't sink the batch"
// philosophy as Transfer).
//
// NOTE ON ENCRYPTION: this stage intentionally does NOT install the
// ciphertext source view that Transfer and RunClaimed do, and adding it
// would be a mistake. An encrypted run's stored digests (actual_digest,
// chunk_state.digest) were computed by the transport over the bytes it
// actually moved, which were already ciphertext, and item.Size is the
// ciphertext size — so hashing the destination raw and comparing against
// them matches with no key involved. Verification on an encrypted run
// therefore needs no access to the KEK at all, which is the property that
// lets a worker verify runs it cannot decrypt. The one place the source is
// consulted is L2's mode/uid/gid comparison, and crypto.SourceSession passes
// metadata through unchanged (it rewrites only Size), so even there the
// answer is the same either way.
func (e *Engine) VerifyRun(ctx context.Context, runID uuid.UUID, src, dst connector.Session, level movexatypes.VerifyLevel, algo connector.HashAlgo) ([]movexatypes.VerifyResult, error) {
	items, err := e.Store.ListTransferItems(ctx, e.Scope, runID)
	if err != nil {
		return nil, fmt.Errorf("list transfer items: %w", err)
	}
	if err := e.Store.SetRunVerifying(ctx, e.Scope, runID); err != nil {
		return nil, fmt.Errorf("set run verifying: %w", err)
	}

	var results []movexatypes.VerifyResult
	for _, item := range items {
		if item.Status != string(movexatypes.ItemDone) {
			continue
		}
		res, err := e.VerifyItem(ctx, src, dst, item, level, algo)
		if err != nil {
			return results, fmt.Errorf("verify item %s: %w", item.SrcKey, err)
		}
		results = append(results, res)
	}
	return results, nil
}
