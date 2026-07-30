-- Block-level dedup index queries (internal/dedup). Phase 1 is
-- LOCAL-DESTINATION-ONLY (see docs/DEFERRED.md's "Cross-host
-- content-addressed dedup" row): a blocks row means "this destination
-- already holds these bytes from some prior run to the SAME destination,"
-- nothing more.

-- name: GetBlock :one
-- Looks up a block by content hash to check dedup status before writing it
-- again to the same destination. pgx.ErrNoRows means this destination has
-- never recorded this exact content before.
SELECT * FROM blocks WHERE hash = $1;

-- name: UpsertBlock :one
-- Registers one reference to hash: a first sighting inserts refcount=1 with
-- the given dst_ref; every later sighting of the SAME hash (another item's
-- content deduplicating against it) increments refcount instead of erroring
-- and deliberately leaves dst_ref untouched -- the bytes it already points
-- to on this destination are still exactly what this hash means, so a later
-- caller with the same hash has nothing new to record there.
INSERT INTO blocks (hash, length_b, dst_ref, refcount)
VALUES ($1, $2, $3, 1)
ON CONFLICT (hash) DO UPDATE SET refcount = blocks.refcount + 1
RETURNING *;

-- name: DeleteBlock :execrows
-- Removes a block's index entry outright (e.g. a future `movexa gc`
-- reclaiming an entry whose refcount has dropped to zero). Phase 1 has no
-- path that decrements refcount itself, so there is no "reached zero"
-- trigger yet -- this is a direct, full removal, not a decrement.
DELETE FROM blocks WHERE hash = $1;
