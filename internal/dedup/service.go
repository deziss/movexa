package dedup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/jackc/pgx/v5"
)

// Stats summarizes dedup performance over a byte stream.
type Stats struct {
	TotalBytes   int64         `json:"total_bytes"`
	DedupedBytes int64         `json:"deduped_bytes"`
	NewBytes     int64         `json:"new_bytes"`
	TotalBlocks  int64         `json:"total_blocks"`
	DedupBlocks  int64         `json:"dedup_blocks"`
	NewBlocks    int64         `json:"new_blocks"`
	Duration     time.Duration `json:"duration_ms"`
}

// Service coordinates FastCDC chunking and cross-host block dedup
// against Movexa's central database (internal/store).
type Service struct {
	store *store.Store
}

// NewService constructs a cross-host Dedup Service.
func NewService(st *store.Store) *Service {
	return &Service{store: st}
}

// LookupBlock queries the central store to determine if a block hash
// has already been transferred to dstRef across any host or worker.
func (s *Service) LookupBlock(ctx context.Context, hash []byte) (db.Block, bool, error) {
	block, err := s.store.GetBlock(ctx, hash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Block{}, false, nil
		}
		return db.Block{}, false, err
	}
	return block, true, nil
}

// RecordBlock upserts a block entry into the cross-host dedup index.
func (s *Service) RecordBlock(ctx context.Context, hash []byte, lengthB int64, dstRef string) (db.Block, error) {
	return s.store.UpsertBlock(ctx, hash, lengthB, dstRef)
}

// ProcessStream executes FastCDC chunking and BLAKE3 hashing over r,
// querying the cross-host store to compute dedup savings.
func (s *Service) ProcessStream(ctx context.Context, r io.Reader, dstRef string) (Stats, error) {
	start := time.Now()
	chunker := NewChunker()

	var stats Stats

	for block, err := range chunker.Split(r) {
		if err != nil {
			return stats, fmt.Errorf("dedup: chunk stream: %w", err)
		}

		stats.TotalBytes += block.Length
		stats.TotalBlocks++

		_, found, lerr := s.LookupBlock(ctx, block.Hash)
		if lerr != nil {
			return stats, fmt.Errorf("dedup: lookup block: %w", lerr)
		}

		if found {
			stats.DedupedBytes += block.Length
			stats.DedupBlocks++
		} else {
			stats.NewBytes += block.Length
			stats.NewBlocks++
			if dstRef != "" {
				if _, uerr := s.RecordBlock(ctx, block.Hash, block.Length, dstRef); uerr != nil {
					return stats, fmt.Errorf("dedup: record block: %w", uerr)
				}
			}
		}
	}

	stats.Duration = time.Since(start)
	return stats, nil
}
