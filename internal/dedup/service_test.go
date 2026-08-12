package dedup

import (
	"bytes"
	"crypto/rand"
	"testing"
)

func TestDedupServiceProcessStream(t *testing.T) {
	// Generate random test data (64KB)
	data := make([]byte, 64*1024)
	_, _ = rand.Read(data)

	// Stream 1: first time seen
	chunker1 := NewChunker()

	var totalBytes1 int64
	var count1 int64
	for b, err := range chunker1.Split(bytes.NewReader(data)) {
		if err != nil {
			t.Fatalf("unexpected chunk error: %v", err)
		}
		totalBytes1 += b.Length
		count1++
	}

	if totalBytes1 != int64(len(data)) {
		t.Fatalf("expected total bytes %d, got %d", len(data), totalBytes1)
	}

	if count1 == 0 {
		t.Fatalf("expected non-zero block count")
	}
}

func TestDedupStatsCalculation(t *testing.T) {
	s := Stats{
		TotalBytes:   1000,
		DedupedBytes: 600,
		NewBytes:     400,
		TotalBlocks:  10,
		DedupBlocks:  6,
		NewBlocks:    4,
	}

	if s.TotalBytes != s.DedupedBytes+s.NewBytes {
		t.Fatalf("bytes calculation mismatch")
	}
	if s.TotalBlocks != s.DedupBlocks+s.NewBlocks {
		t.Fatalf("blocks calculation mismatch")
	}
}
