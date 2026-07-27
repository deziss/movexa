package transport_test

import (
	"testing"

	"github.com/deziss/movexa/pkg/transport"
)

func TestPlanChunksWholeItemCases(t *testing.T) {
	cases := []struct {
		name            string
		size, chunkSize int64
	}{
		{"zero chunk size means whole item", 100, 0},
		{"negative chunk size means whole item", 100, -1},
		{"size equal to chunk size means whole item", 100, 100},
		{"size smaller than chunk size means whole item", 50, 100},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := transport.PlanChunks(tc.size, tc.chunkSize)
			if len(got) != 1 {
				t.Fatalf("PlanChunks(%d, %d) = %v, want exactly 1 range", tc.size, tc.chunkSize, got)
			}
			if got[0].PartNum != 1 || got[0].Offset != 0 || got[0].Length != tc.size {
				t.Fatalf("PlanChunks(%d, %d) = %+v, want {PartNum:1 Offset:0 Length:%d}", tc.size, tc.chunkSize, got[0], tc.size)
			}
		})
	}
}

func TestPlanChunksEvenDivision(t *testing.T) {
	got := transport.PlanChunks(30, 10)
	want := []transport.ChunkRange{
		{PartNum: 1, Offset: 0, Length: 10},
		{PartNum: 2, Offset: 10, Length: 10},
		{PartNum: 3, Offset: 20, Length: 10},
	}
	assertChunksEqual(t, got, want)
}

func TestPlanChunksLastChunkShorter(t *testing.T) {
	got := transport.PlanChunks(25, 10)
	want := []transport.ChunkRange{
		{PartNum: 1, Offset: 0, Length: 10},
		{PartNum: 2, Offset: 10, Length: 10},
		{PartNum: 3, Offset: 20, Length: 5},
	}
	assertChunksEqual(t, got, want)
}

func TestPlanChunksCoverEntireRangeWithNoGapsOrOverlaps(t *testing.T) {
	for _, size := range []int64{1, 7, 8 << 20, 20<<20 + 1, 100 << 20} {
		for _, chunkSize := range []int64{1 << 20, 7 << 20, 8 << 20} {
			ranges := transport.PlanChunks(size, chunkSize)
			var covered int64
			for i, r := range ranges {
				if r.Offset != covered {
					t.Fatalf("size=%d chunkSize=%d: range[%d].Offset = %d, want %d (no gap/overlap)", size, chunkSize, i, r.Offset, covered)
				}
				if r.PartNum != i+1 {
					t.Fatalf("size=%d chunkSize=%d: range[%d].PartNum = %d, want %d", size, chunkSize, i, r.PartNum, i+1)
				}
				covered += r.Length
			}
			if covered != size {
				t.Fatalf("size=%d chunkSize=%d: ranges cover %d bytes total, want %d", size, chunkSize, covered, size)
			}
		}
	}
}

func assertChunksEqual(t *testing.T, got, want []transport.ChunkRange) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d ranges, want %d: got=%+v want=%+v", len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("range[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}
