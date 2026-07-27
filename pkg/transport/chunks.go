package transport

// ChunkRange is one planned chunk's byte range within an item.
type ChunkRange struct {
	PartNum int
	Offset  int64
	Length  int64
}

// PlanChunks divides size into chunkSize-sized ranges (the last one
// possibly shorter). Both a Transport actually executing a chunked transfer
// and the engine pre-registering expected chunk_state rows (so
// CountDoneChunks's total is correct from the very first checkpoint, not
// just once every chunk has been touched at least once) must use this same
// boundary math — otherwise their chunk numbering/offsets could silently
// diverge. chunkSize <= 0 or size <= chunkSize returns a single whole-item
// range starting at PartNum 1.
func PlanChunks(size, chunkSize int64) []ChunkRange {
	if chunkSize <= 0 || size <= chunkSize {
		return []ChunkRange{{PartNum: 1, Offset: 0, Length: size}}
	}
	n := int(size / chunkSize)
	if size%chunkSize != 0 {
		n++
	}
	ranges := make([]ChunkRange, n)
	for i := 0; i < n; i++ {
		off := int64(i) * chunkSize
		length := chunkSize
		if off+length > size {
			length = size - off
		}
		ranges[i] = ChunkRange{PartNum: i + 1, Offset: off, Length: length}
	}
	return ranges
}
