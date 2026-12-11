package goavro

// preallocCount returns how many elements to preallocate for a block whose
// declared count is blockCount, when only bufLen bytes remain to decode. The
// declared count comes from untrusted input, so it must not drive allocation
// on its own: valid data needs at least one byte per element for the types
// that matter here, and append grows the slice if the data really is larger.
func preallocCount(blockCount int64, bufLen int) int64 {
	if blockCount > int64(bufLen) {
		return int64(bufLen)
	}
	return blockCount
}
