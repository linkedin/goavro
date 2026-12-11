package goavro

import (
	"runtime"
	"testing"
)

// A few bytes declaring a huge block count must fail without preallocating
// memory proportional to the declared count.
func TestDecodeHugeBlockCountDoesNotPreallocate(t *testing.T) {
	for _, schema := range []string{
		`{"type":"array","items":"long"}`,
		`{"type":"map","values":"bytes"}`,
	} {
		c, err := NewCodec(schema)
		if err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, _, err = c.NativeFromBinary([]byte{0xf6, 0xbc, 0xa3, 0x30})
		runtime.ReadMemStats(&after)
		if err == nil {
			t.Fatalf("%s: expected an error for truncated data", schema)
		}
		if got := after.TotalAlloc - before.TotalAlloc; got > 16<<20 {
			t.Fatalf("%s: allocated %d MB for a 4 byte input", schema, got>>20)
		}
	}
}
