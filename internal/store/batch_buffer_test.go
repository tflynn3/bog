package store

import "testing"

func TestBatchBufferSizeClasses(t *testing.T) {
	for _, tc := range []struct{ size, capacity int }{
		{0, 0}, {127, 127}, {8191, 8191}, {8192, 16 << 10}, {16 << 10, 16 << 10},
		{16<<10 + 1, 32 << 10}, {32111, 32 << 10}, {64<<10 + 1, 128 << 10},
		{128<<10 + 1, 256 << 10}, {256 << 10, 256 << 10}, {256<<10 + 1, 256<<10 + 1},
	} {
		first, second := TakeBatchBuffer(tc.size), TakeBatchBuffer(tc.size)
		if len(first) != tc.size || cap(first) != tc.capacity || BatchBufferCapacity(tc.size) != tc.capacity {
			t.Errorf("size %d: got len=%d cap=%d charge=%d, want cap=%d", tc.size, len(first), cap(first), BatchBufferCapacity(tc.size), tc.capacity)
		}
		if tc.size != 0 && &first[0] == &second[0] {
			t.Errorf("size %d: simultaneous borrowers share backing", tc.size)
		}
		PutBatchBuffer(first)
		PutBatchBuffer(second)
	}
	var held [][]byte
	for range 32 {
		held = append(held, TakeBatchBuffer(256<<10), TakeBatchBuffer(16<<10))
	}
	for _, buffer := range held {
		PutBatchBuffer(buffer)
	}
	batchBuffers.Lock()
	defer batchBuffers.Unlock()
	var idleBytes int
	for i, pool := range batchBuffers.class {
		idleBytes += len(pool) * (minReusableBatchBytes << i)
	}
	if idleBytes > idleBatchBufferBytes || batchBuffers.bytes != idleBytes {
		t.Fatalf("idle buffers retain %d bytes, accounting %d, limit %d", idleBytes, batchBuffers.bytes, idleBatchBufferBytes)
	}
}
