package store

import "sync"

const (
	minReusableBatchBytes = 16 << 10
	reusableBatchBytes    = 256 << 10
	idleBatchBufferBytes  = 4 << 20
)

// Keep at most 4 MiB of idle buffers across ingest and queries. Separate
// classes keep short frame reads and small batches from retaining 256 KiB
// each. Live buffers count against the request's admission budget.
var batchBuffers struct {
	sync.Mutex
	bytes int
	class [5][][]byte
}

// BatchBufferCapacity returns the backing bytes to reserve before borrowing
// a request buffer of size bytes.
func BatchBufferCapacity(size int) int {
	if size >= minReusableBatchBytes/2 && size <= reusableBatchBytes {
		for capacity := minReusableBatchBytes; ; capacity *= 2 {
			if size <= capacity {
				return capacity
			}
		}
	}
	return size
}

// TakeBatchBuffer returns exclusive storage for a complete overwrite.
// Call PutBatchBuffer once when all readers are finished.
func TakeBatchBuffer(size int) []byte {
	capacity := BatchBufferCapacity(size)
	if class := batchBufferClass(capacity); class >= 0 {
		batchBuffers.Lock()
		pool := batchBuffers.class[class]
		if n := len(pool); n != 0 {
			b := pool[n-1]
			pool[n-1] = nil
			batchBuffers.class[class] = pool[:n-1]
			batchBuffers.bytes -= capacity
			batchBuffers.Unlock()
			return b[:size]
		}
		batchBuffers.Unlock()
	}
	return make([]byte, size, capacity)
}

func PutBatchBuffer(b []byte) {
	if class := batchBufferClass(cap(b)); class >= 0 {
		batchBuffers.Lock()
		if batchBuffers.bytes+cap(b) <= idleBatchBufferBytes {
			batchBuffers.bytes += cap(b)
			batchBuffers.class[class] = append(batchBuffers.class[class], b[:0])
		}
		batchBuffers.Unlock()
	}
}

func batchBufferClass(capacity int) int {
	for i := range batchBuffers.class {
		if capacity == minReusableBatchBytes<<i {
			return i
		}
	}
	return -1
}
