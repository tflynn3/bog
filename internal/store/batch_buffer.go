package store

const (
	minReusableBatchBytes = 64 << 10
	reusableBatchBytes    = 256 << 10
)

// Keep at most 4 MiB of idle buffers across ingest and queries. Live buffers
// belong to their request and count against its normal admission budget.
var batchBuffers = make(chan []byte, 16)

// BatchBufferCapacity returns the backing bytes to reserve before borrowing
// a request buffer of size bytes.
func BatchBufferCapacity(size int) int {
	if size >= minReusableBatchBytes && size <= reusableBatchBytes {
		return reusableBatchBytes
	}
	return size
}

// TakeBatchBuffer returns exclusive storage for a complete overwrite.
// Call PutBatchBuffer once when all readers are finished.
func TakeBatchBuffer(size int) []byte {
	capacity := BatchBufferCapacity(size)
	if capacity == reusableBatchBytes {
		select {
		case b := <-batchBuffers:
			return b[:size]
		default:
		}
	}
	return make([]byte, size, capacity)
}

func PutBatchBuffer(b []byte) {
	if cap(b) == reusableBatchBytes {
		select {
		case batchBuffers <- b[:0]:
		default:
		}
	}
}
