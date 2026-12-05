package history

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"slices"
	"testing"

	"bog/internal/store"
)

type rangeTestStore struct {
	data    []byte
	calls   []int64
	corrupt int64
}

func (*rangeTestStore) Identity() [sha256.Size]byte { return [sha256.Size]byte{} }

func (*rangeTestStore) Put(context.Context, [sha256.Size]byte, []byte) error {
	return errors.New("unexpected archive write")
}

func (a *rangeTestStore) ReadRange(ctx context.Context, _ [sha256.Size]byte, size, at int64, dst []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if size != int64(len(a.data)) || at%ArchiveRangeSize != 0 || len(dst) != int(min(ArchiveRangeSize, size-at)) {
		return io.ErrUnexpectedEOF
	}
	a.calls = append(a.calls, at)
	copy(dst, a.data[at:])
	if at == a.corrupt {
		dst[0] ^= 1
	}
	return nil
}

func TestArchiveRangeReaderSpansVerifiedChunks(t *testing.T) {
	data := make([]byte, 2*ArchiveRangeSize+7)
	for i := range data {
		data[i] = byte(i % 253)
	}
	remote := &rangeTestStore{data: data, corrupt: ArchiveRangeSize}
	run := &archiveRun{store: remote, size: int64(len(data)), digest: sha256.Sum256(data)}
	for chunk := range slices.Chunk(data, ArchiveRangeSize) {
		run.ranges = append(run.ranges, sha256.Sum256(chunk))
	}
	src := archiveReaderAt{run, &archiveReadCache{ctx: t.Context()}}
	buf := make([]byte, 6)
	if n, err := src.ReadAt(buf, ArchiveRangeSize-3); n != 3 || !errors.Is(err, store.ErrArchiveUnavailable) {
		t.Fatalf("corrupt range = %d, %v", n, err)
	}
	remote.corrupt = -1
	for _, off := range []int64{ArchiveRangeSize, ArchiveRangeSize + 3, 2*ArchiveRangeSize + 1} {
		if n, err := src.ReadAt(buf, off); n != len(buf) || err != nil || !bytes.Equal(buf, data[off:off+int64(len(buf))]) {
			t.Fatalf("verified read at %d = %d, %v, %x", off, n, err, buf)
		}
	}
	if want := []int64{0, ArchiveRangeSize, ArchiveRangeSize, 2 * ArchiveRangeSize}; !slices.Equal(remote.calls, want) {
		t.Fatalf("range offsets %v, want %v", remote.calls, want)
	}
	if _, err := src.ReadAt(buf, int64(len(data))-3); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read outside the object = %v", err)
	}
}
