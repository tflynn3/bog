package wal

import (
	"bytes"
	"os"
	"slices"
	"testing"

	"bog/internal/store"
)

func TestBulkExtentPreservesPhysicalWALBoundary(t *testing.T) {
	dir := t.TempDir()
	l := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	payload, _ := testBatch(t, "original bulk row")
	// Exercise the disk optimization with a mixture of records and legal
	// blank input. Give each request a full, separately durable WAL frame.
	payload = append(payload, bytes.Repeat([]byte{'\n'}, 320<<10)...)
	batch, err := store.DecodeValidatedBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	var group []*appendRequest
	var want []store.Row
	// The first two ready frames can reserve space during refill, before
	// the rest of the group is available.
	for range 2 {
		prepared, err := l.prepareValidatedBatch(batch, l.prepareOptions())
		if err != nil {
			t.Fatal(err)
		}
		group = append(group, &appendRequest{preparedBatch: prepared, done: make(chan error, 1)})
		want = append(want, batch.Rows()...)
	}
	f := l.f.(*os.File)
	before, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	l.ioMu.Lock()
	l.frames = make([]Frame, MaxLiveFrames)
	l.reserveAppendExtent(group)
	refused := l.extent.file == nil
	l.frames = nil
	l.reserveAppendExtent(group)
	attempted := l.extent.file == f
	reserved := l.extent.end
	l.ioMu.Unlock()
	if !refused {
		t.Fatal("reserved blocks for a group beyond the frame limit")
	}
	if !attempted {
		t.Fatal("did not try to reserve space for the refill prefix")
	}
	after, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() || reserved > MaxTailBytes {
		t.Fatalf("reservation changed physical EOF: before=%d after=%d reserved=%d",
			before.Size(), after.Size(), reserved)
	}
	l.mu.Lock()
	l.initCond()
	l.queue, l.running = group, true
	l.mu.Unlock()
	l.run()
	for _, req := range group {
		if err := <-req.done; err != nil {
			t.Fatal(err)
		}
	}
	committed := mustCapture(t, l)
	after, err = f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != committed.CommittedEnd() {
		t.Fatalf("physical EOF %d differs from committed offset %d", after.Size(), committed.CommittedEnd())
	}
	closeLog(t, l)
	reopened := openFrameSearchTestLog(t, dir, recoverOrdinarySearchTest)
	got, err := scanSearchTest(mustCapture(t, reopened), "original bulk row")
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("recovered %v, err=%v, want %v", got, err, want)
	}
}
