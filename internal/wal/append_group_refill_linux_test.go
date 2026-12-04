package wal

import (
	"io"
	"testing"
)

func TestSingleBulkRefillDuringRawReads(t *testing.T) {
	l := openFrameSearchTestLog(t, t.TempDir(), recoverOrdinarySearchTest)
	l.PreferSerialCommitsDuringRawReads()
	l.ObserveRawQuery()
	group := makeBulkGroup(t, l, 1)
	defer group[0].release()
	before := mustCapture(t, l)

	// Other handlers can still be preparing when the refill deadline
	// dispatches this one ready frame for commit.
	l.mu.Lock()
	var write groupWrite
	prefix := l.prepareRefillWrite(&write, group)
	l.mu.Unlock()
	if !write.fenced {
		t.Fatal("single bulk frame did not start refill write")
	}
	defer l.ioMu.Unlock()
	write.start(l, prefix)
	stage, err := l.appendGroup(group, groupDigest{}, write)
	if err != nil || stage != "commit" {
		t.Fatalf("append = %s, %v", stage, err)
	}
	if got, err := l.f.Seek(0, io.SeekCurrent); err != nil || got != before.CommittedEnd()+group[0].frame.End {
		t.Fatalf("physical write position after one frame = %d, %v", got, err)
	}
	after := mustCapture(t, l)
	if after.NextOrdinal() != 1000 || after.FrameCount() != 1 {
		t.Fatalf("published %d rows in %d frames", after.NextOrdinal(), after.FrameCount())
	}
}
