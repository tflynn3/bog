package history

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
)

func TestResidentArchivePostingLocator(t *testing.T) {
	open := func(name string) *os.File {
		f, err := os.Create(filepath.Join(t.TempDir(), name))
		requireOK(t, err)
		t.Cleanup(func() { requireOK(t, f.Close()) })
		return f
	}
	source, other := open("index"), open("other")
	stat, err := source.Stat()
	requireOK(t, err)
	data, err := syscall.Mmap(-1, 0, len("headpostings"), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	requireOK(t, err)
	copy(data, "headpostings")
	pages := []projectedPage{{offset: 4}}
	size := int64(os.Getpagesize() + 96)
	if !reserveArchivePostings(size) {
		t.Fatal("could not reserve one posting page")
	}
	if reserveArchivePostings(archivePostingLimit + 1) {
		t.Fatal("admitted postings beyond the resident budget")
	}
	id := archivePostingIDs.Add(1)
	owner := retainArchivePostings(id, data, stat, size, pages)
	// The generation retains the source while its pinned readers use it.
	defer runtime.KeepAlive(owner)
	runtime.GC()
	var readers sync.WaitGroup
	for range 8 {
		readers.Go(func() {
			var got [8]byte
			if err := readExactAt(source, got[:], pages[0].offset); err != nil || string(got[:]) != "postings" {
				t.Errorf("posting page = %q, %v", got, err)
			}
		})
	}
	readers.Wait()
	for _, tc := range []struct {
		f    *os.File
		size int
		loc  int64
	}{
		{other, 8, pages[0].offset},
		{source, 9, pages[0].offset},
		{source, 1, ^int64(id<<archivePostingShift | 1234)},
	} {
		if err := readExactAt(tc.f, make([]byte, tc.size), tc.loc); !errors.Is(err, ErrIntegrity) {
			t.Errorf("invalid locator returned %v", err)
		}
	}
}
