//go:build linux && (amd64 || arm64)

package history

import (
	"os"
	"syscall"
)

const requestStatNoFollow = 0x100 // AT_SYMLINK_NOFOLLOW

// Cached rows only need to check that the verified immutable source still
// names the same file. Read metadata relative to the pinned directory in
// one syscall, without creating a descriptor that the scan cannot use.
func (s *segment) checkCachedRequestSource(dir *os.File) error {
	var current syscall.Stat_t
	if err := requestFstatat(int(dir.Fd()), s.name, &current); err != nil {
		return segmentError(s.name, err)
	}
	verified := s.stat.Sys().(*syscall.Stat_t)
	if current.Mode&syscall.S_IFMT != syscall.S_IFREG || current.Nlink != 1 ||
		current.Uid != verified.Uid || current.Mode&0022 != 0 ||
		current.Dev != verified.Dev || current.Ino != verified.Ino ||
		current.Size != verified.Size || current.Mtim != verified.Mtim ||
		changeTime(&current) != changeTime(verified) {
		return corrupt(s.name, "segment file changed")
	}
	return nil
}
