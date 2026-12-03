//go:build linux && (amd64 || arm64)

package history

import (
	"os"
	"syscall"
)

const requestStatNoFollow = 0x100 // AT_SYMLINK_NOFOLLOW

// Compare the current name with a previously verified file in one syscall.
// Content readers still open the file and verify that descriptor's identity.
func sameNamedFile(dir *os.File, name string, verified os.FileInfo) (bool, error) {
	var current syscall.Stat_t
	if err := requestFstatat(int(dir.Fd()), name, &current); err != nil {
		return false, err
	}
	previous := verified.Sys().(*syscall.Stat_t)
	if current.Mode&syscall.S_IFMT != syscall.S_IFREG || current.Nlink != 1 ||
		current.Uid != previous.Uid || current.Mode&0022 != 0 {
		return false, corrupt(name, "unsafe file")
	}
	return current.Dev == previous.Dev && current.Ino == previous.Ino &&
		current.Size == previous.Size && current.Mtim == previous.Mtim &&
		changeTime(&current) == changeTime(previous), nil
}
