//go:build linux && (amd64 || arm64)

package history

import (
	"os"
	"syscall"
)

// A warm page already owns the verified bytes. Validate its sidecar relative
// to the pinned directory without opening a descriptor for those bytes.
func (p *projectedIndex) checkCachedIdentity() error {
	var current syscall.Stat_t
	if err := requestFstatat(int(p.dir.Fd()), p.name, &current); err != nil {
		return &os.PathError{Op: "fstatat", Path: p.name, Err: err}
	}
	verified := p.stat.Sys().(*syscall.Stat_t)
	if current.Mode&syscall.S_IFMT != syscall.S_IFREG || current.Nlink != 1 ||
		current.Uid != verified.Uid || current.Mode&0022 != 0 ||
		current.Dev != verified.Dev || current.Ino != verified.Ino ||
		current.Size != verified.Size || current.Mtim != verified.Mtim ||
		changeTime(&current) != changeTime(verified) {
		return corrupt(p.name, "projection changed after acquisition")
	}
	return nil
}
