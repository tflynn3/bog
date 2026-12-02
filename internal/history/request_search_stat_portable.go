//go:build !linux || (!amd64 && !arm64)

package history

import "os"

func (s *segment) checkCachedRequestSource(dir *os.File) error {
	return s.checkIdentity(dir)
}
