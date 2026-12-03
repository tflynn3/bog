//go:build !linux || (!amd64 && !arm64)

package history

import "os"

func sameNamedFile(dir *os.File, name string, verified os.FileInfo) (bool, error) {
	f, info, err := openRegular(dir, name)
	if err != nil {
		return false, err
	}
	return sameSegment(verified, info), f.Close()
}
