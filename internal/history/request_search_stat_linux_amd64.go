package history

import (
	"syscall"
	"unsafe"
)

// The standard library's syscall package keeps Fstatat private on amd64.
func requestFstatat(dir int, name string, stat *syscall.Stat_t) error {
	path, err := syscall.BytePtrFromString(name)
	if err != nil {
		return err
	}
	_, _, errno := syscall.Syscall6(syscall.SYS_NEWFSTATAT, uintptr(dir),
		uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(stat)), requestStatNoFollow, 0, 0)
	if errno != 0 {
		return errno
	}
	return nil
}
