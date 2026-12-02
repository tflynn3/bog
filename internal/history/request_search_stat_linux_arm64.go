package history

import "syscall"

func requestFstatat(dir int, name string, stat *syscall.Stat_t) error {
	return syscall.Fstatat(dir, name, stat, requestStatNoFollow)
}
