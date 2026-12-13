package config

import (
	"errors"
	"os"
	"syscall"
)

// reserveFileSpace allocates the first size bytes of f, so writing them
// later cannot fail for want of space. A file system without fallocate
// reserves nothing, as on other systems.
func reserveFileSpace(f *os.File, size int64) error {
	if size == 0 {
		return nil
	}
	err := syscall.Fallocate(int(f.Fd()), 0, 0, size)
	if errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS) {
		return nil
	}
	return err
}
