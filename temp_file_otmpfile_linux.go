//go:build linux

package s3batchstore

import (
	"os"

	"golang.org/x/sys/unix"
)

// tryOpenTmpfile creates an unnamed inode in dir (no directory entry).
// Returns an error when the filesystem/kernel does not support O_TMPFILE
// (common on overlayfs before Linux ~6.10 — errno EOPNOTSUPP).
func tryOpenTmpfile(dir string) (*os.File, error) {
	fd, err := unix.Open(dir, unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), dir+"/#s3batchstore-otmpfile"), nil
}
