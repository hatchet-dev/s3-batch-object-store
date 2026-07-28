//go:build !linux

package s3batchstore

import (
	"errors"
	"os"
)

var errOTmpfileUnsupported = errors.New("O_TMPFILE not supported on this platform")

func tryOpenTmpfile(dir string) (*os.File, error) {
	return nil, errOTmpfileUnsupported
}
