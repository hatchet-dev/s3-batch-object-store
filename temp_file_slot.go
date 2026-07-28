package s3batchstore

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

const tempFilePrefix = "s3batchstore-"

var (
	slotMu    sync.Mutex
	freeSlots []int
	nextSlot  int

	// openTempFileBacking is the factory used by NewTempFile (overridable in tests).
	openTempFileBacking = openTempFileBackingDefault
)

func acquireSlot() int {
	slotMu.Lock()
	defer slotMu.Unlock()
	if n := len(freeSlots); n > 0 {
		slot := freeSlots[n-1]
		freeSlots = freeSlots[:n-1]
		return slot
	}
	slot := nextSlot
	nextSlot++
	return slot
}

func releaseSlot(slot int) {
	slotMu.Lock()
	defer slotMu.Unlock()
	freeSlots = append(freeSlots, slot)
}

func slotPath(slot int) string {
	return filepath.Join(os.TempDir(), fmt.Sprintf("%s%d", tempFilePrefix, slot))
}

// openReusableTempFile claims a slot and opens/truncates the fixed path for that slot.
// On open failure the slot is released.
func openReusableTempFile() (file *os.File, slot int, err error) {
	slot = acquireSlot()
	file, err = os.OpenFile(slotPath(slot), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		releaseSlot(slot)
		return nil, -1, err
	}
	return file, slot, nil
}

// openTempFileBackingDefault prefers an anonymous O_TMPFILE when supported,
// otherwise falls back to a reusable fixed-name slot (avoids unique CreateTemp dentry churn).
func openTempFileBackingDefault() (file *os.File, slot int, err error) {
	if f, err := tryOpenTmpfile(os.TempDir()); err == nil {
		return f, -1, nil
	}
	return openReusableTempFile()
}
