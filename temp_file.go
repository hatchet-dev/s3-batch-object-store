package s3batchstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

// TempFile creates a temp file in the filesystem, and is used to store the contents that will be uploaded to s3.
// This way we avoid having all the bytes in memory.
// This will also keep track of the indexes for each slice of bytes, in order to know where each of them are located
// TempFile is not thread safe, if you expect to make concurrent calls to Append, you should protect it.
// K represents the type of IDs for the objects that will be uploaded
type TempFile[K comparable] struct {
	fileName  string
	file      *os.File
	createdOn time.Time
	tags      map[string]string

	// slot is the reusable OS path index (>=0), or -1 when backed by an anonymous O_TMPFILE.
	slot   int
	closed bool

	readonly bool
	count    uint   // How many items are currently saved in the file
	offset   uint64 // The current offset in the file
	indexes  map[K]ObjectIndex
}

type ObjectIndex struct {
	File   string `json:"file"`
	Offset uint64 `json:"offset"`
	Length uint64 `json:"length"`
}

func (c *client[K]) NewTempFile(key string, tags map[string]string) (*TempFile[K], error) {
	return NewTempFile[K](key, tags)
}

func NewTempFile[K comparable](key string, tags map[string]string) (*TempFile[K], error) {
	file, slot, err := openTempFileBacking()
	if err != nil {
		return nil, err
	}

	return &TempFile[K]{
		fileName:  key,
		file:      file,
		createdOn: time.Now(),
		tags:      tags,
		slot:      slot,
		indexes:   map[K]ObjectIndex{},
	}, nil
}

// Append is the same as AppendAndReturnIndex but doesn't return an index. This method could be deleted, but
// it is kept for backwards compatibility.
func (f *TempFile[K]) Append(id K, bytes []byte) error {
	_, err := f.AppendAndReturnIndex(id, bytes)
	return err
}

// AppendAndReturnIndex will take an id, and the slice of bytes of the Object, and append it to the temp file.
// This will also return the associated ObjectIndex information for this slice of bytes, which tells
// where the object is located in this file (file, offset, length)
// This method is not thread safe, if you expect to make concurrent calls to Append, you should protect it.
// If you provide the same id twice, the second call will overwrite the first one, but the file will still grow in size.
func (f *TempFile[K]) AppendAndReturnIndex(id K, bytes []byte) (ObjectIndex, error) {
	if f.readonly {
		return ObjectIndex{}, fmt.Errorf("file %s is readonly", f.fileName)
	}

	length := uint64(len(bytes))

	// Append to file
	bytesWritten, err := f.file.Write(bytes)
	if err != nil {
		return ObjectIndex{}, fmt.Errorf("failed to write %d bytes (%d written) to file %s: %w", length, bytesWritten, f.file.Name(), err)
	}

	// Add index
	index := ObjectIndex{
		File:   f.fileName,
		Offset: f.offset,
		Length: length,
	}
	f.indexes[id] = index

	// Increment counters/metrics
	f.count++
	f.offset += length

	return index, nil
}

// Name returns the fileName
func (f *TempFile[K]) Name() string {
	return f.fileName
}

// Tags returns the tags associated with this file
func (f *TempFile[K]) Tags() map[string]string {
	return f.tags
}

// Age returns the duration since this file was created
func (f *TempFile[K]) Age() time.Duration {
	return time.Since(f.createdOn)
}

// Count returns the number of items stored in this file
func (f *TempFile[K]) Count() uint {
	return f.count
}

// Size returns the size of the file contents in bytes
func (f *TempFile[K]) Size() uint64 {
	return f.offset
}

// Indexes returns the indexes that the file is holding
func (f *TempFile[K]) Indexes() map[K]ObjectIndex {
	return f.indexes
}

// Close closes the underlying file descriptor and returns any reusable path slot to the pool.
// Fixed-name slot files are kept on disk (truncated on next acquire) to avoid unique-name
// dentry/inode slab growth. Anonymous O_TMPFILE inodes are destroyed when the FD closes.
func (f *TempFile[K]) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true

	var closeErr error
	if f.file != nil {
		closeErr = f.file.Close()
		if errors.Is(closeErr, os.ErrClosed) {
			closeErr = nil
		}
	}

	if f.slot >= 0 {
		releaseSlot(f.slot)
		f.slot = -1
	}

	return closeErr
}

// MetaFileKey  returns the key to be used for the json meta file
func (f *TempFile[K]) MetaFileKey() string {
	return f.fileName + ".meta.json"
}

// readOnly logically closes the file by not accepting more appends, and returns the os.File used to upload the file to s3
func (f *TempFile[K]) readOnly() (*os.File, error) {
	// Set file pointer to beginning
	if _, err := f.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	f.readonly = true
	return f.file, nil
}
