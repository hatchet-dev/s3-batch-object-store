package s3batchstore

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/oklog/ulid/v2"
	. "github.com/onsi/gomega"
)

func TestTempFile_SlotReuse(t *testing.T) {
	g := NewGomegaWithT(t)

	// Force the reusable-slot path even on Linux where O_TMPFILE may succeed.
	orig := openTempFileBacking
	t.Cleanup(func() { openTempFileBacking = orig })
	openTempFileBacking = func() (*os.File, int, error) {
		return openReusableTempFile()
	}

	f1, err := NewTempFile[string]("logical-key-a", testTags)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(f1.slot).To(BeNumerically(">=", 0))
	path1 := f1.file.Name()
	g.Expect(filepath.Base(path1)).To(HavePrefix(tempFilePrefix))

	_, err = f1.AppendAndReturnIndex("1", []byte("hello"))
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(f1.Close()).ToNot(HaveOccurred())

	// FD must be closed.
	_, err = f1.file.Write([]byte("x"))
	g.Expect(err).To(HaveOccurred())

	f2, err := NewTempFile[string]("logical-key-b", testTags)
	g.Expect(err).ToNot(HaveOccurred())
	defer func() { _ = f2.Close() }()

	g.Expect(f2.file.Name()).To(Equal(path1), "expected the same OS path to be reused after Close")
	g.Expect(f2.Name()).To(Equal("logical-key-b"), "logical S3 key stays unique per batch")

	_, err = f2.AppendAndReturnIndex("2", []byte("world"))
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(f2.Size()).To(Equal(uint64(5)), "O_TRUNC should clear previous contents")
}

func TestTempFile_ConcurrentSlots(t *testing.T) {
	g := NewGomegaWithT(t)

	orig := openTempFileBacking
	t.Cleanup(func() { openTempFileBacking = orig })
	openTempFileBacking = func() (*os.File, int, error) {
		return openReusableTempFile()
	}

	const n = 8
	files := make([]*TempFile[string], n)
	var wg sync.WaitGroup
	errs := make(chan error, n)

	// Hold all files open until every goroutine has acquired a slot, otherwise
	// early Close can return a path to the free list and shrink the unique set.
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			f, err := NewTempFile[string](fmt.Sprintf("key-%d-%s", i, ulid.Make()), nil)
			if err != nil {
				errs <- err
				return
			}
			files[i] = f
			_, err = f.AppendAndReturnIndex("x", []byte("data"))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		g.Expect(err).ToNot(HaveOccurred())
	}

	paths := map[string]struct{}{}
	for _, f := range files {
		g.Expect(f).ToNot(BeNil())
		paths[f.file.Name()] = struct{}{}
		g.Expect(f.Close()).ToNot(HaveOccurred())
	}
	g.Expect(paths).To(HaveLen(n), "concurrent TempFiles must use distinct OS paths")
}

func TestTempFile_CloseIdempotent(t *testing.T) {
	g := NewGomegaWithT(t)

	f, err := NewTempFile[string]("key", testTags)
	g.Expect(err).ToNot(HaveOccurred())
	g.Expect(f.Close()).ToNot(HaveOccurred())
	g.Expect(f.Close()).ToNot(HaveOccurred())
}
