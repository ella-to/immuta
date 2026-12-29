package immuta

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// When the write that starts a streamed record fails, only that record is lost
// if nothing else was buffered; otherwise the whole transaction is discarded.
// Either way the storage stays usable.
func TestStreamedAppendWriteFailure(t *testing.T) {
	t.Parallel()

	large := bytes.Repeat([]byte("x"), smallRecordThreshold+1)
	for name, source := range map[string]func() io.Reader{
		"known size":   func() io.Reader { return bytes.NewReader(large) },
		"unknown size": func() io.Reader { return io.MultiReader(bytes.NewReader(large)) },
	} {
		for _, buffered := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				s, err := New(WithLogsDirPath(dir), WithNamespaces("ns"))
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				st := s.mapper["ns"]

				appendOne := func(r io.Reader) error {
					_, _, err := st.Append(t.Context(), r)
					return err
				}
				// a streamed record, so it is on disk and not buffered
				if err := appendOne(source()); err != nil {
					t.Fatal(err)
				}
				want := int64(1)
				if buffered {
					if err := appendOne(bytes.NewReader([]byte("small"))); err != nil {
						t.Fatal(err)
					}
					want = 0
				}

				// writes to a read-only descriptor fail
				w := st.w
				ro, err := os.Open(filepath.Join(dir, "ns.log"))
				if err != nil {
					t.Fatal(err)
				}
				st.w = ro
				err = appendOne(source())
				st.w = w
				ro.Close()
				if err == nil {
					t.Fatal("expected the append to fail")
				}
				if buffered {
					// the rollback could not reach the file either; redo it
					st.discardPartialWrite(st.diskSize)
				}

				var saveErr error
				st.Save(&saveErr)
				if saveErr != nil {
					t.Fatal(saveErr)
				}
				if err := appendOne(bytes.NewReader([]byte("after"))); err != nil {
					t.Fatal(err)
				}
				if st.Save(&saveErr); saveErr != nil {
					t.Fatal(saveErr)
				}
				if got := st.committedCnt.Load(); got != want+1 {
					t.Fatalf("expected %d records, got %d", want+1, got)
				}
				if err := st.Verify(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}
