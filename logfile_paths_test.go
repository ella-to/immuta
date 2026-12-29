package immuta_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"ella.to/immuta"
)

// pattern returns n bytes that differ per seed and position, so misplaced
// chunks are detected.
func pattern(seed, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(seed*31 + i + i>>8)
	}
	return b
}

// Records without Len() mix with known-size ones in a batch, on both sides of
// the size up to which they are buffered, and a failing one leaves no trace.
func TestUnknownSizeBatchAcrossThreshold(t *testing.T) {
	t.Parallel()

	namespace := "unknown"
	path := "./TestUnknownSizeBatchAcrossThreshold"
	storage, cleanup := createStorage(t, path, namespace)
	defer cleanup()

	const threshold = 64 * 1024
	sizes := []int{0, 1, 511, 1000, threshold - 1, threshold, threshold + 1, 5, 300 * 1024, 0, 2}
	boom := errors.New("boom")
	var want []string
	var err error
	for i, n := range sizes {
		for j, wrap := range []func([]byte) io.Reader{
			func(p []byte) io.Reader { return hideLen{bytes.NewReader(p)} },
			func(p []byte) io.Reader { return bytes.NewReader(p) },
		} {
			rec := pattern(2*i+j, n)
			var size int64
			if _, size, err = storage.Append(t.Context(), namespace, wrap(rec)); err != nil {
				t.Fatal(err)
			}
			if size != int64(n) {
				t.Fatalf("expected size %d, got %d", n, size)
			}
			want = append(want, string(rec))
		}
		// fails after n bytes: both while buffering and while streaming
		failing := io.MultiReader(bytes.NewReader(pattern(99, n)), errReader{boom})
		if _, _, ferr := storage.Append(t.Context(), namespace, hideLen{failing}); !errors.Is(ferr, boom) {
			t.Fatalf("expected boom, got %v", ferr)
		}
	}
	storage.Save(namespace, &err)
	if err != nil {
		t.Fatal(err)
	}

	// a rolled back transaction with buffered and streamed records
	for _, n := range []int{10, 100 * 1024, 20} {
		if _, _, err = storage.Append(t.Context(), namespace, hideLen{bytes.NewReader(pattern(7, n))}); err != nil {
			t.Fatal(err)
		}
	}
	rollback := boom
	storage.Save(namespace, &rollback)

	appendAndSave(t, storage, namespace, []byte("last"))
	want = append(want, "last")
	expectRecords(t, storage, namespace, want...)

	storage.Close()
	expectRecords(t, reopen(t, path, namespace), namespace, want...)
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) / 2, nil }

// io.Copy goes through Reader.WriteTo; it must agree with Read for records
// inside and outside the read-ahead window, also after a partial Read.
func TestReaderWriteTo(t *testing.T) {
	t.Parallel()

	xor := func(r io.Reader) (io.Reader, error) {
		p, err := io.ReadAll(r)
		for i := range p {
			p[i] ^= 0x5a
		}
		return bytes.NewReader(p), err
	}
	for name, opts := range map[string][]immuta.OptionFunc{
		"plain":     nil,
		"transform": {immuta.WithWriteTransform(xor), immuta.WithReadTransform(xor)},
	} {
		t.Run(name, func(t *testing.T) {
			namespace := "writeto"
			storage, cleanup := createStorageOpts(t, "./TestReaderWriteTo_"+name, opts, namespace)
			defer cleanup()

			sizes := []int{0, 1, 1000, 64 * 1024, 200 * 1024, 3}
			for i, n := range sizes {
				appendAndSave(t, storage, namespace, pattern(i, n))
			}

			for _, skip := range []int{0, 1, 700} {
				stream := storage.Stream(t.Context(), namespace, 0)
				defer stream.Done()
				for i, n := range sizes {
					r, _, err := stream.Next(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					head := make([]byte, min(skip, n))
					if _, err := io.ReadFull(r, head); err != nil {
						t.Fatal(err)
					}
					var out bytes.Buffer
					m, err := io.Copy(&out, r)
					if err != nil || m != int64(n-len(head)) {
						t.Fatalf("record %d: copied %d bytes, err %v", i, m, err)
					}
					if got := append(head, out.Bytes()...); !bytes.Equal(got, pattern(i, n)) {
						t.Fatalf("record %d mismatch after skipping %d", i, skip)
					}
					if m, err := r.WriteTo(&out); m != 0 || err != nil {
						t.Fatalf("record %d: drained reader wrote %d, err %v", i, m, err)
					}
					r.Done()
				}
			}
		})
	}
}

func TestReaderWriteToShortWrite(t *testing.T) {
	t.Parallel()

	namespace := "short"
	storage, cleanup := createStorage(t, "./TestReaderWriteToShortWrite", namespace)
	defer cleanup()
	appendBatch(t, storage, namespace, string(pattern(1, 100)), string(pattern(2, 100*1024)))

	stream := storage.Stream(t.Context(), namespace, 0)
	defer stream.Done()
	for range 2 {
		r, _, err := stream.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.WriteTo(shortWriter{}); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("expected io.ErrShortWrite, got %v", err)
		}
		r.Done()
	}
}

// Streams starting anywhere find the right record, whether or not earlier
// streams left remembered offsets behind, and while the log grows.
func TestStreamSeekRemembersOffsets(t *testing.T) {
	t.Parallel()

	namespace := "seek"
	storage, cleanup := createStorage(t, "./TestStreamSeekRemembersOffsets", namespace)
	defer cleanup()

	const total = 6000
	add := func(from, to int) {
		var batch []string
		for i := from; i < to; i++ {
			batch = append(batch, fmt.Sprintf("%d-%s", i, pattern(i, i%50)))
		}
		appendBatch(t, storage, namespace, batch...)
	}
	check := func(pos int) {
		stream := storage.Stream(context.Background(), namespace, int64(pos))
		defer stream.Done()
		data, _, err := stream.NextBytes(context.Background())
		if want := fmt.Sprintf("%d-%s", pos, pattern(pos, pos%50)); err != nil || string(data) != want {
			t.Errorf("start %d: got %q, err %v", pos, data, err)
		}
	}
	add(0, total)

	positions := []int{1, 1023, 1024, 1025, 3000, 2048, 5120, 5999, 4096, 10}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range positions {
				check(positions[(i+g)%len(positions)])
			}
		}()
	}
	add(total, 2*total)
	wg.Wait()
	for _, pos := range append(positions, total, 7168, 2*total-1) {
		check(pos)
	}
	if err := storage.Verify(t.Context(), namespace); err != nil {
		t.Fatal(err)
	}
}

// Cancelled waits must neither lose nor duplicate later wake-ups.
func TestStreamCancelledWaitThenDelivery(t *testing.T) {
	t.Parallel()

	namespace := "cancel"
	storage, cleanup := createStorage(t, "./TestStreamCancelledWaitThenDelivery", namespace)
	defer cleanup()

	const streams, records = 16, 300
	var wg sync.WaitGroup
	for g := range streams {
		stream := storage.Stream(context.Background(), namespace, 0)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer stream.Done()
			deadline := time.Now().Add(20 * time.Second)
			for i := 0; i < records; {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(20+g*10)*time.Microsecond)
				data, _, err := stream.NextBytes(ctx)
				cancel()
				switch {
				case err == nil:
					if want := fmt.Sprint(i); string(data) != want {
						t.Errorf("expected %q, got %q", want, data)
						return
					}
					i++
				case !errors.Is(err, context.DeadlineExceeded) || time.Now().After(deadline):
					t.Errorf("record %d: %v", i, err)
					return
				}
			}
		}()
	}
	for i := range records {
		appendAndSave(t, storage, namespace, fmt.Append(nil, i))
		time.Sleep(50 * time.Microsecond)
	}
	wg.Wait()
}
