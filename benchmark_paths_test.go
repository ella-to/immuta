package immuta_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"

	"ella.to/immuta"
)

// fillLog commits count records of size bytes, 100 per Save.
func fillLog(b *testing.B, storage *immuta.Storage, namespace string, count, size int) {
	b.Helper()
	payload := bytes.Repeat([]byte{'a'}, size)
	var err error
	for i := range count {
		if _, _, err = storage.Append(b.Context(), namespace, bytes.NewReader(payload)); err != nil {
			b.Fatalf("prefill append failed: %v", err)
		}
		if i%100 == 99 || i == count-1 {
			if storage.Save(namespace, &err); err != nil {
				b.Fatalf("prefill save failed: %v", err)
			}
		}
	}
}

// BenchmarkAppendLarge_256KB covers payloads that are streamed to the file.
func BenchmarkAppendLarge_256KB(b *testing.B) { benchmarkAppend(b, 256*1024) }

// BenchmarkAppendUnknownSizeBatch100_1KB commits 100 records without Len()
// per Save, like a batch written through a write transformer.
func BenchmarkAppendUnknownSizeBatch100_1KB(b *testing.B) {
	namespace := "bench"
	storage, cleanup := createStorage(b, "./BenchmarkAppendUnknownSizeBatch100_1KB", namespace)
	defer cleanup()

	payload := bytes.Repeat([]byte{'a'}, 1024)
	b.SetBytes(1024)
	b.ReportAllocs()
	b.ResetTimer()

	var err error
	for i := range b.N {
		if _, _, err = storage.Append(b.Context(), namespace, hideLen{bytes.NewReader(payload)}); err != nil {
			b.Fatalf("append failed: %v", err)
		}
		if i%100 == 99 || i == b.N-1 {
			if storage.Save(namespace, &err); err != nil {
				b.Fatalf("save failed: %v", err)
			}
		}
	}
}

func BenchmarkAppendUnknownSize_256KB(b *testing.B) {
	namespace := "bench"
	storage, cleanup := createStorage(b, "./BenchmarkAppendUnknownSize_256KB", namespace)
	defer cleanup()

	payload := bytes.Repeat([]byte{'a'}, 256*1024)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, _, err := storage.Append(b.Context(), namespace, hideLen{bytes.NewReader(payload)})
		if storage.Save(namespace, &err); err != nil {
			b.Fatalf("append failed: %v", err)
		}
	}
}

// benchmarkLap reads a fixed log over and over, so the log size does not
// depend on b.N.
func benchmarkLap(b *testing.B, count, size int, read func(immuta.Stream) error) {
	namespace := "bench"
	storage, cleanup := createStorage(b, "./"+b.Name(), namespace)
	defer cleanup()
	fillLog(b, storage, namespace, count, size)

	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()

	var stream immuta.Stream
	for i := range b.N {
		if i%count == 0 {
			if stream != nil {
				stream.Done()
			}
			stream = storage.Stream(b.Context(), namespace, 0)
		}
		if err := read(stream); err != nil {
			b.Fatalf("read failed: %v", err)
		}
	}
	stream.Done()
}

func nextBytes(s immuta.Stream) error {
	_, _, err := s.NextBytes(context.Background())
	return err
}

func BenchmarkNextBytes_1KB(b *testing.B)   { benchmarkLap(b, 20_000, 1024, nextBytes) }
func BenchmarkNextBytes_256KB(b *testing.B) { benchmarkLap(b, 200, 256*1024, nextBytes) }

// sink is a writer without ReadFrom, like most network and hash writers.
type sink struct{ n int64 }

func (s *sink) Write(p []byte) (int, error) {
	s.n += int64(len(p))
	return len(p), nil
}

func copyNext(dst io.Writer) func(immuta.Stream) error {
	return func(s immuta.Stream) error {
		r, _, err := s.Next(context.Background())
		if err != nil {
			return err
		}
		defer r.Done()
		_, err = io.Copy(dst, r)
		return err
	}
}

func BenchmarkCopy_1KB(b *testing.B)   { benchmarkLap(b, 20_000, 1024, copyNext(&sink{})) }
func BenchmarkCopy_256KB(b *testing.B) { benchmarkLap(b, 200, 256*1024, copyNext(&sink{})) }

// BenchmarkTail measures one commit being delivered to every waiting stream.
func BenchmarkTail(b *testing.B) {
	for _, readers := range []int{1, 64} {
		b.Run(fmt.Sprintf("streams=%d", readers), func(b *testing.B) {
			namespace := "bench"
			storage, cleanup := createStorage(b, fmt.Sprintf("./BenchmarkTail_%d", readers), namespace)
			defer cleanup()

			payload := bytes.Repeat([]byte{'a'}, 256)
			got := make(chan error, readers)
			for range readers {
				stream := storage.Stream(b.Context(), namespace, -1)
				defer stream.Done()
				go func() {
					for range b.N {
						got <- nextBytes(stream)
					}
				}()
			}

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, _, err := storage.Append(b.Context(), namespace, bytes.NewReader(payload))
				if storage.Save(namespace, &err); err != nil {
					b.Fatalf("append failed: %v", err)
				}
				for range readers {
					if err := <-got; err != nil {
						b.Fatalf("read failed: %v", err)
					}
				}
			}
		})
	}
}

// BenchmarkStreamSeekShallow positions a new stream just past the start.
func BenchmarkStreamSeekShallow(b *testing.B) {
	namespace := "bench"
	storage, cleanup := createStorage(b, "./BenchmarkStreamSeekShallow", namespace)
	defer cleanup()
	fillLog(b, storage, namespace, 20_000, 100)

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stream := storage.Stream(b.Context(), namespace, 10)
		if err := nextBytes(stream); err != nil {
			b.Fatalf("read failed: %v", err)
		}
		stream.Done()
	}
}

// BenchmarkVerify walks every record header of a log.
func BenchmarkVerify(b *testing.B) {
	for _, bc := range []struct {
		name        string
		count, size int
	}{
		{"100Bx100K", 100_000, 100},
		{"8KBx4K", 4_000, 8 * 1024},
		{"256KBx200", 200, 256 * 1024},
	} {
		b.Run(bc.name, func(b *testing.B) {
			namespace := "bench"
			storage, cleanup := createStorage(b, "./BenchmarkVerify_"+bc.name, namespace)
			defer cleanup()
			fillLog(b, storage, namespace, bc.count, bc.size)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := storage.Verify(b.Context(), namespace); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
