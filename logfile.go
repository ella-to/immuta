package immuta

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
)

const (
	FileHeaderSize   = 8 + 8 // total number of messages + index of the last message
	RecordHeaderSize = 8     // size of the content of the message

	// smallRecordThreshold is the largest payload that is staged in memory and
	// written together with its record header in a single write syscall.
	smallRecordThreshold = 64 * 1024

	// readAheadSize is the window a stream reads ahead of its position, so
	// consecutive small records cost one pread per window instead of two
	// per record.
	readAheadSize = 64 * 1024

	// smallWindowSize is the window a stream keeps for itself; it serves
	// reads at the tail, where little data is available per wake-up.
	smallWindowSize = 4 * 1024

	// maxRetainedScratch caps the per-stream buffer NextBytes keeps for
	// records that do not fit the read-ahead window.
	maxRetainedScratch = 1 << 20

	// pendingFlushSize is the amount of buffered small records that triggers
	// a write before Save.
	pendingFlushSize = 1 << 20

	// maxRetainedPending caps the pending buffer capacity kept between saves.
	maxRetainedPending = 4 << 20

	// scanChunkSize is the read-ahead window used when walking record headers
	// (findIndex, Verify). One pread covers many small records.
	scanChunkSize = 512 * 1024

	// scanFirstRead is the size of the first read of a header scan. Later
	// reads grow up to scanChunkSize, so short scans stay cheap.
	scanFirstRead = 4 * 1024

	// scanSparseSize is the record size from which a header scan reads single
	// headers: a full window would mostly fetch payload that is skipped.
	scanSparseSize = scanChunkSize / 4

	// markEvery is the number of records between two remembered offsets
	// (see storage.marks).
	markEvery = 1024
)

var (
	emptyFileHeader   = make([]byte, FileHeaderSize)
	emptyRecordHeader = make([]byte, RecordHeaderSize)
)

// readAheadPool recycles the read-ahead windows of streams and the copy
// buffers of Reader.WriteTo.
var readAheadPool = sync.Pool{
	New: func() any {
		b := make([]byte, readAheadSize)
		return &b
	},
}

// scanBufPool recycles the read-ahead windows used by skipRecords, so
// creating a stream at a deep start position does not allocate every time.
var scanBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, scanChunkSize)
		return &b
	},
}

var (
	ErrNamespaceRequired = errors.New("namespace is required")
	ErrNamesapceNotFound = errors.New("namespace not found")
	ErrStorageClosed     = errors.New("storage is closed")
	ErrReaderCountIsZero = errors.New("reader count must be greater than zero")
	ErrCorrupted         = errors.New("log file is corrupted")
	ErrInvalidOffset     = errors.New("offset is outside the committed records")
)

// Transformer transforms a reader into another reader.
// This can be used for compression, encryption, or any other data transformation.
// Multiple transformers can be chained together.
type Transformer func(r io.Reader) (io.Reader, error)

// Codec transforms a whole record at once. It appends the result of
// transforming src to dst and returns the extended slice. Unlike a
// Transformer, the encoded size is known before writing, so records are
// written with a single syscall and Next reports the decoded size.
type Codec func(dst, src []byte) ([]byte, error)

var ErrCodecWithTransform = errors.New("a codec cannot be combined with a read or write transformer")

// Appender is a single method interface that writes the content of the reader to the storage medium.
type Appender interface {
	// Append writes the content of the reader to the storage medium.
	// and returns the index and size of the content written.
	Append(ctx context.Context, r io.Reader) (index int64, size int64, err error)
	// Save implements the transactional commit/rollback for the most recent Append.
	// Should be deferred by the caller as: defer storage.Save(&err)
	Save(err *error)
}

// Stream is an interface that deals with reading from the storage medium.
type Stream interface {
	// Creates a io.Reader and provide the size of the content ahead of time.
	// If there is no more content to read, it will blocked until there is more content or the context is done.
	//
	// The returned Reader is owned by the stream and reused by the next call,
	// so call Reader.Done before calling Next again.
	Next(ctx context.Context) (r *Reader, size int64, err error)
	// NextBytes is like Next followed by reading the whole record and Done.
	// The returned slice is only valid until the next call on the stream.
	// off is the byte offset of the record (see Storage.StreamAt).
	NextBytes(ctx context.Context) (data []byte, off int64, err error)
	// Ready reports whether Next can return a record without waiting.
	Ready() bool
	// Done should be called to release the reader.
	// the best practice is once an stream is created successfully, call Done in defer.
	Done()
}

//
// Storage
//

type storage struct {
	w *os.File
	// r is shared by every stream and reader. All reads are positional
	// (pread), which is safe for concurrent use and never moves a shared
	// file offset, so no pool of descriptors is needed.
	r *os.File

	// Committed state, published by Save and read by streams. committedEnd
	// is the offset just past the last committed record: a stream may read
	// any byte before it and must never read at or past it, since that data
	// belongs to an open transaction which a rollback can truncate.
	// Both values are stored under waitMu so a snapshot of the pair is
	// consistent; committedEnd is also read lock-free on the hot path.
	committedEnd atomic.Int64
	committedCnt atomic.Int64
	waitMu       sync.Mutex
	waiters      []*stream // streams to wake on the next commit
	closedCh     chan struct{}

	// marks[i] is the offset of record (i+1)*markEvery. It is extended by the
	// streams that scan past its end, so later streams do not walk the log
	// from the beginning again. Committed records never move, so entries stay
	// valid forever.
	marksMu sync.Mutex
	marks   []int64

	// pend holds small records (header + payload) appended since the last
	// flush. They are written with one syscall at Save, or once pend reaches
	// pendingFlushSize. Readers never look past committedEnd, so unflushed
	// records are invisible to them. Append is single-writer, so no locking
	// is needed.
	pend      []byte
	diskSize  int64   // bytes actually written to the file (currSize - len(pend))
	probe     [1]byte // checks that a reader holds no more than its Len()
	currSize  int64
	currCount int64
	lastIndex int64
	// transaction pending info for deferred Save
	txPending      bool
	txIndex        int64
	txPendingCount int64 // number of pending appends not yet committed
	txBaseSize     int64 // file size before first pending append
	streamIdcount  atomic.Int64
	closed         atomic.Bool
	syncOnSave     bool        // fsync data and header during Save (group commit)
	writeTransform Transformer // transforms data before writing
	readTransform  Transformer // transforms data after reading
	encode         Codec       // encodes whole records before writing
	decode         Codec       // decodes whole records after reading
	plain          []byte      // scratch for the input of encode
}

var _ Appender = (*storage)(nil)

func loadFileHeader(fd *os.File) (total int64, index int64, err error) {
	var hdr [FileHeaderSize]byte
	if _, err = fd.ReadAt(hdr[:], 0); err != nil {
		return -1, -1, err
	}
	total = int64(binary.LittleEndian.Uint64(hdr[:8]))
	index = int64(binary.LittleEndian.Uint64(hdr[8:]))
	return total, index, nil
}

// skipRecords walks n record headers starting at offset off and returns the
// offset just past the n-th record along with the offset of the n-th record
// itself. Every record must end at or before limit. Headers are read through
// a chunked pread cache so skipping many small records costs one syscall per
// scanChunkSize window instead of two syscalls per record. If mark is not nil,
// it is called after every markEvery records with the offset reached.
func skipRecords(fd *os.File, off, n, limit int64, mark func(skipped, off int64)) (end int64, last int64, err error) {
	bufp := scanBufPool.Get().(*[]byte)
	defer scanBufPool.Put(bufp)
	var (
		chunk      []byte
		chunkStart int64
		size       int64
		fill       int64 = scanFirstRead
	)
	last = -1
	for i := range n {
		if off+RecordHeaderSize > chunkStart+int64(len(chunk)) {
			want := fill
			if size >= scanSparseSize {
				want = RecordHeaderSize
			} else {
				fill = min(fill*4, scanChunkSize)
			}
			want = max(min(want, limit-off), RecordHeaderSize)
			m, rerr := fd.ReadAt((*bufp)[:want], off)
			if m < RecordHeaderSize {
				if rerr == nil || errors.Is(rerr, io.EOF) {
					rerr = io.ErrUnexpectedEOF
				}
				return -1, -1, rerr
			}
			chunk, chunkStart = (*bufp)[:m], off
		}
		size = int64(binary.LittleEndian.Uint64(chunk[off-chunkStart:]))
		if size < 0 || size > limit-off-RecordHeaderSize {
			return -1, -1, fmt.Errorf("%w: record of %d bytes at offset %d exceeds %d", ErrCorrupted, size, off, limit)
		}
		last = off
		off += RecordHeaderSize + size
		if mark != nil && (i+1)%markEvery == 0 {
			mark(i+1, off)
		}
	}
	return off, last, nil
}

// seekRecord returns the offset just past the first n committed records,
// scanning from the closest remembered offset.
func (s *storage) seekRecord(n int64) (int64, error) {
	off := int64(FileHeaderSize)
	s.marksMu.Lock()
	base := min(n/markEvery, int64(len(s.marks)))
	if base > 0 {
		off = s.marks[base-1]
	}
	s.marksMu.Unlock()

	skip := n - base*markEvery
	if skip == 0 {
		return off, nil
	}
	end, _, err := skipRecords(s.r, off, skip, s.committedEnd.Load(), func(skipped, off int64) {
		s.marksMu.Lock()
		// another stream may have remembered this offset already
		if base+skipped/markEvery == int64(len(s.marks))+1 {
			s.marks = append(s.marks, off)
		}
		s.marksMu.Unlock()
	})
	return end, err
}

func (s *storage) Details(ctx context.Context) (string, error) {
	if s.closed.Load() {
		return "", ErrStorageClosed
	}

	stat, err := s.r.Stat()
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("size: %d, count: %d", stat.Size(), s.committedCnt.Load()), nil
}

func (s *storage) Verify(ctx context.Context) error {
	if s.closed.Load() {
		return ErrStorageClosed
	}

	fd := s.r
	stat, err := fd.Stat()
	if err != nil {
		return err
	}

	size := stat.Size()

	total, lastIndex, err := loadFileHeader(fd)
	if err != nil {
		return err
	}

	calculateSize, currIndex, err := skipRecords(fd, FileHeaderSize, total, size, nil)
	if err != nil {
		return err
	}
	if total == 0 {
		currIndex = 0
	}

	if size != calculateSize {
		return fmt.Errorf("size mismatch: expected %d, got %d", calculateSize, size)
	}

	if lastIndex != currIndex {
		return fmt.Errorf("last index mismatch: expected %d, got %d", currIndex, lastIndex)
	}

	return nil
}

// Append should only be called by a single goroutine at a time. It is not safe for concurrent use.
//
// The writer fd offset is kept at the end of the file at all times (Save
// patches the file header with pwrite), so appends are purely sequential
// writes with no seeks. Small payloads are buffered in memory and every
// record of the transaction is written with a single syscall when Save runs.
// Larger ones are streamed to the file; if the source reader exposes its
// length via Len() int (bytes.Reader, bytes.Buffer, strings.Reader, ...) the
// record header does not have to be patched afterwards.
//
// If writing buffered records fails, every append of the pending
// transaction is discarded and the error is returned.
func (s *storage) Append(ctx context.Context, r io.Reader) (index int64, size int64, err error) {
	if s.closed.Load() {
		return -1, -1, ErrStorageClosed
	}

	// If this is the first append in a pending transaction, record the base size
	if !s.txPending {
		s.txBaseSize = s.currSize
	}

	index = s.currSize

	if s.encode != nil {
		return s.appendEncoded(index, r)
	}

	var contentReader io.Reader = r
	knownLen := -1
	if s.writeTransform != nil {
		// a transform may change the content size, so it is always unknown
		contentReader, err = s.writeTransform(r)
		if err != nil {
			return -1, -1, fmt.Errorf("failed to transform content: %w", err)
		}
	} else if l, ok := r.(interface{ Len() int }); ok {
		knownLen = l.Len()
	}

	switch {
	case knownLen >= 0 && knownLen <= smallRecordThreshold:
		// buffer header + payload; written together with the rest of the
		// transaction
		start := len(s.pend)
		s.pend = slices.Grow(s.pend, knownLen+RecordHeaderSize)[:start+knownLen+RecordHeaderSize]
		binary.LittleEndian.PutUint64(s.pend[start:], uint64(knownLen))
		if _, err = io.ReadFull(contentReader, s.pend[start+RecordHeaderSize:]); err != nil {
			s.pend = s.pend[:start]
			return -1, -1, fmt.Errorf("failed to read content: %w", err)
		}
		// Len() must be exact, otherwise the record would be silently cut
		if n, _ := contentReader.Read(s.probe[:]); n > 0 {
			s.pend = s.pend[:start]
			return -1, -1, fmt.Errorf("content is longer than its reported Len() of %d bytes", knownLen)
		}
		size = int64(knownLen)
		if len(s.pend) >= pendingFlushSize {
			if err = s.flush(); err != nil {
				s.abandonTx()
				return -1, -1, err
			}
		}

	case knownLen > smallRecordThreshold:
		// The size is known up front, so the real header is written together
		// with anything buffered and the payload streamed after it.
		start := len(s.pend)
		s.pend = binary.LittleEndian.AppendUint64(s.pend, uint64(knownLen))
		if err = s.flushStaged(start); err != nil {
			return -1, -1, err
		}
		size, err = s.copyContent(contentReader)
		if err == nil && size != int64(knownLen) {
			err = fmt.Errorf("content size changed during append: expected %d, copied %d", knownLen, size)
		}
		if err != nil {
			s.discardPartialWrite(index)
			return -1, -1, err
		}
		s.diskSize = index + size + RecordHeaderSize

	default:
		// Unknown size: buffer the content like a small record. If it ends
		// within the threshold its size is known before anything is written.
		start := len(s.pend)
		s.pend = append(s.pend, emptyRecordHeader...)
		var done bool
		size, done, err = s.bufferContent(contentReader)
		if err != nil {
			s.pend = s.pend[:start]
			return -1, -1, err
		}
		if done {
			binary.LittleEndian.PutUint64(s.pend[start:], uint64(size))
			if len(s.pend) >= pendingFlushSize {
				if err = s.flush(); err != nil {
					s.abandonTx()
					return -1, -1, err
				}
			}
			break
		}

		// Too large: write what is buffered under a placeholder header, stream
		// the rest, then patch the header in place with pwrite (does not move
		// the fd offset)
		if err = s.flushStaged(start); err != nil {
			return -1, -1, err
		}
		rest, err := s.copyContent(contentReader)
		if err != nil {
			s.discardPartialWrite(index)
			return -1, -1, err
		}
		size += rest
		var hdr [RecordHeaderSize]byte
		binary.LittleEndian.PutUint64(hdr[:], uint64(size))
		if _, err = s.w.WriteAt(hdr[:], index); err != nil {
			s.discardPartialWrite(index)
			return -1, -1, err
		}
		s.diskSize = index + size + RecordHeaderSize
	}

	// set pending transaction info; caller should call Save(&err) (deferred) to commit/rollback
	s.txPending = true
	s.txIndex = index
	s.txPendingCount++

	// advance in-memory current size so subsequent appends append after this
	s.currSize = index + size + RecordHeaderSize

	return index, size, nil
}

// appendEncoded reads the whole content, encodes it and buffers the record.
func (s *storage) appendEncoded(index int64, r io.Reader) (int64, int64, error) {
	plain, err := s.readInput(r)
	if err != nil {
		return -1, -1, fmt.Errorf("failed to read content: %w", err)
	}

	start := len(s.pend)
	s.pend = append(s.pend, emptyRecordHeader...)
	out, err := s.encode(s.pend, plain)
	if err != nil {
		s.pend = s.pend[:start]
		return -1, -1, fmt.Errorf("failed to encode content: %w", err)
	}
	s.pend = out
	size := int64(len(out) - start - RecordHeaderSize)
	binary.LittleEndian.PutUint64(s.pend[start:], uint64(size))

	if cap(s.plain) > maxRetainedScratch {
		s.plain = nil
	}

	if len(s.pend) >= pendingFlushSize {
		if err := s.flush(); err != nil {
			s.abandonTx()
			return -1, -1, err
		}
	}

	s.txPending = true
	s.txIndex = index
	s.txPendingCount++
	s.currSize = index + size + RecordHeaderSize
	return index, size, nil
}

// readInput reads all of r into the reusable plain buffer.
func (s *storage) readInput(r io.Reader) ([]byte, error) {
	buf := s.plain[:0]
	if l, ok := r.(interface{ Len() int }); ok {
		buf = slices.Grow(buf, l.Len()+1)
	}
	for {
		if len(buf) == cap(buf) {
			buf = slices.Grow(buf, max(512, cap(buf)))
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if errors.Is(err, io.EOF) {
			s.plain = buf
			return buf, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// bufferContent appends the content of r to pend until r ends or
// smallRecordThreshold bytes are read; done reports whether r ended.
func (s *storage) bufferContent(r io.Reader) (size int64, done bool, err error) {
	start := len(s.pend)
	limit := start + smallRecordThreshold
	for len(s.pend) < limit {
		if len(s.pend) == cap(s.pend) {
			s.pend = slices.Grow(s.pend, 512)
		}
		n, rerr := r.Read(s.pend[len(s.pend):min(cap(s.pend), limit)])
		s.pend = s.pend[:len(s.pend)+n]
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return int64(len(s.pend) - start), true, nil
			}
			return -1, false, rerr
		}
	}
	return smallRecordThreshold, false, nil
}

// copyContent streams r to the log file. pend must be empty: its memory is
// the staging buffer. Sources that implement io.WriterTo
// (bytes.Reader, bytes.Buffer, strings.Reader, ...) write themselves out
// directly; everything else is copied through the staging buffer so no
// transient copy buffer is allocated per append (io.Copy would allocate 32KB
// for every call).
func (s *storage) copyContent(r io.Reader) (written int64, err error) {
	if _, ok := r.(io.WriterTo); ok {
		return io.Copy(s.w, r)
	}

	s.pend = slices.Grow(s.pend[:0], smallRecordThreshold)
	buf := s.pend[:smallRecordThreshold]
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			wn, werr := s.w.Write(buf[:n])
			written += int64(wn)
			if werr != nil {
				return written, werr
			}
			if wn < n {
				return written, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return written, nil
			}
			return written, rerr
		}
	}
}

// discardPartialWrite removes any bytes a failed Append left behind and
// restores the writer fd offset, so the file stays consistent even if the
// caller never invokes Save or commits other pending appends afterwards.
func (s *storage) discardPartialWrite(offset int64) {
	_ = s.w.Truncate(offset)
	_, _ = s.w.Seek(offset, io.SeekStart)
	s.diskSize = offset
}

// flush writes the buffered records to the file.
func (s *storage) flush() error {
	if len(s.pend) == 0 {
		return nil
	}
	if _, err := s.w.Write(s.pend); err != nil {
		s.discardPartialWrite(s.diskSize)
		return fmt.Errorf("failed to write buffered records: %w", err)
	}
	s.diskSize += int64(len(s.pend))
	s.resetPending()
	return nil
}

// flushStaged writes pend when its tail, from start on, is the beginning of a
// record that is about to be streamed. On failure that record is discarded,
// and with it the pending transaction if any of its records were buffered.
func (s *storage) flushStaged(start int) error {
	err := s.flush()
	if err != nil {
		if start > 0 {
			s.abandonTx()
		} else {
			s.pend = s.pend[:0]
		}
	}
	return err
}

func (s *storage) resetPending() {
	if cap(s.pend) > maxRetainedPending {
		s.pend = nil
	} else {
		s.pend = s.pend[:0]
	}
}

// abandonTx discards every append of the pending transaction.
func (s *storage) abandonTx() {
	if s.txPending {
		s.rollback(nil)
	} else {
		s.resetPending()
		s.currSize = s.diskSize
	}
	s.txPending = false
	s.txPendingCount = 0
}

// Close must not run concurrently with Append or Save: the caller has to stop
// its writer first. Pending appends that were not saved are rolled back.
func (s *storage) Close() error {
	// Check if already closed
	if s.closed.Swap(true) {
		return nil // Already closed
	}

	// Appends that were never saved must not survive in the file.
	if s.txPending {
		s.rollback(nil)
		s.txPending = false
		s.txPendingCount = 0
	}

	// wake every waiting stream
	close(s.closedCh)

	// in-flight readers observe os.ErrClosed
	var errs []error
	if err := s.r.Close(); err != nil {
		errs = append(errs, err)
	}

	if err := s.w.Close(); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}

// Save performs a transactional commit or rollback for the last Append.
// It is intended to be deferred by callers as: defer st.Save(&err)
func (s *storage) Save(err *error) {
	// If there is no pending tx, nothing to do
	if !s.txPending {
		return
	}
	// Ensure transactional flags are cleared when done
	defer func() {
		s.txPending = false
		s.txPendingCount = 0
	}()

	// If caller signaled an error, rollback by truncating the file to the base size
	if err != nil && *err != nil {
		s.rollback(err)
		return
	}

	if flushErr := s.flush(); flushErr != nil {
		s.abortCommit(err, flushErr)
		return
	}

	// Make the appended data durable before the header publishes it, so a
	// crash cannot leave the header pointing at unwritten records.
	if s.syncOnSave {
		if syncErr := syncData(s.w); syncErr != nil {
			s.abortCommit(err, fmt.Errorf("failed to sync appended data: %w", syncErr))
			return
		}
	}

	// Commit: patch the file header in place (pwrite keeps the writer fd
	// offset at the end of the file, so the next Append needs no seek)
	currCount := s.currCount + s.txPendingCount
	var header [FileHeaderSize]byte
	binary.LittleEndian.PutUint64(header[:8], uint64(currCount))
	binary.LittleEndian.PutUint64(header[8:], uint64(s.txIndex))

	if _, writeErr := s.w.WriteAt(header[:], 0); writeErr != nil {
		s.abortCommit(err, fmt.Errorf("failed to write the header: %w", writeErr))
		return
	}

	if s.syncOnSave {
		if syncErr := syncData(s.w); syncErr != nil {
			s.abortCommit(err, fmt.Errorf("failed to sync the header: %w", syncErr))
			return
		}
	}

	// update counters (currSize already reflects appended data)
	s.lastIndex = s.txIndex
	s.currCount = currCount

	s.publish(s.currSize, currCount)
}

// publish makes every record before end visible to streams and wakes the
// ones waiting for new data. The writer stores the new end before taking
// waitMu, and a waiting stream re-checks the end under waitMu before
// parking, so a wake-up cannot be lost.
func (s *storage) publish(end, count int64) {
	s.waitMu.Lock()
	s.committedCnt.Store(count)
	s.committedEnd.Store(end)
	for i, w := range s.waiters {
		w.waitPos = -1
		select {
		case w.wake <- struct{}{}:
		default: // a wake-up is already pending
		}
		s.waiters[i] = nil
	}
	s.waiters = s.waiters[:0]
	s.waitMu.Unlock()
}

// snapshot returns a consistent (committed end, committed count) pair.
func (s *storage) snapshot() (end, count int64) {
	s.waitMu.Lock()
	end, count = s.committedEnd.Load(), s.committedCnt.Load()
	s.waitMu.Unlock()
	return end, count
}

// waitFor blocks until a committed record exists at offset off. The stream's
// wake channel is reused, so waiting does not allocate.
func (s *storage) waitFor(ctx context.Context, off int64, w *stream) error {
	if w.wake == nil {
		w.wake = make(chan struct{}, 1)
	}
	for {
		s.waitMu.Lock()
		if off < s.committedEnd.Load() {
			s.waitMu.Unlock()
			return nil
		}
		w.waitPos = len(s.waiters)
		s.waiters = append(s.waiters, w)
		s.waitMu.Unlock()

		var err error
		select {
		case <-w.wake:
			// The commit that moved the end past off also removes w from the
			// waiters, so there is nothing to clean up.
			if off < s.committedEnd.Load() {
				return nil
			}
			// left over from an earlier wait that was cancelled while being
			// woken: wait again
		case <-ctx.Done():
			err = ctx.Err()
		case <-s.closedCh:
			err = ErrStorageClosed
		case <-w.doneCh:
			err = ErrStorageClosed
		}
		s.stopWaiting(w)
		if err != nil {
			return err
		}
	}
}

// stopWaiting removes w from the waiters, unless a commit already did.
func (s *storage) stopWaiting(w *stream) {
	s.waitMu.Lock()
	defer s.waitMu.Unlock()
	if w.waitPos < 0 {
		return
	}
	last := len(s.waiters) - 1
	moved := s.waiters[last]
	s.waiters[w.waitPos] = moved
	moved.waitPos = w.waitPos
	s.waiters[last] = nil
	s.waiters = s.waiters[:last]
	w.waitPos = -1
}

// rollback truncates uncommitted appends and restores in-memory state.
func (s *storage) rollback(err *error) {
	s.resetPending()
	if s.diskSize == s.txBaseSize {
		// nothing of the transaction reached the file
		s.currSize = s.txBaseSize
		return
	}
	if truncErr := s.w.Truncate(s.txBaseSize); truncErr != nil {
		if err != nil {
			*err = errors.Join(*err, fmt.Errorf("failed to truncate the file: %w", truncErr))
		}
	}
	if _, seekErr := s.w.Seek(s.txBaseSize, io.SeekStart); seekErr != nil {
		if err != nil {
			*err = errors.Join(*err, fmt.Errorf("failed to restore write offset: %w", seekErr))
		}
	}
	s.currSize = s.txBaseSize
	s.diskSize = s.txBaseSize
}

// abortCommit handles a failure inside the commit phase of Save: it restores
// the previous header (best effort), discards the pending appends and reports
// the failure, so the file is not left with an orphaned uncounted tail.
func (s *storage) abortCommit(err *error, cause error) {
	var header [FileHeaderSize]byte
	binary.LittleEndian.PutUint64(header[:8], uint64(s.currCount))
	binary.LittleEndian.PutUint64(header[8:], uint64(s.lastIndex))
	_, _ = s.w.WriteAt(header[:], 0)

	if err != nil {
		*err = cause
	}
	s.rollback(err)
}

// Stream(ctx, 0) 	-> from the beginning
// Stream(ctx, -1) 	-> start from latest messages
// Stream(ctx, 10) 	-> start after 10nth message
//
// NOTE: Creating a stream does not block the storage from writing new messages and it is concurrent safe.
// The start position is resolved against the records committed when Stream
// is called: a stream starting at the end sees exactly the records committed
// after this call, however they are batched.
func (s *storage) Stream(ctx context.Context, startPos int64) Stream {
	st := &stream{
		id:     s.streamIdcount.Add(1),
		index:  -1,
		st:     s,
		doneCh: make(chan struct{}),
	}

	end, count := s.snapshot()
	switch {
	case startPos < 0 || startPos >= count:
		st.index = end
	case startPos == 0:
		st.index = FileHeaderSize
	default:
		// committed records never change, so the offset can be found lazily
		st.skip = startPos
	}
	return st
}

type Storage struct {
	mapper map[string]*storage
	closed atomic.Bool
}

func (s *Storage) Close() error {
	if s.closed.Swap(true) {
		return nil // Already closed
	}
	var errs []error
	for _, st := range s.mapper {
		if err := st.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func (s *Storage) getStorageByNamespace(namespace string) (*storage, error) {
	if namespace == "" {
		return nil, ErrNamespaceRequired
	}

	st, ok := s.mapper[namespace]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNamesapceNotFound, namespace)
	}
	return st, nil
}

func (s *Storage) Append(ctx context.Context, namespace string, r io.Reader) (index int64, size int64, err error) {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return -1, -1, err
	}

	return st.Append(ctx, r)
}

// Save performs a transactional commit/rollback for the most recent Append
// on the specified namespace. Intended to be used as: defer s.Save(namespace, &err)
func (s *Storage) Save(namespace string, err *error) {
	st, gerr := s.getStorageByNamespace(namespace)
	if gerr != nil {
		if err != nil && *err == nil {
			*err = gerr
		}
		return
	}
	st.Save(err)
}

// Stream creates a stream over the namespace. For an unknown namespace the
// returned stream reports the error from Next.
func (s *Storage) Stream(ctx context.Context, namespace string, startPos int64) Stream {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return errStream{err}
	}

	return st.Stream(ctx, startPos)
}

// StreamAt creates a stream that starts with the record at byte offset off,
// as reported by Reader.Offset, or at End for only new records. The offset
// must be a record boundary: it is only checked to lie within the committed
// data, so callers should verify the first record they read.
func (s *Storage) StreamAt(ctx context.Context, namespace string, off int64) Stream {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return errStream{err}
	}
	if off < FileHeaderSize || off > st.committedEnd.Load() {
		return errStream{fmt.Errorf("%w: %d", ErrInvalidOffset, off)}
	}

	return &stream{
		id:     st.streamIdcount.Add(1),
		index:  off,
		st:     st,
		doneCh: make(chan struct{}),
	}
}

// Count returns the number of committed records in the namespace.
func (s *Storage) Count(namespace string) (int64, error) {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return -1, err
	}
	return st.committedCnt.Load(), nil
}

// End returns the byte offset just past the last committed record in the
// namespace. StreamAt(End) delivers only records committed afterwards.
func (s *Storage) End(namespace string) (int64, error) {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return -1, err
	}
	return st.committedEnd.Load(), nil
}

// Namespaces returns the configured namespaces in sorted order.
func (s *Storage) Namespaces() []string {
	names := make([]string, 0, len(s.mapper))
	for name := range s.mapper {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// errStream is returned for streams that could not be created.
type errStream struct{ err error }

func (e errStream) Next(context.Context) (*Reader, int64, error)     { return nil, -1, e.err }
func (e errStream) NextBytes(context.Context) ([]byte, int64, error) { return nil, -1, e.err }
func (e errStream) Ready() bool                                      { return false }
func (e errStream) Done()                                            {}

func (s *Storage) Details(ctx context.Context, namespace string) (string, error) {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return "", err
	}

	return st.Details(ctx)
}

func (s *Storage) Verify(ctx context.Context, namespace string) error {
	st, err := s.getStorageByNamespace(namespace)
	if err != nil {
		return err
	}

	return st.Verify(ctx)
}

type options struct {
	logsDirPath    string
	readerCount    int
	fastWrite      bool
	syncOnSave     bool
	namespaces     []string
	writeTransform Transformer
	readTransform  Transformer
	encode         Codec
	decode         Codec
}

type OptionFunc func(*options) error

func WithLogsDirPath(path string) OptionFunc {
	return func(o *options) error {
		o.logsDirPath = path
		return nil
	}
}

// WithReaderCount is kept for compatibility and has no effect: every stream
// shares one read-only descriptor and reads with pread, so the number of
// concurrent readers is no longer bounded by a descriptor pool.
//
// Deprecated: the option is ignored.
func WithReaderCount(count int) OptionFunc {
	return func(o *options) error {
		if count <= 0 {
			return ErrReaderCountIsZero
		}

		o.readerCount = count
		return nil
	}
}

func WithFastWrite(fast bool) OptionFunc {
	return func(o *options) error {
		o.fastWrite = fast
		return nil
	}
}

// WithSyncOnSave makes Save fsync the file before and after publishing the
// header, so committed messages survive a crash or power loss. Combined with
// WithFastWrite(true) this is the recommended durability mode on modern
// SSDs: any number of appends are batched and the cost of flushing is paid
// once per Save (group commit) instead of once per write syscall (O_SYNC).
func WithSyncOnSave(enabled bool) OptionFunc {
	return func(o *options) error {
		o.syncOnSave = enabled
		return nil
	}
}

func WithNamespaces(namespaces ...string) OptionFunc {
	return func(o *options) error {
		o.namespaces = namespaces
		return nil
	}
}

// WithWriteTransform sets a transformer to be applied when writing data.
// This can be used for compression, encryption, etc.
func WithWriteTransform(t Transformer) OptionFunc {
	return func(o *options) error {
		o.writeTransform = t
		return nil
	}
}

// WithReadTransform sets a transformer to be applied when reading data.
// This can be used for decompression, decryption, etc.
func WithReadTransform(t Transformer) OptionFunc {
	return func(o *options) error {
		o.readTransform = t
		return nil
	}
}

// WithCodec sets whole-record codecs used instead of transformers, for
// example for encryption or compression of small records. Records written
// with encode must be read with the matching decode. It cannot be combined
// with WithWriteTransform or WithReadTransform.
func WithCodec(encode, decode Codec) OptionFunc {
	return func(o *options) error {
		if (encode == nil) != (decode == nil) {
			return errors.New("both encode and decode codecs are required")
		}
		o.encode = encode
		o.decode = decode
		return nil
	}
}

// ChainTransformers chains multiple transformers together.
// Transformers are applied in order.
func ChainTransformers(transformers ...Transformer) Transformer {
	return func(r io.Reader) (io.Reader, error) {
		var err error
		for _, t := range transformers {
			if t == nil {
				continue
			}
			r, err = t(r)
			if err != nil {
				return nil, err
			}
		}
		return r, nil
	}
}

func New(optFns ...OptionFunc) (*Storage, error) {
	o := &options{
		logsDirPath: "./logs",
		readerCount: 5,
		fastWrite:   true,
		namespaces:  nil,
	}

	for _, fn := range optFns {
		if err := fn(o); err != nil {
			return nil, err
		}
	}

	if len(o.namespaces) == 0 {
		return nil, ErrNamespaceRequired
	}

	if o.readerCount <= 0 {
		return nil, ErrReaderCountIsZero
	}

	if o.encode != nil && (o.writeTransform != nil || o.readTransform != nil) {
		return nil, ErrCodecWithTransform
	}

	err := os.MkdirAll(o.logsDirPath, 0o755)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("failed to create logs directory %s: %w", o.logsDirPath, err)
	}

	mapper := make(map[string]*storage, len(o.namespaces))
	for _, namespace := range o.namespaces {
		logFile := filepath.Join(o.logsDirPath, fmt.Sprintf("%s.log", namespace))
		st, err := newStorage(logFile, o)
		if err != nil {
			// Close any already opened storages
			for _, opened := range mapper {
				opened.Close()
			}
			return nil, err
		}
		mapper[namespace] = st
	}

	return &Storage{
		mapper: mapper,
	}, nil
}

func newStorage(filepath string, o *options) (*storage, error) {
	if o.readerCount <= 0 {
		return nil, ErrReaderCountIsZero
	}

	var flag int

	if o.fastWrite {
		flag = os.O_RDWR | os.O_CREATE
	} else {
		flag = os.O_RDWR | os.O_CREATE | os.O_SYNC
	}

	w, err := os.OpenFile(filepath, flag, 0o644)
	if err != nil {
		return nil, err
	}

	size, err := getSize(w)
	if err != nil {
		w.Close()
		return nil, err
	}

	if size == 0 {
		_, err = w.Write(emptyFileHeader)
		if err != nil {
			w.Close()
			return nil, err
		}
		size = FileHeaderSize
	}

	count, lastIndex, err := loadFileHeader(w)
	if err != nil {
		w.Close()
		return nil, err
	}

	// Anything past the last committed record was appended but never
	// published by Save (crash or Close mid-transaction). It must be dropped,
	// otherwise readers would deliver it and new records would land after it.
	end, err := committedEnd(w, size, count, lastIndex)
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("%s: %w", filepath, err)
	}
	if size > end {
		if err = w.Truncate(end); err != nil {
			w.Close()
			return nil, fmt.Errorf("failed to drop uncommitted tail: %w", err)
		}
		size = end
	}

	// position the write cursor at the end of the file; Append and Save keep
	// it there from now on (the header is patched with pwrite)
	_, err = w.Seek(size, io.SeekStart)
	if err != nil {
		w.Close()
		return nil, err
	}

	st := &storage{
		w:              w,
		closedCh:       make(chan struct{}),
		currSize:       size,
		diskSize:       size,
		currCount:      count,
		lastIndex:      lastIndex,
		syncOnSave:     o.syncOnSave,
		writeTransform: o.writeTransform,
		readTransform:  o.readTransform,
		encode:         o.encode,
		decode:         o.decode,
	}

	st.r, err = os.Open(filepath)
	if err != nil {
		w.Close()
		return nil, err
	}
	st.committedEnd.Store(size)
	st.committedCnt.Store(count)

	return st, nil
}

// committedEnd returns the offset just past the last committed record, read
// from the file header in O(1): the header stores the offset of the last
// record, whose own header holds its size.
func committedEnd(fd *os.File, fileSize, count, lastIndex int64) (int64, error) {
	if count == 0 {
		return FileHeaderSize, nil
	}
	if count < 0 || lastIndex < FileHeaderSize || lastIndex > fileSize-RecordHeaderSize {
		return -1, fmt.Errorf("%w: header points at offset %d in a file of %d bytes", ErrCorrupted, lastIndex, fileSize)
	}
	var hdr [RecordHeaderSize]byte
	if _, err := fd.ReadAt(hdr[:], lastIndex); err != nil {
		return -1, err
	}
	size := int64(binary.LittleEndian.Uint64(hdr[:]))
	end := lastIndex + RecordHeaderSize + size
	if size < 0 || end < lastIndex || end > fileSize {
		return -1, fmt.Errorf("%w: last record of %d bytes at offset %d exceeds file size %d", ErrCorrupted, size, lastIndex, fileSize)
	}
	return end, nil
}

func getSize(w *os.File) (int64, error) {
	stat, err := w.Stat()
	if err != nil {
		return -1, err
	}
	return stat.Size(), nil
}

//
// stream
//

type stream struct {
	id    int64
	index int64 // offset of the next record, -1 until resolved
	skip  int64 // number of records to skip while index is -1
	st    *storage

	doneCh   chan struct{}
	doneFlag atomic.Bool

	wake    chan struct{} // signalled by the commit that ends a wait
	waitPos int           // position in storage.waiters, -1 if absent; guarded by waitMu

	// Read-ahead window: buf holds the bytes of the file starting at bufOff.
	// It never extends past the committed end, and the backing array goes
	// back to the pool whenever the stream has to wait for new data, so idle
	// streams hold no buffer.
	bufp    *[]byte
	small   []byte // smallWindowSize window kept while idle at the tail
	buf     []byte
	bufOff  int64
	started bool   // the first window was read
	lastBig bool   // the previous record did not fit the window
	scratch []byte // NextBytes buffer for records larger than the window
	raw     []byte // encoded record when it does not fit the window
	dec     []byte // decoded record

	rd Reader // reused for every record
}

func (s *stream) String() string {
	return fmt.Sprintf("stream-%d -> %d", s.id, s.index)
}

var _ Stream = (*stream)(nil)

func (s *stream) Next(ctx context.Context) (*Reader, int64, error) {
	if s.st.closed.Load() || s.doneFlag.Load() {
		return nil, -1, ErrStorageClosed
	}

	st := s.st
	if s.index == -1 {
		index, err := st.seekRecord(s.skip)
		if err != nil {
			return nil, -1, s.readErr(err)
		}
		s.index = index
	}

	if s.index >= st.committedEnd.Load() {
		s.releaseBuf()
		if err := st.waitFor(ctx, s.index, s); err != nil {
			return nil, -1, err
		}
	}
	end := st.committedEnd.Load()

	// the record is committed, so its header is fully on disk
	// after a record too large for the window, read only the next header so
	// runs of large records are not read twice
	fill := int64(readAheadSize)
	if s.lastBig {
		fill = RecordHeaderSize
	}
	hdr, err := s.window(s.index, RecordHeaderSize, end, fill)
	if err != nil {
		return nil, -1, s.readErr(fmt.Errorf("failed to read size of content at %d, id: %d: %w", s.index, s.id, err))
	}
	size := int64(binary.LittleEndian.Uint64(hdr))
	if size < 0 || size > end-s.index-RecordHeaderSize {
		return nil, -1, fmt.Errorf("%w: record of %d bytes at offset %d exceeds the committed data", ErrCorrupted, size, s.index)
	}

	s.rd = Reader{
		fd:            st.r,
		recordOff:     s.index,
		next:          s.index + RecordHeaderSize + size,
		off:           s.index + RecordHeaderSize,
		remaining:     size,
		size:          size,
		stream:        s,
		readTransform: st.readTransform,
	}
	// serve the payload from memory when the whole record fits the window
	rec, err := s.window(s.index, RecordHeaderSize+size, end, readAheadSize)
	if err == nil && rec != nil {
		s.rd.mem = rec[RecordHeaderSize:]
	}
	s.lastBig = rec == nil

	if st.decode != nil {
		if size, err = s.decodeRecord(size); err != nil {
			return nil, -1, err
		}
	}

	return &s.rd, size, nil
}

// window returns the n bytes at off from the read-ahead buffer, refilling it
// with a single pread of up to fill bytes when needed. It returns nil when n
// exceeds the window.
func (s *stream) window(off, n, end, fill int64) ([]byte, error) {
	if s.buf != nil && off >= s.bufOff && off+n <= s.bufOff+int64(len(s.buf)) {
		start := off - s.bufOff
		return s.buf[start : start+n : start+n], nil
	}
	if n > readAheadSize {
		return nil, nil
	}
	if !s.started {
		// streams that only read a few records never take a pooled buffer,
		// which would be lost when they are dropped before reaching the tail
		s.started = true
		fill = min(fill, smallWindowSize)
	}
	size := min(max(fill, n), end-off)
	var backing []byte
	switch {
	case s.bufp != nil:
		backing = *s.bufp
	case size <= smallWindowSize:
		// at the tail only a few records are available: use the stream's
		// own small window instead of cycling a pooled 64 KB buffer for
		// every record
		if s.small == nil {
			s.small = make([]byte, smallWindowSize)
		}
		backing = s.small
	default:
		s.bufp = readAheadPool.Get().(*[]byte)
		backing = *s.bufp
	}
	b := backing[:size]
	m, err := s.st.r.ReadAt(b, off)
	if m < len(b) {
		s.buf = nil
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	s.buf, s.bufOff = b, off
	return b[:n:n], nil
}

// decodeRecord replaces the reader's payload with the decoded record and
// returns its size.
func (s *stream) decodeRecord(size int64) (int64, error) {
	raw := s.rd.mem
	if raw == nil {
		s.raw = slices.Grow(s.raw[:0], int(size))[:size]
		if _, err := s.st.r.ReadAt(s.raw, s.rd.off); err != nil {
			return -1, s.readErr(fmt.Errorf("failed to read record at %d: %w", s.index, err))
		}
		raw = s.raw
		if cap(s.raw) > maxRetainedScratch {
			s.raw = nil
		}
	}

	dec, err := s.st.decode(s.dec[:0], raw)
	if err != nil {
		return -1, fmt.Errorf("failed to decode record at %d: %w", s.index, err)
	}
	if cap(dec) > maxRetainedScratch {
		s.dec = nil
	} else {
		s.dec = dec
	}

	n := int64(len(dec))
	s.rd.mem, s.rd.size, s.rd.remaining = dec, n, n
	return n, nil
}

func (s *stream) releaseBuf() {
	if s.bufp != nil {
		readAheadPool.Put(s.bufp)
		s.bufp, s.buf = nil, nil
	}
}

func (s *stream) NextBytes(ctx context.Context) ([]byte, int64, error) {
	r, size, err := s.Next(ctx)
	if err != nil {
		return nil, -1, err
	}

	if r.readTransform == nil && r.mem != nil {
		r.Done()
		return r.mem, r.recordOff, nil
	}

	buf := s.scratch[:0]
	if r.readTransform == nil {
		buf = slices.Grow(buf, int(size))[:size]
		if _, err = io.ReadFull(r, buf); err != nil {
			return nil, -1, s.readErr(err)
		}
	} else {
		for {
			if len(buf) == cap(buf) {
				buf = slices.Grow(buf, max(512, cap(buf)))
			}
			n, rerr := r.Read(buf[len(buf):cap(buf)])
			buf = buf[:len(buf)+n]
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				return nil, -1, s.readErr(rerr)
			}
		}
	}

	if cap(buf) <= maxRetainedScratch {
		s.scratch = buf
	} else {
		s.scratch = nil
	}
	r.Done()
	return buf, r.recordOff, nil
}

func (s *stream) Ready() bool {
	if s.st.closed.Load() || s.doneFlag.Load() {
		return false
	}
	if s.index == -1 {
		return s.st.committedCnt.Load() > s.skip
	}
	return s.index < s.st.committedEnd.Load()
}

// readErr reports ErrStorageClosed for reads that failed because the storage
// was closed underneath them.
func (s *stream) readErr(err error) error {
	if s.st.closed.Load() {
		return ErrStorageClosed
	}
	return err
}

// Done releases the stream; a Next blocked in another goroutine returns
// ErrStorageClosed.
func (s *stream) Done() {
	if s.doneFlag.CompareAndSwap(false, true) {
		close(s.doneCh)
	}
}

//
// reader
//

// Reader reads the payload of a single record directly from the underlying
// file with positional reads (pread).
type Reader struct {
	fd            *os.File
	next          int64  // offset of the following record
	mem           []byte // payload, when it was served from the read-ahead window
	recordOff     int64
	off           int64
	remaining     int64
	size          int64
	stream        *stream
	readTransform Transformer
	transformed   io.Reader
	transformErr  error
	finished      bool
}

var (
	_ io.Reader   = (*Reader)(nil)
	_ io.WriterTo = (*Reader)(nil)
)

// rawReader exposes the untransformed record bytes as an io.Reader for a
// read transformer, without an extra allocation.
type rawReader Reader

func (r *rawReader) Read(p []byte) (int, error) {
	return (*Reader)(r).readRaw(p)
}

func (r *Reader) readRaw(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if r.mem != nil {
		n := copy(p, r.mem[r.size-r.remaining:])
		r.remaining -= int64(n)
		return n, nil
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.fd.ReadAt(p, r.off)
	r.off += int64(n)
	r.remaining -= int64(n)
	if errors.Is(err, io.EOF) {
		if r.remaining > 0 {
			// the record claims more bytes than the file holds
			return n, io.ErrUnexpectedEOF
		}
		// the record ends exactly at the end of the file; report success now
		// and io.EOF on the next call
		err = nil
	}
	return n, err
}

func (r *Reader) Read(p []byte) (n int, err error) {
	if r.readTransform == nil {
		return r.readRaw(p)
	}

	t, err := r.transform()
	if err != nil {
		return 0, err
	}
	return t.Read(p)
}

// transform applies the read transformer on first use.
func (r *Reader) transform() (io.Reader, error) {
	if r.transformed == nil && r.transformErr == nil {
		r.transformed, r.transformErr = r.readTransform((*rawReader)(r))
	}
	return r.transformed, r.transformErr
}

// WriteTo writes the rest of the record to w. io.Copy uses it, so copying a
// record needs no intermediate buffer when it is already in memory.
func (r *Reader) WriteTo(w io.Writer) (int64, error) {
	if r.readTransform != nil {
		t, err := r.transform()
		if err != nil {
			return 0, err
		}
		return io.Copy(w, t)
	}

	if r.mem != nil {
		if r.remaining <= 0 {
			return 0, nil
		}
		p := r.mem[r.size-r.remaining:]
		n, err := w.Write(p)
		r.remaining -= int64(n)
		if err == nil && n < len(p) {
			err = io.ErrShortWrite
		}
		return int64(n), err
	}

	bufp := readAheadPool.Get().(*[]byte)
	defer readAheadPool.Put(bufp)
	var written int64
	for {
		n, rerr := r.readRaw(*bufp)
		if n > 0 {
			wn, werr := w.Write((*bufp)[:n])
			written += int64(wn)
			if werr == nil && wn < n {
				werr = io.ErrShortWrite
			}
			if werr != nil {
				return written, werr
			}
		}
		if errors.Is(rerr, io.EOF) {
			return written, nil
		}
		if rerr != nil {
			return written, rerr
		}
	}
}

// Offset returns the byte offset of this record in the log, usable as a
// resume position with Storage.StreamAt.
func (r *Reader) Offset() int64 {
	return r.recordOff
}

func (r *Reader) Done() {
	if r.finished {
		return
	}
	r.finished = true
	r.stream.index = r.next
	r.fd = nil
}
