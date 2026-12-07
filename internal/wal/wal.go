// Package wal implements a segmented, append-only, offset-addressed log —
// the storage primitive underneath every chronoq partition (same idea as a
// Kafka partition log).
//
// On-disk layout: one directory per log, holding segment files named by the
// zero-padded offset of their first record ("00000000000000000000.seg").
// Each record is framed as:
//
//	[4B big-endian payload length][4B CRC32-C of payload][payload]
//
// On open, every segment is scanned to rebuild the in-memory offset index.
// A torn/corrupt tail on the active (last) segment is truncated away, which
// is how crash recovery works.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

var (
	// ErrOutOfRange is returned when reading at or past the end of the log.
	ErrOutOfRange = errors.New("wal: offset out of range")
	// ErrTruncated is returned when reading an offset deleted by retention.
	ErrTruncated = errors.New("wal: offset truncated")
	// ErrCorrupt is returned when a record fails its checksum.
	ErrCorrupt = errors.New("wal: corrupt record")
	// ErrClosed is returned after Close.
	ErrClosed = errors.New("wal: closed")
)

const (
	headerSize = 8
	segSuffix  = ".seg"
	// MaxRecordSize bounds a single record (guards against garbage lengths).
	MaxRecordSize = 64 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Options configures a Log.
type Options struct {
	// MaxSegmentBytes is the size at which the active segment is rolled.
	// Default 64 MiB.
	MaxSegmentBytes int64
}

// Log is a segmented append-only log. It is safe for concurrent use.
type Log struct {
	mu     sync.RWMutex
	dir    string
	opts   Options
	segs   []*segment
	closed bool
}

type segment struct {
	base uint64
	f    *os.File
	pos  []int64 // pos[i] = file position of record base+i
	size int64
}

func (s *segment) next() uint64 { return s.base + uint64(len(s.pos)) }

// Open opens (or creates) the log stored in dir.
func Open(dir string, opts Options) (*Log, error) {
	if opts.MaxSegmentBytes <= 0 {
		opts.MaxSegmentBytes = 64 << 20
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []uint64
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, segSuffix) {
			continue
		}
		b, err := strconv.ParseUint(strings.TrimSuffix(name, segSuffix), 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, b)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })

	l := &Log{dir: dir, opts: opts}
	for i, b := range bases {
		s, err := openSegment(dir, b, i == len(bases)-1)
		if err != nil {
			l.closeFiles()
			return nil, err
		}
		if n := len(l.segs); n > 0 && l.segs[n-1].next() != s.base {
			s.f.Close()
			l.closeFiles()
			return nil, fmt.Errorf("wal: gap between segments at offset %d", s.base)
		}
		l.segs = append(l.segs, s)
	}
	if len(l.segs) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segs = append(l.segs, s)
	}
	return l, nil
}

func segPath(dir string, base uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, segSuffix))
}

func createSegment(dir string, base uint64) (*segment, error) {
	f, err := os.OpenFile(segPath(dir, base), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		f.Close()
		return nil, err
	}
	return &segment{base: base, f: f}, nil
}

// openSegment scans a segment to rebuild its index. If repair is set (the
// active segment), a torn tail is truncated; otherwise it is an error.
func openSegment(dir string, base uint64, repair bool) (*segment, error) {
	f, err := os.OpenFile(segPath(dir, base), os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	fileSize := info.Size()
	s := &segment{base: base, f: f}

	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, fileSize), 1<<20)
	var hdr [headerSize]byte
	var buf []byte
	var off int64
	for off < fileSize {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			break
		}
		n := int64(binary.BigEndian.Uint32(hdr[0:4]))
		sum := binary.BigEndian.Uint32(hdr[4:8])
		if n > MaxRecordSize || n > fileSize-off-headerSize {
			break
		}
		if int64(cap(buf)) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			break
		}
		if crc32.Checksum(buf, castagnoli) != sum {
			break
		}
		s.pos = append(s.pos, off)
		off += headerSize + n
	}
	if off != fileSize {
		if !repair {
			f.Close()
			return nil, fmt.Errorf("%w: sealed segment %s damaged at byte %d", ErrCorrupt, segPath(dir, base), off)
		}
		if err := f.Truncate(off); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
	}
	s.size = off
	return s, nil
}

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

// Append writes one record and returns its offset. The write is not fsynced;
// call Sync for durability.
func (l *Log) Append(data []byte) (uint64, error) {
	if len(data) > MaxRecordSize {
		return 0, fmt.Errorf("wal: record of %d bytes exceeds max %d", len(data), MaxRecordSize)
	}
	frame := make([]byte, headerSize+len(data))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(data)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.Checksum(data, castagnoli))
	copy(frame[headerSize:], data)

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	s := l.active()
	if s.size > 0 && s.size+int64(len(frame)) > l.opts.MaxSegmentBytes {
		if err := s.f.Sync(); err != nil {
			return 0, err
		}
		ns, err := createSegment(l.dir, s.next())
		if err != nil {
			return 0, err
		}
		l.segs = append(l.segs, ns)
		s = ns
	}
	if _, err := s.f.WriteAt(frame, s.size); err != nil {
		return 0, err
	}
	off := s.next()
	s.pos = append(s.pos, s.size)
	s.size += int64(len(frame))
	return off, nil
}

// AppendBatch writes several records with one lock and one write call and
// returns the offset of the first.
func (l *Log) AppendBatch(records [][]byte) (uint64, error) {
	if len(records) == 0 {
		return l.Next(), nil
	}
	size := 0
	for _, r := range records {
		if len(r) > MaxRecordSize {
			return 0, fmt.Errorf("wal: record of %d bytes exceeds max %d", len(r), MaxRecordSize)
		}
		size += headerSize + len(r)
	}
	buf := make([]byte, 0, size)
	for _, r := range records {
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(r)))
		buf = binary.BigEndian.AppendUint32(buf, crc32.Checksum(r, castagnoli))
		buf = append(buf, r...)
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	s := l.active()
	if s.size > 0 && s.size+int64(len(buf)) > l.opts.MaxSegmentBytes {
		if err := s.f.Sync(); err != nil {
			return 0, err
		}
		ns, err := createSegment(l.dir, s.next())
		if err != nil {
			return 0, err
		}
		l.segs = append(l.segs, ns)
		s = ns
	}
	if _, err := s.f.WriteAt(buf, s.size); err != nil {
		return 0, err
	}
	first := s.next()
	pos := s.size
	for _, r := range records {
		s.pos = append(s.pos, pos)
		pos += int64(headerSize + len(r))
	}
	s.size = pos
	return first, nil
}

// Read returns the payload stored at offset off.
func (l *Log) Read(off uint64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	if off < l.segs[0].base {
		return nil, ErrTruncated
	}
	if off >= l.active().next() {
		return nil, ErrOutOfRange
	}
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].next() > off })
	s := l.segs[i]
	i = int(off - s.base)
	p := s.pos[i]
	end := s.size
	if i+1 < len(s.pos) {
		end = s.pos[i+1]
	}
	// One read for header + payload: the index already tells us the length.
	frame := make([]byte, end-p)
	if _, err := s.f.ReadAt(frame, p); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(frame[0:4])
	if int64(n) != end-p-headerSize {
		return nil, fmt.Errorf("%w at offset %d: length mismatch", ErrCorrupt, off)
	}
	buf := frame[headerSize:]
	if crc32.Checksum(buf, castagnoli) != binary.BigEndian.Uint32(frame[4:8]) {
		return nil, fmt.Errorf("%w at offset %d", ErrCorrupt, off)
	}
	return buf, nil
}

// Oldest returns the first offset still stored.
func (l *Log) Oldest() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segs[0].base
}

// Next returns the offset the next Append will get (the "log end offset").
func (l *Log) Next() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.active().next()
}

// Sync fsyncs the active segment (older segments are synced when rolled).
func (l *Log) Sync() error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return ErrClosed
	}
	return l.active().f.Sync()
}

// TruncateBefore deletes whole segments whose records all have offsets
// below off. The active segment is never deleted.
func (l *Log) TruncateBefore(off uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	for len(l.segs) > 1 && l.segs[1].base <= off {
		s := l.segs[0]
		s.f.Close()
		if err := os.Remove(segPath(l.dir, s.base)); err != nil {
			return err
		}
		l.segs = l.segs[1:]
	}
	return nil
}

// Close syncs and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	err := l.active().f.Sync()
	if cerr := l.closeFiles(); err == nil {
		err = cerr
	}
	return err
}

func (l *Log) closeFiles() error {
	var first error
	for _, s := range l.segs {
		if err := s.f.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
