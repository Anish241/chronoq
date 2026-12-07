package wal

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestAppendReadRollAndTornTail(t *testing.T) {
	dir := t.TempDir()
	l, err := Open(dir, Options{MaxSegmentBytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		off, err := l.Append([]byte(fmt.Sprintf("record-%03d", i)))
		if err != nil || off != uint64(i) {
			t.Fatalf("append %d: off=%d err=%v", i, off, err)
		}
	}
	if len(l.segs) < 2 {
		t.Fatalf("expected segment roll, have %d segments", len(l.segs))
	}
	l.Close()

	// Simulate a torn write: garbage appended to the active segment.
	last := segPath(dir, lastBase(t, dir))
	f, _ := os.OpenFile(last, os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{0, 0, 0, 50, 1, 2, 3})
	f.Close()

	l, err = Open(dir, Options{MaxSegmentBytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if l.Next() != 100 {
		t.Fatalf("next=%d want 100", l.Next())
	}
	for i := 0; i < 100; i++ {
		b, err := l.Read(uint64(i))
		if err != nil || string(b) != fmt.Sprintf("record-%03d", i) {
			t.Fatalf("read %d: %q %v", i, b, err)
		}
	}
	if _, err := l.Read(100); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("want ErrOutOfRange, got %v", err)
	}
	if err := l.TruncateBefore(50); err != nil {
		t.Fatal(err)
	}
	if l.Oldest() == 0 || l.Oldest() > 50 {
		t.Fatalf("oldest=%d", l.Oldest())
	}
	if _, err := l.Read(0); !errors.Is(err, ErrTruncated) {
		t.Fatalf("want ErrTruncated, got %v", err)
	}
	if off, _ := l.Append([]byte("after")); off != 100 {
		t.Fatalf("append after reopen got offset %d", off)
	}
}

func lastBase(t *testing.T, dir string) uint64 {
	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.active().base
}
