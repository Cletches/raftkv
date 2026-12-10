package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Cletches/raftkv/internal/raft"
)

// The decoders read files a crash or a bad disk may have mangled. Whatever
// the bytes, they must either reject them with ErrCorrupt or accept them
// exactly: a file that decodes must re-encode to the same bytes, so
// nothing was silently guessed.

func FuzzDecodeState(f *testing.F) {
	f.Add(encodeState(0, ""))
	f.Add(encodeState(7, "n3"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		term, vote, err := decodeState(data)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error %v is not ErrCorrupt", err)
			}
			return
		}
		if got := encodeState(term, vote); !bytes.Equal(got, data) {
			t.Fatalf("decoded term %d vote %q, which re-encodes differently", term, vote)
		}
	})
}

func FuzzDecodeSnapshot(f *testing.F) {
	f.Add(encodeSnapshot(raft.Snapshot{}))
	f.Add(encodeSnapshot(raft.Snapshot{Index: 12, Term: 3, Data: []byte("state")}))
	f.Add(encodeSnapshot(raft.Snapshot{Index: 12, Term: 3, Data: []byte("state"),
		Membership: raft.Membership{{ID: "n1", Addr: "h:1", Voter: true}, {ID: "n2"}}}))
	f.Fuzz(func(t *testing.T, data []byte) {
		snap, err := decodeSnapshot(data)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error %v is not ErrCorrupt", err)
			}
			return
		}
		// The bytes need not re-encode identically (an old version-1 file
		// is rewritten as version 2), but what they mean must survive.
		again, err := decodeSnapshot(encodeSnapshot(snap))
		if err != nil || !reflect.DeepEqual(again, snap) {
			t.Fatalf("decoded %+v, which round-trips to %+v, %v", snap, again, err)
		}
	})
}

// OpenSnapshot reads a file in pieces; it must accept exactly the files
// LoadSnapshot accepts, and read the same snapshot from them.
func FuzzOpenSnapshot(f *testing.F) {
	f.Add(encodeSnapshot(raft.Snapshot{}))
	f.Add(encodeSnapshot(raft.Snapshot{Index: 12, Term: 3, Data: []byte("state")}))
	f.Add(encodeSnapshot(raft.Snapshot{Index: 12, Term: 3, Data: []byte("state"),
		Membership: raft.Membership{{ID: "n1", Addr: "h:1", Voter: true}, {ID: "n2"}}}))
	path := filepath.Join(f.TempDir(), "snap")
	f.Fuzz(func(t *testing.T, data []byte) {
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
		s := NewFileSnapshotStore(path)
		whole, wholeErr := s.LoadSnapshot()
		meta, r, err := s.OpenSnapshot()
		if (err != nil) != (wholeErr != nil) {
			t.Fatalf("LoadSnapshot error %v, but OpenSnapshot error %v", wholeErr, err)
		}
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("error %v is not ErrCorrupt", err)
			}
			return
		}
		defer r.Close()
		got, err := io.ReadAll(io.NewSectionReader(r, 0, int64(r.Size())))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) > 0 {
			meta.Data = got
		}
		if !reflect.DeepEqual(meta, whole) {
			t.Fatalf("OpenSnapshot read %+v, LoadSnapshot %+v", meta, whole)
		}
	})
}

// Any bytes in the log file: scanning must not panic, and must either fail
// with ErrCorrupt or find a contiguous run of entries. Scanning just the
// valid prefix must find exactly the same, which is what lets the store cut
// a torn tail and reopen to the same log.
func FuzzScanLog(f *testing.F) {
	valid := filepath.Join(f.TempDir(), "seed")
	s, err := OpenFileLogStore(valid)
	if err != nil {
		f.Fatal(err)
	}
	if err := s.Append(entries(1, 3, 1)); err != nil {
		f.Fatal(err)
	}
	if err := s.Compact(1); err != nil {
		f.Fatal(err)
	}
	s.Close()
	seed, err := os.ReadFile(valid)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add(seed[:len(seed)-3]) // torn tail
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		offsets, first, next, n, err := scanLog(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("scan error %v is not ErrCorrupt", err)
			}
			return
		}
		if n < 0 || n > int64(len(data)) {
			t.Fatalf("valid prefix %d bytes of %d", n, len(data))
		}
		if uint64(len(offsets)) != next-first {
			t.Fatalf("%d offsets for entries %d up to %d", len(offsets), first, next)
		}
		for i := 1; i < len(offsets); i++ {
			if offsets[i] <= offsets[i-1] {
				t.Fatalf("offsets go backwards: %v", offsets)
			}
		}
		o2, f2, n2, v2, err := scanLog(bytes.NewReader(data[:n]), n)
		if err != nil || !reflect.DeepEqual(o2, offsets) || f2 != first || n2 != next || v2 != n {
			t.Fatalf("rescanning the valid prefix differs: err %v", err)
		}
	})
}

// Reopening a log whose tail was cut must load the same entries and accept
// the next append: the file-level half of FuzzScanLog.
func TestOpenLogAfterTornTailAcceptsAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 4, 1)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-1], 0o644); err != nil {
		t.Fatal(err)
	}
	s = openLog(t, path)
	if got := load(t, s); !reflect.DeepEqual(got, entries(1, 3, 1)) {
		t.Fatalf("after a torn tail Load() = %v", got)
	}
	if err := s.Append([]raft.LogEntry{{Index: 4, Term: 2}}); err != nil {
		t.Fatalf("append after cutting a torn tail: %v", err)
	}
}
