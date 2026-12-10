package storage

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Cletches/raftkv/internal/raft"
)

// writeInPieces stores snap through CreateSnapshot, n bytes at a time.
func writeInPieces(t *testing.T, s *FileSnapshotStore, snap raft.Snapshot, n int) {
	t.Helper()
	w, err := s.CreateSnapshot(snap, uint64(len(snap.Data)))
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(snap.Data); off += n {
		if _, err := w.Write(snap.Data[off:min(off+n, len(snap.Data))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Commit(); err != nil {
		t.Fatal(err)
	}
}

// readAll reads the stored snapshot back through OpenSnapshot.
func readAll(t *testing.T, s *FileSnapshotStore) raft.Snapshot {
	t.Helper()
	meta, r, err := s.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if meta.Data != nil {
		t.Fatalf("OpenSnapshot returned data %q with the metadata", meta.Data)
	}
	data, err := io.ReadAll(io.NewSectionReader(r, 0, int64(r.Size())))
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > 0 {
		meta.Data = data
	}
	return meta
}

// A snapshot written in pieces loads the same as one saved whole, and a
// snapshot saved whole reads back the same in pieces.
func TestSnapshotStreamRoundTrip(t *testing.T) {
	members := raft.Membership{{ID: "n1", Addr: "10.0.0.1:7000", Voter: true}, {ID: "n2", Addr: "10.0.0.2:7000"}}
	for _, want := range []raft.Snapshot{
		{Index: 10, Term: 2, Data: []byte("state at 10, in pieces")},
		{Index: 30, Term: 3}, // empty
		{Index: 40, Term: 4, Data: []byte("with members"), Membership: members},
	} {
		path := filepath.Join(t.TempDir(), "snap")
		s := NewFileSnapshotStore(path)
		writeInPieces(t, s, want, 5)
		got, err := NewFileSnapshotStore(path).LoadSnapshot()
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("LoadSnapshot() = %+v, %v; want %+v", got, err, want)
		}
		if got := readAll(t, s); !reflect.DeepEqual(got, want) {
			t.Fatalf("OpenSnapshot() read %+v, want %+v", got, want)
		}
		if err := s.SaveSnapshot(want); err != nil {
			t.Fatal(err)
		}
		if got := readAll(t, s); !reflect.DeepEqual(got, want) {
			t.Fatalf("after SaveSnapshot, OpenSnapshot() read %+v, want %+v", got, want)
		}
		if names, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "*")); len(names) != 1 {
			t.Fatalf("directory holds %v, want only the snapshot", names)
		}
	}
}

// Until Commit, the stored snapshot is the old one: after an Abort, after
// a crash (a writer never committed), and when the size is wrong.
func TestSnapshotStreamKeepsOldUntilCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap")
	s := NewFileSnapshotStore(path)
	old := raft.Snapshot{Index: 5, Term: 1, Data: []byte("old")}
	if err := s.SaveSnapshot(old); err != nil {
		t.Fatal(err)
	}
	stillOld := func(when string) {
		t.Helper()
		got, err := NewFileSnapshotStore(path).LoadSnapshot()
		if err != nil || !reflect.DeepEqual(got, old) {
			t.Fatalf("%s: LoadSnapshot() = %+v, %v; want the old snapshot", when, got, err)
		}
	}
	next := raft.Snapshot{Index: 9, Term: 2}

	w, err := s.CreateSnapshot(next, 10)
	if err != nil {
		t.Fatal(err)
	}
	w.Write([]byte("half "))
	stillOld("while writing")
	w.Abort()
	stillOld("after Abort")
	if _, err := os.Stat(path + ".incoming"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Abort left the partial file: %v", err)
	}

	// A crash mid-write: the partial file stays, and the next
	// CreateSnapshot starts it over.
	w, _ = s.CreateSnapshot(next, 10)
	w.Write([]byte("half "))
	stillOld("after a crash mid-write")

	w, _ = s.CreateSnapshot(next, 10)
	w.Write([]byte("short"))
	if err := w.Commit(); err == nil {
		t.Fatal("Commit of 5 of 10 bytes succeeded")
	}
	stillOld("after a short Commit")

	w, _ = s.CreateSnapshot(next, 4)
	if _, err := w.Write([]byte("too long")); err == nil {
		t.Fatal("writing past the size succeeded")
	}
	w.Abort()
	stillOld("after writing too much")
}

// OpenSnapshot checks the checksum before handing out any data.
func TestOpenSnapshotDetectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap")
	s := NewFileSnapshotStore(path)
	if err := s.SaveSnapshot(raft.Snapshot{Index: 7, Term: 2, Data: []byte("some state")}); err != nil {
		t.Fatal(err)
	}
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"data flipped": flip(good, len(good)-6),
		"truncated":    good[:len(good)-2],
		"empty":        {},
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, r, err := s.OpenSnapshot(); !errors.Is(err, ErrCorrupt) || r != nil {
				t.Fatalf("OpenSnapshot() = %v, %v; want ErrCorrupt and no reader", r, err)
			}
		})
	}
	os.Remove(path)
	if meta, r, err := s.OpenSnapshot(); err != nil || r != nil || meta.Index != 0 {
		t.Fatalf("no file: OpenSnapshot() = %+v, %v, %v; want nothing", meta, r, err)
	}
}
