package storage

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Cletches/raftkv/internal/raft"
)

// Compacting keeps the entries after the cut, and they survive a reopen
// with their original indexes. Appends continue from the end.
func TestLogCompactKeepsSuffix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 10, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(6); err != nil {
		t.Fatal(err)
	}
	if got, want := load(t, s), entries(7, 10, 1); !reflect.DeepEqual(got, want) {
		t.Fatalf("after Compact(6) Load() = %v, want %v", got, want)
	}
	if err := s.Append(entries(11, 12, 2)); err != nil {
		t.Fatal(err)
	}
	s.Close()

	s = openLog(t, path)
	want := append(entries(7, 10, 1), entries(11, 12, 2)...)
	if got := load(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("after reopen Load() = %v, want %v", got, want)
	}
	if err := s.Append(entries(14, 14, 2)); err == nil {
		t.Fatal("Append accepted a gap after reopening a compacted log")
	}
	// Truncating inside what is left works; before it, it can't.
	if err := s.TruncateFrom(9); err != nil {
		t.Fatal(err)
	}
	if got := load(t, s); !reflect.DeepEqual(got, entries(7, 8, 1)) {
		t.Fatalf("after TruncateFrom(9) Load() = %v", got)
	}
	if err := s.TruncateFrom(3); err == nil {
		t.Fatal("TruncateFrom accepted an index that was compacted away")
	}
}

// Compacting through the end, or past it, empties the log; the next
// Append must start right after the cut. Compacting below the first entry
// changes nothing.
func TestLogCompactEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 5, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(20); err != nil {
		t.Fatal(err)
	}
	if got := load(t, s); len(got) != 0 {
		t.Fatalf("after Compact(20) Load() = %v, want empty", got)
	}
	if err := s.Append(entries(6, 6, 1)); err == nil {
		t.Fatal("Append accepted index 6 after compacting through 20")
	}
	if err := s.Append(entries(21, 22, 3)); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(5); err != nil { // below the first entry
		t.Fatal(err)
	}
	if got := load(t, s); !reflect.DeepEqual(got, entries(21, 22, 3)) {
		t.Fatalf("Compact below the first entry changed the log: %v", got)
	}
	s.Close()
	if got := load(t, openLog(t, path)); !reflect.DeepEqual(got, entries(21, 22, 3)) {
		t.Fatalf("after reopen Load() = %v", got)
	}
}

// A torn write at the end of a compacted log is cut off like any other.
func TestCompactedLogRecoversFromTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 6, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Compact(3); err != nil {
		t.Fatal(err)
	}
	s.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data[:len(data)-3], 0o644); err != nil {
		t.Fatal(err)
	}
	if got := load(t, openLog(t, path)); !reflect.DeepEqual(got, entries(4, 5, 1)) {
		t.Fatalf("Load() = %v, want entries 4-5", got)
	}
}

func TestSnapshotStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snap")
	s := NewFileSnapshotStore(path)
	got, err := s.LoadSnapshot()
	if err != nil || got.Index != 0 || got.Data != nil {
		t.Fatalf("missing file: LoadSnapshot() = %+v, %v; want a zero snapshot", got, err)
	}
	for _, want := range []raft.Snapshot{
		{Index: 10, Term: 2, Data: []byte("state at 10")},
		{Index: 25, Term: 3, Data: []byte("state at 25, replacing the first")},
		{Index: 30, Term: 3}, // an empty state machine
		{Index: 40, Term: 4, Data: []byte("with members"), Membership: raft.Membership{
			{ID: "n1", Addr: "10.0.0.1:7000", Voter: true},
			{ID: "n2", Addr: "10.0.0.2:7000"},
		}},
	} {
		if err := s.SaveSnapshot(want); err != nil {
			t.Fatal(err)
		}
		got, err := NewFileSnapshotStore(path).LoadSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("LoadSnapshot() = %+v, want %+v", got, want)
		}
	}
	// Only the snapshot file is left; no temp files.
	if names, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "*")); len(names) != 1 {
		t.Fatalf("directory holds %v, want only the snapshot", names)
	}
}

func TestSnapshotStoreDetectsCorruption(t *testing.T) {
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
		"index flipped": flip(good, 7),
		"data flipped":  flip(good, len(good)-6),
		"truncated":     good[:len(good)-2],
		"empty":         {},
		"extra":         append(append([]byte(nil), good...), 0),
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := s.LoadSnapshot(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("LoadSnapshot() error = %v, want ErrCorrupt", err)
			}
		})
	}
}

// A snapshot written before membership changes (format version 1, no
// members field) still loads, with no membership.
func TestSnapshotStoreReadsVersion1(t *testing.T) {
	var buf []byte
	buf = binary.LittleEndian.AppendUint32(buf, snapMagic)
	buf = binary.LittleEndian.AppendUint16(buf, 1)
	buf = binary.LittleEndian.AppendUint64(buf, 12)
	buf = binary.LittleEndian.AppendUint64(buf, 3)
	buf = binary.LittleEndian.AppendUint64(buf, 5)
	buf = append(buf, "state"...)
	buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, crcTable))
	path := filepath.Join(t.TempDir(), "snap")
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := NewFileSnapshotStore(path).LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	want := raft.Snapshot{Index: 12, Term: 3, Data: []byte("state")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("LoadSnapshot() = %+v, want %+v", got, want)
	}
}
