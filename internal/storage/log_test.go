package storage

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Cletches/raftkv/internal/raft"
)

func entries(from, to, term uint64) []raft.LogEntry {
	var out []raft.LogEntry
	for i := from; i <= to; i++ {
		out = append(out, raft.LogEntry{Index: i, Term: term, Command: []byte{byte(i), byte(term)}})
	}
	return out
}

func openLog(t *testing.T, path string) *FileLogStore {
	t.Helper()
	s, err := OpenFileLogStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func load(t *testing.T, s *FileLogStore) []raft.LogEntry {
	t.Helper()
	got, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestLogAppendAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)

	want := entries(1, 3, 1)
	want = append(want, raft.LogEntry{Index: 4, Term: 2}) // empty command, like a no-op
	want = append(want, raft.LogEntry{Index: 5, Term: 2, Type: raft.EntryConfig, Command: []byte("members")})
	if err := s.Append(want[:3]); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(want[3:]); err != nil {
		t.Fatal(err)
	}
	if got := load(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("Load() = %v, want %v", got, want)
	}
	s.Close()

	if got := load(t, openLog(t, path)); !reflect.DeepEqual(got, want) {
		t.Fatalf("after reopen Load() = %v, want %v", got, want)
	}
}

// A term with the top bit set would read back as a configuration entry.
func TestLogRejectsHugeTerm(t *testing.T) {
	s := openLog(t, filepath.Join(t.TempDir(), "log"))
	if err := s.Append([]raft.LogEntry{{Index: 1, Term: 1 << 63}}); err == nil {
		t.Fatal("Append accepted a term of 2^63")
	}
	if err := s.Append([]raft.LogEntry{{Index: 1, Term: 1, Type: 7}}); err == nil {
		t.Fatal("Append accepted an unknown entry type")
	}
}

func TestLogRejectsGaps(t *testing.T) {
	s := openLog(t, filepath.Join(t.TempDir(), "log"))
	if err := s.Append(entries(2, 2, 1)); err == nil {
		t.Fatal("Append accepted index 2 on an empty log")
	}
	if err := s.Append(entries(1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(entries(3, 3, 1)); err == nil {
		t.Fatal("Append accepted index 3 after index 1")
	}
}

func TestLogTruncateFrom(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 5, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.TruncateFrom(3); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(entries(3, 4, 2)); err != nil {
		t.Fatal(err)
	}
	want := append(entries(1, 2, 1), entries(3, 4, 2)...)
	if got := load(t, s); !reflect.DeepEqual(got, want) {
		t.Fatalf("Load() = %v, want %v", got, want)
	}
	if err := s.TruncateFrom(10); err != nil {
		t.Fatalf("TruncateFrom past the end: %v", err)
	}
	s.Close()
	if got := load(t, openLog(t, path)); !reflect.DeepEqual(got, want) {
		t.Fatalf("after reopen Load() = %v, want %v", got, want)
	}
}

func TestLogRecoversFromTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	s := openLog(t, path)
	if err := s.Append(entries(1, 3, 1)); err != nil {
		t.Fatal(err)
	}
	s.Close()
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	recLen := len(full) / 3

	cases := map[string][]byte{
		"half a record":     full[:2*recLen+recLen/2],
		"half a header":     full[:2*recLen+3],
		"bad crc in last":   flip(full, len(full)-1),
		"garbage after end": append(append([]byte(nil), full[:2*recLen]...), 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			s := openLog(t, path)
			want := entries(1, 2, 1)
			if got := load(t, s); !reflect.DeepEqual(got, want) {
				t.Fatalf("Load() = %v, want the first two entries", got)
			}
			// The torn bytes are gone, so the next append lands cleanly.
			if err := s.Append(entries(3, 3, 2)); err != nil {
				t.Fatal(err)
			}
			s.Close()
			if got := load(t, openLog(t, path)); len(got) != 3 || got[2].Term != 2 {
				t.Fatalf("after append and reopen: %v", got)
			}
		})
	}
}

func TestLogRejectsOutOfOrderRecords(t *testing.T) {
	dir := t.TempDir()
	a := openLog(t, filepath.Join(dir, "a"))
	if err := a.Append(entries(1, 2, 1)); err != nil {
		t.Fatal(err)
	}
	a.Close()
	data, err := os.ReadFile(filepath.Join(dir, "a"))
	if err != nil {
		t.Fatal(err)
	}
	half := len(data) / 2
	swapped := append(append([]byte(nil), data[half:]...), data[:half]...)
	path := filepath.Join(dir, "b")
	if err := os.WriteFile(path, swapped, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFileLogStore(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("OpenFileLogStore error = %v, want ErrCorrupt", err)
	}
}

func flip(b []byte, i int) []byte {
	out := append([]byte(nil), b...)
	out[i] ^= 0xFF
	return out
}
