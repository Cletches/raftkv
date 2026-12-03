package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFileStateStoreMissingFileIsFresh(t *testing.T) {
	s := NewFileStateStore(filepath.Join(t.TempDir(), "state"))
	term, vote, err := s.LoadState()
	if err != nil || term != 0 || vote != "" {
		t.Fatalf("LoadState() = %d, %q, %v; want 0, \"\", nil", term, vote, err)
	}
}

func TestFileStateStoreRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	s := NewFileStateStore(path)

	cases := []struct {
		term uint64
		vote string
	}{
		{1, "n1"},
		{7, ""},
		{1 << 40, "node-with-a-longer-name"},
	}
	for _, c := range cases {
		if err := s.SaveState(c.term, c.vote); err != nil {
			t.Fatalf("SaveState(%d, %q): %v", c.term, c.vote, err)
		}
		// A new store on the same path stands in for a restarted process.
		term, vote, err := NewFileStateStore(path).LoadState()
		if err != nil || term != c.term || vote != c.vote {
			t.Fatalf("after save(%d, %q): LoadState() = %d, %q, %v", c.term, c.vote, term, vote, err)
		}
	}

	// No temp files are left behind.
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("directory has %d entries, want only the state file", len(entries))
	}
}

func TestFileStateStoreDetectsCorruption(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state")
	s := NewFileStateStore(path)
	if err := s.SaveState(5, "n3"); err != nil {
		t.Fatal(err)
	}
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	flipped := append([]byte(nil), good...)
	flipped[8] ^= 0xFF // inside the term

	for name, data := range map[string][]byte{
		"bit flip":  flipped,
		"truncated": good[:len(good)-2],
		"empty":     {},
		"extra":     append(append([]byte(nil), good...), 0),
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s.LoadState(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("LoadState() error = %v, want ErrCorrupt", err)
			}
		})
	}
}
