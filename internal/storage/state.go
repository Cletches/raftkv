// Package storage holds raftkv's on-disk formats: the state file (current
// term and vote), the log file, and the snapshot file.
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

// State file layout, little endian:
//
//	magic   uint32  "RKVS"
//	version uint16  1
//	term    uint64
//	voteLen uint16
//	vote    [voteLen]byte
//	crc     uint32  CRC32 (Castagnoli) of every byte before it
const (
	stateMagic   uint32 = 0x53564B52 // "RKVS"
	stateVersion uint16 = 1
	stateHeader         = 4 + 2 + 8 + 2
	maxVoteLen          = 1 << 10
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means a state, log or snapshot file exists but fails its
// checksum or format check. The node must not start on a corrupt file:
// guessing a term, a vote or the data could break Raft's safety rules.
var ErrCorrupt = errors.New("storage: corrupt file")

// FileStateStore keeps the term and vote in one small file. Each save writes
// a temp file, fsyncs it, renames it over the old file, then fsyncs the
// directory, so a crash leaves either the old state or the new one.
type FileStateStore struct {
	mu   sync.Mutex
	path string
}

// NewFileStateStore returns a store that keeps its file at path. The
// directory must exist.
func NewFileStateStore(path string) *FileStateStore {
	return &FileStateStore{path: path}
}

// LoadState reads the term and vote. A missing file means a fresh node:
// term 0 and no vote.
func (s *FileStateStore) LoadState() (uint64, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("storage: read state: %w", err)
	}
	return decodeState(data)
}

// SaveState durably replaces the term and vote.
func (s *FileStateStore) SaveState(term uint64, votedFor string) error {
	if len(votedFor) > maxVoteLen {
		return fmt.Errorf("storage: vote id is %d bytes, max %d", len(votedFor), maxVoteLen)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeFileAtomic(s.path, encodeState(term, votedFor))
}

// writeFileAtomic replaces the file at path with data: it writes a temp
// file in the same directory, fsyncs it, renames it over path, then fsyncs
// the directory. A crash leaves either the old file or the new one.
func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("storage: create temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("storage: write temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("storage: fsync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("storage: close temp: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("storage: rename: %w", err)
	}
	return syncDir(dir)
}

func encodeState(term uint64, votedFor string) []byte {
	buf := make([]byte, stateHeader+len(votedFor)+4)
	binary.LittleEndian.PutUint32(buf[0:], stateMagic)
	binary.LittleEndian.PutUint16(buf[4:], stateVersion)
	binary.LittleEndian.PutUint64(buf[6:], term)
	binary.LittleEndian.PutUint16(buf[14:], uint16(len(votedFor)))
	copy(buf[stateHeader:], votedFor)
	end := stateHeader + len(votedFor)
	binary.LittleEndian.PutUint32(buf[end:], crc32.Checksum(buf[:end], crcTable))
	return buf
}

func decodeState(data []byte) (uint64, string, error) {
	if len(data) < stateHeader+4 {
		return 0, "", fmt.Errorf("%w: %d bytes is too short", ErrCorrupt, len(data))
	}
	if binary.LittleEndian.Uint32(data[0:]) != stateMagic {
		return 0, "", fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	if v := binary.LittleEndian.Uint16(data[4:]); v != stateVersion {
		return 0, "", fmt.Errorf("%w: unknown version %d", ErrCorrupt, v)
	}
	voteLen := int(binary.LittleEndian.Uint16(data[14:]))
	end := stateHeader + voteLen
	if len(data) != end+4 {
		return 0, "", fmt.Errorf("%w: length mismatch", ErrCorrupt)
	}
	if crc32.Checksum(data[:end], crcTable) != binary.LittleEndian.Uint32(data[end:]) {
		return 0, "", fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	term := binary.LittleEndian.Uint64(data[6:])
	return term, string(data[stateHeader:end]), nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("storage: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("storage: fsync dir: %w", err)
	}
	return nil
}

// MemStateStore keeps the term and vote in memory. It is for tests: it
// survives a simulated restart (a new Node with the same store) but not a
// real process crash.
type MemStateStore struct {
	mu       sync.Mutex
	term     uint64
	votedFor string
	saves    int
}

// LoadState returns the stored term and vote.
func (m *MemStateStore) LoadState() (uint64, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.term, m.votedFor, nil
}

// SaveState replaces the stored term and vote.
func (m *MemStateStore) SaveState(term uint64, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.term, m.votedFor = term, votedFor
	m.saves++
	return nil
}

// Saves reports how many times SaveState was called.
func (m *MemStateStore) Saves() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saves
}
