package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sync"

	"github.com/Cletches/raftkv/internal/raft"
)

// Snapshot file layout, little endian:
//
//	magic      uint32  "RKVP"
//	version    uint16  2
//	index      uint64  last log entry the snapshot covers
//	term       uint64  that entry's term
//	membersLen uint32  (version 2 only)
//	members    [membersLen]byte  raft.EncodeMembership (version 2 only)
//	dataLen    uint64
//	data       [dataLen]byte
//	crc        uint32  CRC32 (Castagnoli) of every byte before it
//
// Version 1, written before membership changes existed, has no members
// field. It still loads, with no membership.
const (
	snapMagic   uint32 = 0x50564B52 // "RKVP"
	snapVersion uint16 = 2
)

// FileSnapshotStore keeps the latest snapshot in one file, replaced
// atomically on every save (see writeFileAtomic).
type FileSnapshotStore struct {
	mu   sync.Mutex
	path string
}

var _ raft.SnapshotStore = (*FileSnapshotStore)(nil)

// NewFileSnapshotStore returns a store that keeps its file at path. The
// directory must exist.
func NewFileSnapshotStore(path string) *FileSnapshotStore {
	return &FileSnapshotStore{path: path}
}

// LoadSnapshot reads the snapshot. A missing file means there is none.
func (s *FileSnapshotStore) LoadSnapshot() (raft.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return raft.Snapshot{}, nil
	}
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("storage: read snapshot: %w", err)
	}
	return decodeSnapshot(data)
}

// SaveSnapshot durably replaces the snapshot.
func (s *FileSnapshotStore) SaveSnapshot(snap raft.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeFileAtomic(s.path, encodeSnapshot(snap))
}

func encodeSnapshot(snap raft.Snapshot) []byte {
	var members []byte
	if len(snap.Membership) > 0 {
		members = raft.EncodeMembership(snap.Membership)
	}
	buf := make([]byte, 0, 4+2+8+8+4+len(members)+8+len(snap.Data)+4)
	buf = binary.LittleEndian.AppendUint32(buf, snapMagic)
	buf = binary.LittleEndian.AppendUint16(buf, snapVersion)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Index)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Term)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(members)))
	buf = append(buf, members...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(snap.Data)))
	buf = append(buf, snap.Data...)
	return binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, crcTable))
}

func decodeSnapshot(data []byte) (raft.Snapshot, error) {
	corrupt := func(format string, args ...any) (raft.Snapshot, error) {
		return raft.Snapshot{}, fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
	}
	const fixed = 4 + 2 + 8 + 8 // magic, version, index, term
	if len(data) < fixed+8+4 {
		return corrupt("snapshot is %d bytes, too short", len(data))
	}
	if binary.LittleEndian.Uint32(data[0:]) != snapMagic {
		return corrupt("bad snapshot magic")
	}
	// Check the whole file before trusting any length in it.
	body := data[:len(data)-4]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(data[len(data)-4:]) {
		return corrupt("snapshot checksum mismatch")
	}
	snap := raft.Snapshot{
		Index: binary.LittleEndian.Uint64(data[6:]),
		Term:  binary.LittleEndian.Uint64(data[14:]),
	}
	rest := body[fixed:]
	switch v := binary.LittleEndian.Uint16(data[4:]); v {
	case 1:
	case 2:
		if len(rest) < 4 {
			return corrupt("snapshot too short for its membership length")
		}
		n := uint64(binary.LittleEndian.Uint32(rest))
		rest = rest[4:]
		if n > uint64(len(rest)) {
			return corrupt("snapshot membership length %d is past the end", n)
		}
		if n > 0 {
			m, err := raft.DecodeMembership(rest[:n])
			if err != nil {
				return corrupt("snapshot membership: %v", err)
			}
			if len(m) > 0 {
				snap.Membership = m
			}
		}
		rest = rest[n:]
	default:
		return corrupt("unknown snapshot version %d", v)
	}
	if len(rest) < 8 || binary.LittleEndian.Uint64(rest) != uint64(len(rest)-8) {
		return corrupt("snapshot length mismatch")
	}
	if len(rest) > 8 {
		snap.Data = rest[8:]
	}
	return snap, nil
}
