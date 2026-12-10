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
//	magic   uint32  "RKVP"
//	version uint16  1
//	index   uint64  last log entry the snapshot covers
//	term    uint64  that entry's term
//	dataLen uint64
//	data    [dataLen]byte
//	crc     uint32  CRC32 (Castagnoli) of every byte before it
const (
	snapMagic   uint32 = 0x50564B52 // "RKVP"
	snapVersion uint16 = 1
	snapHeader         = 4 + 2 + 8 + 8 + 8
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
	buf := make([]byte, snapHeader+len(snap.Data)+4)
	binary.LittleEndian.PutUint32(buf[0:], snapMagic)
	binary.LittleEndian.PutUint16(buf[4:], snapVersion)
	binary.LittleEndian.PutUint64(buf[6:], snap.Index)
	binary.LittleEndian.PutUint64(buf[14:], snap.Term)
	binary.LittleEndian.PutUint64(buf[22:], uint64(len(snap.Data)))
	copy(buf[snapHeader:], snap.Data)
	end := snapHeader + len(snap.Data)
	binary.LittleEndian.PutUint32(buf[end:], crc32.Checksum(buf[:end], crcTable))
	return buf
}

func decodeSnapshot(data []byte) (raft.Snapshot, error) {
	if len(data) < snapHeader+4 {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot is %d bytes, too short", ErrCorrupt, len(data))
	}
	if binary.LittleEndian.Uint32(data[0:]) != snapMagic {
		return raft.Snapshot{}, fmt.Errorf("%w: bad snapshot magic", ErrCorrupt)
	}
	if v := binary.LittleEndian.Uint16(data[4:]); v != snapVersion {
		return raft.Snapshot{}, fmt.Errorf("%w: unknown snapshot version %d", ErrCorrupt, v)
	}
	dataLen := binary.LittleEndian.Uint64(data[22:])
	if dataLen != uint64(len(data)-snapHeader-4) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot length mismatch", ErrCorrupt)
	}
	end := snapHeader + int(dataLen)
	if crc32.Checksum(data[:end], crcTable) != binary.LittleEndian.Uint32(data[end:]) {
		return raft.Snapshot{}, fmt.Errorf("%w: snapshot checksum mismatch", ErrCorrupt)
	}
	snap := raft.Snapshot{
		Index: binary.LittleEndian.Uint64(data[6:]),
		Term:  binary.LittleEndian.Uint64(data[14:]),
	}
	if dataLen > 0 {
		snap.Data = data[snapHeader:end]
	}
	return snap, nil
}
