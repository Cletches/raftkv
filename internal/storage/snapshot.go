package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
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

var (
	_ raft.SnapshotStore    = (*FileSnapshotStore)(nil)
	_ raft.SnapshotStreamer = (*FileSnapshotStore)(nil)
)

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
	buf := encodeSnapshotHeader(snap, uint64(len(snap.Data)), len(snap.Data)+4)
	buf = append(buf, snap.Data...)
	return binary.LittleEndian.AppendUint32(buf, crc32.Checksum(buf, crcTable))
}

// encodeSnapshotHeader encodes everything before the data, for data of
// size bytes, with room for extra more bytes.
func encodeSnapshotHeader(snap raft.Snapshot, size uint64, extra int) []byte {
	var members []byte
	if len(snap.Membership) > 0 {
		members = raft.EncodeMembership(snap.Membership)
	}
	buf := make([]byte, 0, 4+2+8+8+4+len(members)+8+extra)
	buf = binary.LittleEndian.AppendUint32(buf, snapMagic)
	buf = binary.LittleEndian.AppendUint16(buf, snapVersion)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Index)
	buf = binary.LittleEndian.AppendUint64(buf, snap.Term)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(members)))
	buf = append(buf, members...)
	return binary.LittleEndian.AppendUint64(buf, size)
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

// incomingPath is where CreateSnapshot writes until Commit renames it
// over the snapshot. A crash leaves at most this one file behind; the
// next CreateSnapshot truncates it.
func (s *FileSnapshotStore) incomingPath() string { return s.path + ".incoming" }

// OpenSnapshot implements raft.SnapshotStreamer. It checks the whole
// file's checksum first, reading it in pieces, so a corrupt snapshot is
// never sent to another node.
func (s *FileSnapshotStore) OpenSnapshot() (raft.Snapshot, raft.SnapshotReader, error) {
	s.mu.Lock()
	f, err := os.Open(s.path)
	s.mu.Unlock()
	if errors.Is(err, os.ErrNotExist) {
		return raft.Snapshot{}, nil, nil
	}
	if err != nil {
		return raft.Snapshot{}, nil, fmt.Errorf("storage: open snapshot: %w", err)
	}
	snap, dataOff, dataLen, err := checkSnapshotFile(f)
	if err != nil {
		f.Close()
		return raft.Snapshot{}, nil, err
	}
	return snap, &snapshotReader{SectionReader: io.NewSectionReader(f, dataOff, int64(dataLen)), f: f}, nil
}

// checkSnapshotFile verifies f's checksum and returns its snapshot's
// metadata and where its data lies.
func checkSnapshotFile(f *os.File) (snap raft.Snapshot, dataOff int64, dataLen uint64, err error) {
	corrupt := func(format string, args ...any) (raft.Snapshot, int64, uint64, error) {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
	}
	info, err := f.Stat()
	if err != nil {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("storage: stat snapshot: %w", err)
	}
	size := info.Size()
	const fixed = 4 + 2 + 8 + 8 // magic, version, index, term
	if size < fixed+8+4 {
		return corrupt("snapshot is %d bytes, too short", size)
	}
	h := crc32.New(crcTable)
	if _, err := io.Copy(h, io.NewSectionReader(f, 0, size-4)); err != nil {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("storage: read snapshot: %w", err)
	}
	var tail [4]byte
	if _, err := f.ReadAt(tail[:], size-4); err != nil {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("storage: read snapshot: %w", err)
	}
	if h.Sum32() != binary.LittleEndian.Uint32(tail[:]) {
		return corrupt("snapshot checksum mismatch")
	}
	// The checksum matched, so the header can be trusted as far as the
	// lengths in it stay inside the file. Decode the header alone: read
	// it, with an empty data section, through decodeSnapshot.
	head := make([]byte, fixed+4)
	if _, err := f.ReadAt(head, 0); err != nil {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("storage: read snapshot: %w", err)
	}
	headLen := int64(fixed)
	if binary.LittleEndian.Uint16(head[4:]) == 2 {
		headLen += 4 + int64(binary.LittleEndian.Uint32(head[fixed:]))
	}
	if headLen+8+4 > size {
		return corrupt("snapshot membership length is past the end")
	}
	head = make([]byte, headLen+8)
	if _, err := f.ReadAt(head, 0); err != nil {
		return raft.Snapshot{}, 0, 0, fmt.Errorf("storage: read snapshot: %w", err)
	}
	dataLen = binary.LittleEndian.Uint64(head[headLen:])
	if dataLen != uint64(size-headLen-8-4) {
		return corrupt("snapshot length mismatch")
	}
	// Re-encode the header as an empty snapshot so decodeSnapshot checks
	// the magic, version and membership exactly as for a whole file.
	empty := append(head[:headLen:headLen], make([]byte, 8)...)
	empty = binary.LittleEndian.AppendUint32(empty, crc32.Checksum(empty, crcTable))
	snap, err = decodeSnapshot(empty)
	if err != nil {
		return raft.Snapshot{}, 0, 0, err
	}
	return snap, headLen + 8, dataLen, nil
}

type snapshotReader struct {
	*io.SectionReader
	f *os.File
}

func (r *snapshotReader) Size() uint64 { return uint64(r.SectionReader.Size()) }
func (r *snapshotReader) Close() error { return r.f.Close() }

// CreateSnapshot implements raft.SnapshotStreamer.
func (s *FileSnapshotStore) CreateSnapshot(meta raft.Snapshot, size uint64) (raft.SnapshotWriter, error) {
	f, err := os.Create(s.incomingPath())
	if err != nil {
		return nil, fmt.Errorf("storage: create snapshot: %w", err)
	}
	w := &snapshotWriter{s: s, f: f, crc: crc32.New(crcTable), size: size}
	if _, err := w.write(encodeSnapshotHeader(meta, size, 0)); err != nil {
		w.Abort()
		return nil, err
	}
	return w, nil
}

type snapshotWriter struct {
	s       *FileSnapshotStore
	f       *os.File
	crc     hash.Hash32
	size    uint64
	written uint64 // data bytes so far
}

func (w *snapshotWriter) write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	w.crc.Write(p[:n])
	if err != nil {
		return n, fmt.Errorf("storage: write snapshot: %w", err)
	}
	return n, nil
}

func (w *snapshotWriter) Write(p []byte) (int, error) {
	if w.written+uint64(len(p)) > w.size {
		return 0, fmt.Errorf("storage: snapshot data longer than its size %d", w.size)
	}
	n, err := w.write(p)
	w.written += uint64(n)
	return n, err
}

// Commit adds the checksum, makes the file durable, and renames it over
// the snapshot.
func (w *snapshotWriter) Commit() error {
	if w.written != w.size {
		w.Abort()
		return fmt.Errorf("storage: snapshot has %d of %d bytes", w.written, w.size)
	}
	sum := binary.LittleEndian.AppendUint32(nil, w.crc.Sum32())
	if _, err := w.f.Write(sum); err != nil {
		w.Abort()
		return fmt.Errorf("storage: write snapshot: %w", err)
	}
	if err := w.f.Sync(); err != nil {
		w.Abort()
		return fmt.Errorf("storage: fsync snapshot: %w", err)
	}
	if err := w.f.Close(); err != nil {
		os.Remove(w.f.Name())
		return fmt.Errorf("storage: close snapshot: %w", err)
	}
	w.s.mu.Lock()
	defer w.s.mu.Unlock()
	if err := os.Rename(w.f.Name(), w.s.path); err != nil {
		os.Remove(w.f.Name())
		return fmt.Errorf("storage: rename snapshot: %w", err)
	}
	return syncDir(filepath.Dir(w.s.path))
}

func (w *snapshotWriter) Abort() {
	w.f.Close()
	os.Remove(w.f.Name())
}
