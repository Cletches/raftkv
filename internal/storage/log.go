package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/Cletches/raftkv/internal/raft"
)

// Log file layout: a sequence of records, each
//
//	length  uint32  bytes in the body
//	crc     uint32  CRC32 (Castagnoli) of the body
//	body:
//	  index uint64
//	  term  uint64  the top bit marks a configuration entry
//	  cmd   [length-16]byte
//
// Logs written before membership changes existed never set the top bit
// of the term, so they load unchanged as normal entries. Terms never come
// near 2^63.
//
// Records are only ever appended. A conflict truncates the file at the
// start of the first conflicting record. On open, the first record that is
// short or fails its checksum is treated as a torn write from a crash: it
// and everything after it are cut off.
//
// The first record is entry 1 until a snapshot compacts the log. Compact
// writes the surviving records to a new file and renames it over the old
// one, so after a crash the file holds either the old log or the new one.
// Logs written before compaction existed load unchanged.
const (
	configBit     = uint64(1) << 63
	recordHeader  = 8
	recordBodyMin = 16
	maxRecordBody = 64 << 20
)

// FileLogStore keeps the Raft log in one append-only file. Every Append and
// TruncateFrom is fsynced before it returns.
type FileLogStore struct {
	mu      sync.Mutex
	path    string
	f       *os.File
	offsets []int64 // offsets[i] is where entry first+i starts
	size    int64
	first   uint64 // index of the first stored entry (next, if none)
	next    uint64 // index the next appended entry must have
}

var _ raft.LogStore = (*FileLogStore)(nil)

// OpenFileLogStore opens or creates the log file at path and recovers from
// a torn tail if there is one.
func OpenFileLogStore(path string) (*FileLogStore, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open log: %w", err)
	}
	s := &FileLogStore{path: path, f: f, first: 1, next: 1}
	if err := s.scan(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

// scan walks the file, records each entry's offset, and cuts a torn tail.
func (s *FileLogStore) scan() error {
	info, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("storage: stat log: %w", err)
	}
	offsets, first, next, valid, err := scanLog(s.f, info.Size())
	if err != nil {
		return err
	}
	s.offsets, s.first, s.next, s.size = offsets, first, next, valid
	if info.Size() > valid {
		if err := s.f.Truncate(valid); err != nil {
			return fmt.Errorf("storage: cut torn tail: %w", err)
		}
		if err := s.f.Sync(); err != nil {
			return fmt.Errorf("storage: fsync log: %w", err)
		}
	}
	return nil
}

// scanLog walks the records in the first size bytes of r. It returns where
// each entry starts, the index of the first entry and the index the next
// one must have (both 1 for an empty log), and the length of the valid
// prefix. The first record that is short or fails its checksum ends the
// valid prefix: it is a torn write. A record whose index breaks the
// sequence is corruption, not a torn write, and fails with ErrCorrupt.
func scanLog(r io.ReaderAt, size int64) (offsets []int64, first, next uint64, valid int64, err error) {
	first, next = 1, 1
	var off int64
	hdr := make([]byte, recordHeader)
	for off+recordHeader <= size {
		if _, err := r.ReadAt(hdr, off); err != nil {
			break
		}
		length := binary.LittleEndian.Uint32(hdr[0:])
		if length < recordBodyMin || length > maxRecordBody || int64(length) > size-off-recordHeader {
			break
		}
		body := make([]byte, length)
		if _, err := r.ReadAt(body, off+recordHeader); err != nil {
			break
		}
		if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
			break
		}
		idx := binary.LittleEndian.Uint64(body[0:])
		if len(offsets) == 0 && idx >= 1 {
			// A compacted log starts wherever its first record says.
			first, next = idx, idx
		}
		if idx != next {
			return nil, 0, 0, 0, fmt.Errorf("%w: log record at offset %d has index %d, want %d", ErrCorrupt, off, idx, next)
		}
		offsets = append(offsets, off)
		next++
		off += recordHeader + int64(length)
	}
	return offsets, first, next, off, nil
}

// Load returns every stored entry, in index order.
func (s *FileLogStore) Load() ([]raft.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]raft.LogEntry, 0, len(s.offsets))
	r := io.NewSectionReader(s.f, 0, s.size)
	hdr := make([]byte, recordHeader)
	for range s.offsets {
		if _, err := io.ReadFull(r, hdr); err != nil {
			return nil, fmt.Errorf("storage: read log: %w", err)
		}
		body := make([]byte, binary.LittleEndian.Uint32(hdr[0:]))
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, fmt.Errorf("storage: read log: %w", err)
		}
		term := binary.LittleEndian.Uint64(body[8:])
		e := raft.LogEntry{
			Index: binary.LittleEndian.Uint64(body[0:]),
			Term:  term &^ configBit,
		}
		if term&configBit != 0 {
			e.Type = raft.EntryConfig
		}
		if len(body) > recordBodyMin {
			e.Command = body[recordBodyMin:]
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// Append writes entries to the end of the log and fsyncs. Their indexes
// must continue the log with no gap.
func (s *FileLogStore) Append(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	var buf []byte
	offsets := make([]int64, 0, len(entries))
	off := s.size
	next := s.next
	for _, e := range entries {
		if e.Index != next {
			return fmt.Errorf("storage: append index %d, want %d", e.Index, next)
		}
		term := e.Term
		switch {
		case term&configBit != 0:
			return fmt.Errorf("storage: entry %d has term %d, too large to store", e.Index, e.Term)
		case e.Type == raft.EntryConfig:
			term |= configBit
		case e.Type != raft.EntryNormal:
			return fmt.Errorf("storage: entry %d has unknown type %d", e.Index, e.Type)
		}
		bodyLen := recordBodyMin + len(e.Command)
		if bodyLen > maxRecordBody {
			return fmt.Errorf("storage: entry %d is %d bytes, max %d", e.Index, bodyLen, maxRecordBody)
		}
		rec := make([]byte, recordHeader+bodyLen)
		body := rec[recordHeader:]
		binary.LittleEndian.PutUint64(body[0:], e.Index)
		binary.LittleEndian.PutUint64(body[8:], term)
		copy(body[recordBodyMin:], e.Command)
		binary.LittleEndian.PutUint32(rec[0:], uint32(bodyLen))
		binary.LittleEndian.PutUint32(rec[4:], crc32.Checksum(body, crcTable))
		buf = append(buf, rec...)
		offsets = append(offsets, off)
		off += int64(len(rec))
		next++
	}
	if _, err := s.f.WriteAt(buf, s.size); err != nil {
		return fmt.Errorf("storage: write log: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("storage: fsync log: %w", err)
	}
	s.offsets = append(s.offsets, offsets...)
	s.size = off
	s.next = next
	return nil
}

// TruncateFrom deletes the entry at index and every entry after it, then
// fsyncs. Truncating past the end is a no-op. Entries already compacted
// away can't be truncated.
func (s *FileLogStore) TruncateFrom(index uint64) error {
	if index == 0 {
		return errors.New("storage: cannot truncate the sentinel entry")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= s.next {
		return nil
	}
	if index < s.first {
		return fmt.Errorf("storage: truncate from %d, but the log was compacted through %d", index, s.first-1)
	}
	off := s.offsets[index-s.first]
	if err := s.f.Truncate(off); err != nil {
		return fmt.Errorf("storage: truncate log: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("storage: fsync log: %w", err)
	}
	s.offsets = s.offsets[:index-s.first]
	s.size = off
	s.next = index
	return nil
}

// Compact deletes every entry with an index at or below through. If that
// leaves entries, they are copied to a new file that is fsynced and renamed
// over the old one. If it leaves none, the file is emptied and the next
// Append starts at through+1. That position lives only in memory: a
// reopened empty log starts at 1 again until Compact is called (see
// raft.LogStore).
func (s *FileLogStore) Compact(through uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case through < s.first:
		return nil // nothing stored at or below through
	case through >= s.next-1:
		// Every entry goes.
		if len(s.offsets) > 0 {
			if err := s.f.Truncate(0); err != nil {
				return fmt.Errorf("storage: compact log: %w", err)
			}
			if err := s.f.Sync(); err != nil {
				return fmt.Errorf("storage: fsync log: %w", err)
			}
		}
		s.offsets, s.size = nil, 0
		s.next = max(s.next, through+1)
		s.first = s.next
		return nil
	}

	// Keep the entries after through: copy them to a new file.
	start := s.offsets[through+1-s.first]
	tail := make([]byte, s.size-start)
	if _, err := s.f.ReadAt(tail, start); err != nil {
		return fmt.Errorf("storage: read log for compaction: %w", err)
	}
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("storage: create temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename
	if _, err := tmp.Write(tail); err != nil {
		tmp.Close()
		return fmt.Errorf("storage: write compacted log: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("storage: fsync compacted log: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		tmp.Close()
		return fmt.Errorf("storage: rename compacted log: %w", err)
	}
	if err := syncDir(dir); err != nil {
		tmp.Close()
		return err
	}
	// The renamed file is the log now. Keep using the handle we wrote it
	// with; the old file is gone once its handle closes.
	s.f.Close()
	s.f = tmp
	kept := s.offsets[through+1-s.first:]
	offsets := make([]int64, len(kept))
	for i, off := range kept {
		offsets[i] = off - start
	}
	s.offsets = offsets
	s.size -= start
	s.first = through + 1
	return nil
}

// Close closes the file.
func (s *FileLogStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}
