package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"github.com/Cletches/raftkv/internal/raft"
)

// Log file layout: a sequence of records, each
//
//	length  uint32  bytes in the body
//	crc     uint32  CRC32 (Castagnoli) of the body
//	body:
//	  index uint64
//	  term  uint64
//	  cmd   [length-16]byte
//
// Records are only ever appended. A conflict truncates the file at the
// start of the first conflicting record. On open, the first record that is
// short or fails its checksum is treated as a torn write from a crash: it
// and everything after it are cut off.
const (
	recordHeader  = 8
	recordBodyMin = 16
	maxRecordBody = 64 << 20
)

// FileLogStore keeps the Raft log in one append-only file. Every Append and
// TruncateFrom is fsynced before it returns.
type FileLogStore struct {
	mu      sync.Mutex
	f       *os.File
	offsets []int64 // offsets[i] is where entry i+1 starts
	size    int64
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
	s := &FileLogStore{f: f, next: 1}
	if err := s.scan(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}

// scan walks the file, records each entry's offset, and cuts a torn tail.
func (s *FileLogStore) scan() error {
	var off int64
	hdr := make([]byte, recordHeader)
	for {
		if _, err := s.f.ReadAt(hdr, off); err != nil {
			break // EOF or a short header: torn tail
		}
		length := binary.LittleEndian.Uint32(hdr[0:])
		if length < recordBodyMin || length > maxRecordBody {
			break
		}
		body := make([]byte, length)
		if _, err := s.f.ReadAt(body, off+recordHeader); err != nil {
			break
		}
		if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
			break
		}
		if idx := binary.LittleEndian.Uint64(body[0:]); idx != s.next {
			return fmt.Errorf("%w: log record at offset %d has index %d, want %d", ErrCorrupt, off, idx, s.next)
		}
		s.offsets = append(s.offsets, off)
		s.next++
		off += recordHeader + int64(length)
	}
	s.size = off
	info, err := s.f.Stat()
	if err != nil {
		return fmt.Errorf("storage: stat log: %w", err)
	}
	if info.Size() > off {
		if err := s.f.Truncate(off); err != nil {
			return fmt.Errorf("storage: cut torn tail: %w", err)
		}
		if err := s.f.Sync(); err != nil {
			return fmt.Errorf("storage: fsync log: %w", err)
		}
	}
	return nil
}

// Load returns every entry, starting at index 1.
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
		e := raft.LogEntry{
			Index: binary.LittleEndian.Uint64(body[0:]),
			Term:  binary.LittleEndian.Uint64(body[8:]),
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
		bodyLen := recordBodyMin + len(e.Command)
		if bodyLen > maxRecordBody {
			return fmt.Errorf("storage: entry %d is %d bytes, max %d", e.Index, bodyLen, maxRecordBody)
		}
		rec := make([]byte, recordHeader+bodyLen)
		body := rec[recordHeader:]
		binary.LittleEndian.PutUint64(body[0:], e.Index)
		binary.LittleEndian.PutUint64(body[8:], e.Term)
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
// fsyncs. Truncating past the end is a no-op.
func (s *FileLogStore) TruncateFrom(index uint64) error {
	if index == 0 {
		return errors.New("storage: cannot truncate the sentinel entry")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= s.next {
		return nil
	}
	off := s.offsets[index-1]
	if err := s.f.Truncate(off); err != nil {
		return fmt.Errorf("storage: truncate log: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("storage: fsync log: %w", err)
	}
	s.offsets = s.offsets[:index-1]
	s.size = off
	s.next = index
	return nil
}

// Close closes the file.
func (s *FileLogStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}
