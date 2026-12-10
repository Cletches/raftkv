package raft

import (
	"bytes"
	"errors"
	"fmt"
)

// openSnapshot opens the stored snapshot for reading in pieces. A store
// that can't stream is read whole into memory.
func openSnapshot(s SnapshotStore) (Snapshot, SnapshotReader, error) {
	if st, ok := s.(SnapshotStreamer); ok {
		return st.OpenSnapshot()
	}
	snap, err := s.LoadSnapshot()
	if err != nil || snap.Index == 0 {
		return Snapshot{}, nil, err
	}
	data := snap.Data
	snap.Data = nil
	return snap, &memReader{bytes.NewReader(data), uint64(len(data))}, nil
}

// createSnapshot starts writing a snapshot in pieces. A store that can't
// stream gets it whole, from memory, on Commit.
func createSnapshot(s SnapshotStore, meta Snapshot, size uint64) (SnapshotWriter, error) {
	meta.Data = nil
	if st, ok := s.(SnapshotStreamer); ok {
		return st.CreateSnapshot(meta, size)
	}
	return &memWriter{store: s, meta: meta, size: size}, nil
}

type memReader struct {
	*bytes.Reader
	size uint64
}

func (r *memReader) Size() uint64 { return r.size }
func (r *memReader) Close() error { return nil }

type memWriter struct {
	store SnapshotStore
	meta  Snapshot
	size  uint64
	buf   []byte
}

func (w *memWriter) Write(p []byte) (int, error) {
	if uint64(len(w.buf))+uint64(len(p)) > w.size {
		return 0, errors.New("raft: snapshot data longer than its size")
	}
	w.buf = append(w.buf, p...)
	return len(p), nil
}

func (w *memWriter) Commit() error {
	if uint64(len(w.buf)) != w.size {
		return fmt.Errorf("raft: snapshot has %d of %d bytes", len(w.buf), w.size)
	}
	w.meta.Data = w.buf
	return w.store.SaveSnapshot(w.meta)
}

func (w *memWriter) Abort() { w.buf = nil }
