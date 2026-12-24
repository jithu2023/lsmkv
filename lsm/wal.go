package lsm

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// The write-ahead log is a sequence of records:
//
//	crc32 (4 bytes, Castagnoli, over length+payload) | length (4 bytes) | payload
//
// A payload is one encoded Batch, so a batch is atomic: after a crash it is
// either fully replayed or not at all. A torn record at the tail (the process
// died mid-write) fails its checksum and replay stops there, which is correct:
// that write was never acknowledged.

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type walWriter struct {
	f    *os.File
	w    *bufio.Writer
	sync bool
}

func createWAL(path string, sync bool) (*walWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &walWriter{f: f, w: bufio.NewWriterSize(f, 64<<10), sync: sync}, nil
}

func (l *walWriter) append(payload []byte) error {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[4:], uint32(len(payload)))
	crc := crc32.Update(0, crcTable, hdr[4:])
	crc = crc32.Update(crc, crcTable, payload)
	binary.LittleEndian.PutUint32(hdr[:4], crc)
	if _, err := l.w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := l.w.Write(payload); err != nil {
		return err
	}
	// Flush to the OS on every write so a process crash loses nothing.
	// fsync additionally survives power loss and is opt-in.
	if err := l.w.Flush(); err != nil {
		return err
	}
	if l.sync {
		return l.f.Sync()
	}
	return nil
}

func (l *walWriter) close() error {
	if err := l.w.Flush(); err != nil {
		l.f.Close()
		return err
	}
	if err := l.f.Sync(); err != nil {
		l.f.Close()
		return err
	}
	return l.f.Close()
}

// replayWAL calls fn for every intact record and stops quietly at the first
// torn or corrupt one.
func replayWAL(path string, fn func(payload []byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 64<<10)
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil
			}
			return err
		}
		n := binary.LittleEndian.Uint32(hdr[4:])
		if n > 256<<20 {
			return nil // garbage length: treat as a torn tail
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil
		}
		crc := crc32.Update(0, crcTable, hdr[4:])
		crc = crc32.Update(crc, crcTable, payload)
		if crc != binary.LittleEndian.Uint32(hdr[:4]) {
			return nil
		}
		if err := fn(payload); err != nil {
			return err
		}
	}
}
