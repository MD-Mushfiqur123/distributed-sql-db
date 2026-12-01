// Package wal implements an append-only write-ahead log with per-record
// CRC32 checksums and torn-write-tolerant replay, following the durability
// contract described in the SQLite WAL and ARIES papers.
//
// Record layout (little-endian):
//
//	[4B length][4B crc32(payload)][payload]
//
// payload = [1B type][varint klen][key][value] where value is empty for
// tombstones. A length of 0 marks a pre-allocated (zeroed) region; replay
// stops at the first torn or invalid record, since nothing after a torn
// tail can be trusted.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Type marks the record kind.
type Type uint8

const (
	// TypePut stores key → value.
	TypePut Type = 1
	// TypeDelete stores a tombstone.
	TypeDelete Type = 2
)

const headerSize = 8

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Record is one decoded WAL entry.
type Record struct {
	Type  Type
	Key   []byte
	Value []byte
}

// Log is an append-only WAL file.
type Log struct {
	f      *os.File
	bw     *bufio.Writer
	offset int64 // logical bytes written (including buffered); drives group commit
}

// BufferBytes is the userspace write buffer; flushed on every Sync, Rotate,
// and Close. Records still in the buffer at crash time are lost, which is
// exactly the durability contract: only synced records are promised.
const BufferBytes = 4 * 1024

// Open creates or opens a WAL at dir/wal.log and returns it plus the number
// of valid records found (for recovery accounting).
func Open(dir string) (*Log, int, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, 0, err
	}
	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, 0, err
	}
	l := &Log{f: f, bw: bufio.NewWriterSize(f, BufferBytes)}
	n, err := l.validateExisting()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	if fi, err := f.Stat(); err == nil {
		l.offset = fi.Size()
	}
	return l, n, nil
}

// validateExisting truncates any torn tail so subsequent appends start clean.
func (l *Log) validateExisting() (int, error) {
	raw, err := os.ReadFile(l.f.Name())
	if err != nil {
		return 0, err
	}
	valid := 0
	pos := 0
	for pos+headerSize <= len(raw) {
		ln := binary.LittleEndian.Uint32(raw[pos : pos+4])
		if ln == 0 {
			break // zero padding / torn region
		}
		if pos+headerSize+int(ln) > len(raw) {
			break // torn tail
		}
		crc := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
		payload := raw[pos+headerSize : pos+headerSize+int(ln)]
		if crc32.Checksum(payload, crcTable) != crc {
			break // corrupted record: stop replay here
		}
		valid++
		pos += headerSize + int(ln)
	}
	if pos < len(raw) {
		if err := l.f.Truncate(int64(pos)); err != nil {
			return valid, err
		}
		if _, err := l.f.Seek(0, io.SeekEnd); err != nil {
			return valid, err
		}
	}
	return valid, nil
}

// Append writes one record. With sync=true the record is fsync'd before
// returning (per-write durability); otherwise the OS page cache buffers it
// and durability is deferred to the next explicit Sync.
func (l *Log) Append(t Type, key, value []byte, sync bool) error {
	payload := make([]byte, 0, 1+10+len(key)+len(value))
	payload = append(payload, byte(t))
	var klen [10]byte
	n := binary.PutUvarint(klen[:], uint64(len(key)))
	payload = append(payload, klen[:n]...)
	payload = append(payload, key...)
	payload = append(payload, value...)

	rec := make([]byte, headerSize+len(payload))
	binary.LittleEndian.PutUint32(rec[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(rec[4:8], crc32.Checksum(payload, crcTable))
	copy(rec[headerSize:], payload)

	if _, err := l.bw.Write(rec); err != nil {
		return err
	}
	l.offset += int64(len(rec))
	if sync {
		return l.Sync()
	}
	return nil
}

// Offset returns the current end offset of the log. A record appended before
// offset O is durable once an fsync has completed with O <= the fsync's
// target offset.
func (l *Log) Offset() int64 { return l.offset }

// Sync flushes the userspace buffer and fsyncs the file.
func (l *Log) Sync() error {
	if err := l.bw.Flush(); err != nil {
		return err
	}
	return l.f.Sync()
}

// Replay decodes every valid record in order, stopping at the first torn or
// corrupted tail.
func (l *Log) Replay(yield func(Record) error) (int, error) {
	return replayFile(l.f.Name(), yield)
}

func replayFile(path string, yield func(Record) error) (int, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	n := 0
	pos := 0
	for pos+headerSize <= len(raw) {
		ln := binary.LittleEndian.Uint32(raw[pos : pos+4])
		if ln == 0 || pos+headerSize+int(ln) > len(raw) {
			break
		}
		crc := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
		payload := raw[pos+headerSize : pos+headerSize+int(ln)]
		if crc32.Checksum(payload, crcTable) != crc {
			break
		}
		rec, err := decode(payload)
		if err != nil {
			break
		}
		if err := yield(rec); err != nil {
			return n, err
		}
		n++
		pos += headerSize + int(ln)
	}
	return n, nil
}

// ReplayFlushed decodes the retained flushed segments of dir (created by
// Rotate and kept until the engine has durably persisted their records as
// SSTables), oldest segment first. Segments whose data is already in an
// SSTable replay harmlessly: re-applying the same records to the memtable
// is idempotent for the final state.
func ReplayFlushed(dir string, yield func(Record) error) (int, error) {
	matches, err := filepath.Glob(filepath.Join(dir, "wal.log.*.flushed"))
	if err != nil {
		return 0, err
	}
	sort.Slice(matches, func(i, j int) bool {
		si := strings.TrimSuffix(filepath.Base(matches[i]), ".flushed")
		sj := strings.TrimSuffix(filepath.Base(matches[j]), ".flushed")
		ni, _ := strconv.ParseInt(strings.TrimPrefix(si, "wal.log."), 10, 64)
		nj, _ := strconv.ParseInt(strings.TrimPrefix(sj, "wal.log."), 10, 64)
		return ni < nj
	})
	total := 0
	for _, p := range matches {
		n, err := replayFile(p, yield)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func decode(payload []byte) (Record, error) {
	if len(payload) < 2 {
		return Record{}, errors.New("wal: short payload")
	}
	t := Type(payload[0])
	klen, n := binary.Uvarint(payload[1:])
	if n <= 0 || 1+n+int(klen) > len(payload) {
		return Record{}, errors.New("wal: bad key length")
	}
	key := payload[1+n : 1+n+int(klen)]
	var val []byte
	if t == TypePut {
		val = payload[1+n+int(klen):]
	}
	return Record{Type: t, Key: append([]byte(nil), key...), Value: val}, nil
}

// Rotate switches to a fresh empty log file and renames the old one to a
// unique "<wal.log>.<N>.flushed" path, which is returned. The caller must
// keep that segment until every record it covers is durably persisted
// elsewhere (an SSTable) and only then delete it: deleting earlier opens a
// crash window where synced writes are lost. Recovery replays all retained
// flushed segments via ReplayFlushed.
func (l *Log) Rotate() (string, error) {
	if err := l.bw.Flush(); err != nil {
		return "", err
	}
	if err := l.f.Sync(); err != nil {
		return "", err
	}
	old := l.f.Name()
	flushed := flushedName(old)
	if err := l.f.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(old, flushed); err != nil {
		return "", err
	}
	f, err := os.OpenFile(old, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return flushed, err
	}
	if err := f.Sync(); err != nil {
		return flushed, err
	}
	l.f = f
	l.bw.Reset(f)
	l.offset = 0
	return flushed, nil
}

// flushedName returns a unique retained-segment path next to the active log.
func flushedName(cur string) string {
	for i := 1; ; i++ {
		p := fmt.Sprintf("%s.%d.flushed", cur, i)
		if _, err := os.Stat(p); os.IsNotExist(err) {
			return p
		}
	}
}

// Close syncs and closes the log.
func (l *Log) Close() error {
	if err := l.bw.Flush(); err != nil {
		return err
	}
	if err := l.f.Sync(); err != nil {
		return err
	}
	return l.f.Close()
}

// Path returns the backing file path.
func (l *Log) Path() string { return l.f.Name() }
