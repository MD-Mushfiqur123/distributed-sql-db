// Package sstable implements the on-disk immutable sorted string table used
// by the LSM engine. Layout:
//
//	[data block 0] ... [data block N] [index block] [filter block] [footer]
//
// Each data block holds repeated entries: [u16 klen][key][u32 vlen][value][u64 seq].
// The index block holds one [u16 klen][first key][u64 offset][u32 size]
// entry per data block. The filter block is a bloom envelope (package bloom).
// The fixed 56-byte footer is: magic(8) version(4) count(8) maxSeq(8)
// indexOff(8) indexLen(4) filterOff(8) filterLen(4) crc32(4), where the CRC
// covers every byte before the CRC field itself.
package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"sort"

	"github.com/vibe/distributed-sql-db/internal/bloom"
)

var magic = [8]byte{'D', 'S', 'Q', 'L', 'S', 'S', 'T', '1'}

const (
	version    = uint32(1)
	footerSize = 56
	maxKeyLen  = 65535
	// BlockSize is the target uncompressed data block size.
	BlockSize = 4 * 1024
	// bloomBitsPerKey targets ~1% false positives at ~10 bits/key.
	bloomBitsPerKey = 10.0
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type indexEntry struct {
	firstKey []byte
	offset   uint64
	size     uint32
}

// Entry is a key/value pair with its sequence number; a nil Value is a tombstone.
type Entry struct {
	Key   []byte
	Value []byte
	Seq   uint64
}

// Writer builds an SSTable from entries added in sorted key order.
type Writer struct {
	buf        bytes.Buffer
	index      []indexEntry
	count      uint64
	blockStart int
	blockFirst []byte
	inBlock    bool
	keys       [][]byte
	// MaxSeq is serialized into the footer so recovery can floor the global
	// sequence counter above every stored version.
	MaxSeq uint64
}

// Add appends one entry. Keys must arrive in non-decreasing order.
func (w *Writer) Add(e Entry) error {
	if len(e.Key) > maxKeyLen {
		return fmt.Errorf("sstable: key too long: %d", len(e.Key))
	}
	if len(w.keys) > 0 && bytes.Compare(w.keys[len(w.keys)-1], e.Key) > 0 {
		return fmt.Errorf("sstable: out-of-order key %q after %q", e.Key, w.keys[len(w.keys)-1])
	}
	w.keys = append(w.keys, append([]byte(nil), e.Key...))
	w.count++

	if !w.inBlock {
		w.blockFirst = append([]byte(nil), e.Key...)
		w.blockStart = w.buf.Len()
		w.inBlock = true
	}

	var hdr [14]byte
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(len(e.Key)))
	binary.LittleEndian.PutUint32(hdr[2:6], uint32(len(e.Value)))
	binary.LittleEndian.PutUint64(hdr[6:14], e.Seq)
	w.buf.Write(hdr[:])
	w.buf.Write(e.Key)
	w.buf.Write(e.Value)

	if w.buf.Len()-w.blockStart >= BlockSize {
		w.closeBlock()
	}
	return nil
}

func (w *Writer) closeBlock() {
	if !w.inBlock {
		return
	}
	w.index = append(w.index, indexEntry{
		firstKey: append([]byte(nil), w.blockFirst...),
		offset:   uint64(w.blockStart),
		size:     uint32(w.buf.Len() - w.blockStart),
	})
	w.inBlock = false
}

// Build serializes the table and resets the writer.
func (w *Writer) Build() ([]byte, error) {
	if w.count == 0 {
		return nil, errors.New("sstable: empty table")
	}
	w.closeBlock()

	var out bytes.Buffer
	out.Write(w.buf.Bytes())

	indexOff := out.Len()
	for _, ie := range w.index {
		var hdr [14]byte
		binary.LittleEndian.PutUint16(hdr[0:2], uint16(len(ie.firstKey)))
		binary.LittleEndian.PutUint64(hdr[2:10], ie.offset)
		binary.LittleEndian.PutUint32(hdr[10:14], ie.size)
		out.Write(hdr[:])
		out.Write(ie.firstKey)
	}
	indexLen := out.Len() - indexOff

	filterOff := out.Len()
	f := bloom.New(int(w.count), fprForBits(bloomBitsPerKey))
	for _, k := range w.keys {
		f.Add(k)
	}
	out.Write(f.Encode())
	filterLen := out.Len() - filterOff

	footer := make([]byte, footerSize)
	copy(footer[0:8], magic[:])
	binary.LittleEndian.PutUint32(footer[8:12], version)
	binary.LittleEndian.PutUint64(footer[12:20], w.count)
	binary.LittleEndian.PutUint64(footer[20:28], w.MaxSeq)
	binary.LittleEndian.PutUint64(footer[28:36], uint64(indexOff))
	binary.LittleEndian.PutUint32(footer[36:40], uint32(indexLen))
	binary.LittleEndian.PutUint64(footer[40:48], uint64(filterOff))
	binary.LittleEndian.PutUint32(footer[48:52], uint32(filterLen))
	out.Write(footer)

	full := out.Bytes()
	crcOff := len(full) - 4
	crc := crc32.Checksum(full[:crcOff], crcTable)
	binary.LittleEndian.PutUint32(full[crcOff:], crc)

	*w = Writer{}
	return full, nil
}

// fprForBits converts bits-per-key into the bloom target FPR:
// f = 2^(-bits * ln2^2) since bits = -ln(f)/ln(2)^2.
func fprForBits(bits float64) float64 {
	return math.Exp2(-bits * math.Ln2 * math.Ln2)
}

// Reader provides read access to a serialized SSTable.
type Reader struct {
	raw    []byte
	count  uint64
	maxSeq uint64
	minKey []byte
	maxKey []byte
	index  []indexEntry
	filter *bloom.Filter
}

// Open parses a serialized SSTable.
func Open(raw []byte) (*Reader, error) {
	if len(raw) < footerSize {
		return nil, fmt.Errorf("sstable: too small: %d bytes", len(raw))
	}
	fb := raw[len(raw)-footerSize:]
	if !bytes.Equal(fb[0:8], magic[:]) {
		return nil, errors.New("sstable: bad magic")
	}
	want := binary.LittleEndian.Uint32(fb[footerSize-4 : footerSize])
	if got := crc32.Checksum(raw[:len(raw)-4], crcTable); got != want {
		return nil, fmt.Errorf("sstable: checksum mismatch got %08x want %08x", got, want)
	}
	if v := binary.LittleEndian.Uint32(fb[8:12]); v != version {
		return nil, fmt.Errorf("sstable: unsupported version %d", v)
	}

	r := &Reader{raw: raw}
	r.count = binary.LittleEndian.Uint64(fb[12:20])
	r.maxSeq = binary.LittleEndian.Uint64(fb[20:28])
	indexOff := int(binary.LittleEndian.Uint64(fb[28:36]))
	indexLen := int(binary.LittleEndian.Uint32(fb[36:40]))
	filterOff := int(binary.LittleEndian.Uint64(fb[40:48]))
	filterLen := int(binary.LittleEndian.Uint32(fb[48:52]))

	p := indexOff
	end := indexOff + indexLen
	for p < end {
		klen := int(binary.LittleEndian.Uint16(r.raw[p : p+2]))
		offset := binary.LittleEndian.Uint64(r.raw[p+2 : p+10])
		size := binary.LittleEndian.Uint32(r.raw[p+10 : p+14])
		r.index = append(r.index, indexEntry{firstKey: r.raw[p+14 : p+14+klen], offset: offset, size: size})
		p += 14 + klen
	}
	if filterLen > 0 {
		f, err := bloom.Decode(r.raw[filterOff : filterOff+filterLen])
		if err != nil {
			return nil, err
		}
		r.filter = f
	}
	if err := r.scanRange(); err != nil {
		return nil, err
	}
	return r, nil
}

// scanRange recovers min/max keys from the first and last blocks.
func (r *Reader) scanRange() error {
	if len(r.index) == 0 {
		return errors.New("sstable: empty index")
	}
	first, err := r.readKeyAt(int(r.index[0].offset))
	if err != nil {
		return err
	}
	last := r.index[len(r.index)-1]
	end := int(last.offset) + int(last.size)
	p := int(last.offset)
	var mk []byte
	for p < end {
		klen := int(binary.LittleEndian.Uint16(r.raw[p : p+2]))
		vlen := int(binary.LittleEndian.Uint32(r.raw[p+2 : p+6]))
		mk = r.raw[p+14 : p+14+klen]
		p += 14 + klen + vlen
	}
	r.minKey = append([]byte(nil), first...)
	r.maxKey = append([]byte(nil), mk...)
	return nil
}

func (r *Reader) readKeyAt(off int) ([]byte, error) {
	klen := int(binary.LittleEndian.Uint16(r.raw[off : off+2]))
	return r.raw[off+14 : off+14+klen], nil
}

// OpenFile reads and parses an SSTable from disk.
func OpenFile(path string) (*Reader, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Open(raw)
}

// Count returns the number of entries.
func (r *Reader) Count() uint64 { return r.count }

// MaxSeq returns the highest sequence number stored in the table.
func (r *Reader) MaxSeq() uint64 { return r.maxSeq }

// NumBlocks returns the number of data blocks.
func (r *Reader) NumBlocks() int { return len(r.index) }

// MinKey returns the smallest key in the table.
func (r *Reader) MinKey() []byte { return r.minKey }

// MaxKey returns the largest key in the table.
func (r *Reader) MaxKey() []byte { return r.maxKey }

// MayContain consults the bloom filter; always true when no filter exists.
func (r *Reader) MayContain(key []byte) bool {
	return r.filter == nil || r.filter.MayContain(key)
}

// Get returns the newest entry for key, or nil when absent.
func (r *Reader) Get(key []byte) (*Entry, error) {
	if !r.MayContain(key) {
		return nil, nil
	}
	i := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].firstKey, key) > 0
	}) - 1
	if i < 0 {
		return nil, nil
	}
	var best *Entry
	for _, e := range r.Block(i) {
		if bytes.Equal(e.Key, key) && (best == nil || e.Seq > best.Seq) {
			best = e
		}
	}
	return best, nil
}

// Iterate yields all entries in key order (ties by ascending seq).
func (r *Reader) Iterate(yield func(Entry) bool) error {
	for i := range r.index {
		for _, e := range r.Block(i) {
			if !yield(*e) {
				return nil
			}
		}
	}
	return nil
}

// Block decodes the entries of block i.
func (r *Reader) Block(i int) []*Entry {
	ie := r.index[i]
	p := int(ie.offset)
	end := p + int(ie.size)
	var out []*Entry
	for p < end {
		klen := int(binary.LittleEndian.Uint16(r.raw[p : p+2]))
		vlen := int(binary.LittleEndian.Uint32(r.raw[p+2 : p+6]))
		seq := binary.LittleEndian.Uint64(r.raw[p+6 : p+14])
		e := &Entry{Key: r.raw[p+14 : p+14+klen], Seq: seq}
		if vlen > 0 {
			e.Value = r.raw[p+14+klen : p+14+klen+vlen]
		}
		out = append(out, e)
		p += 14 + klen + vlen
	}
	return out
}
