// Package sstable implements the on-disk immutable sorted string table used
// by the LSM engine. Layout:
//
//	[data block 0] ... [data block N] [index block] [filter block] [footer]
//
// Each data block holds [1B method][payload]: method 0 is raw, 1 is
// flate-compressed (written only when it saves >= 12.5% of the bytes, the
// same guard LevelDB applies to snappy). The uncompressed payload holds
// repeated entries: [u16 klen][key][u32 vlen][value][u64 seq].
// The index block holds one [u16 klen][first key][u64 offset][u32 size]
// entry per data block, where offset/size are the on-disk (possibly
// compressed) bytes. The filter block is a bloom envelope (package bloom).
// The fixed 56-byte footer is: magic(8) version(4) count(8) maxSeq(8)
// indexOff(8) indexLen(4) filterOff(8) filterLen(4) crc32(4), where the CRC
// covers every byte before the CRC field itself.
package sstable

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"

	"github.com/vibe/distributed-sql-db/internal/bloom"
)

var magic = [8]byte{'D', 'S', 'Q', 'L', 'S', 'S', 'T', '2'}

const (
	version    = uint32(2)
	footerSize = 56
	maxKeyLen  = 65535
	// BlockSize is the target uncompressed data block size.
	BlockSize = 4 * 1024
	// bloomBitsPerKey targets ~1% false positives at ~10 bits/key.
	bloomBitsPerKey = 10.0
)

// Block compression methods.
const (
	blockRaw   = byte(0)
	blockFlate = byte(1)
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
	// Compression enables per-block flate compression (stored raw when it
	// saves less than 12.5%, so incompressible data pays CPU only).
	Compression bool

	data       bytes.Buffer
	curBlock   bytes.Buffer
	index      []indexEntry
	count      uint64
	blockFirst []byte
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

	if w.curBlock.Len() == 0 {
		w.blockFirst = append([]byte(nil), e.Key...)
	}

	var hdr [14]byte
	binary.LittleEndian.PutUint16(hdr[0:2], uint16(len(e.Key)))
	binary.LittleEndian.PutUint32(hdr[2:6], uint32(len(e.Value)))
	binary.LittleEndian.PutUint64(hdr[6:14], e.Seq)
	w.curBlock.Write(hdr[:])
	w.curBlock.Write(e.Key)
	w.curBlock.Write(e.Value)

	if w.curBlock.Len() >= BlockSize {
		w.closeBlock()
	}
	return nil
}

func (w *Writer) closeBlock() {
	if w.curBlock.Len() == 0 {
		return
	}
	method, payload := compressBlock(w.curBlock.Bytes(), w.Compression)
	off := w.data.Len()
	w.data.WriteByte(method)
	w.data.Write(payload)
	w.index = append(w.index, indexEntry{
		firstKey: append([]byte(nil), w.blockFirst...),
		offset:   uint64(off),
		size:     uint32(w.data.Len() - off),
	})
	w.curBlock.Reset()
}

// compressBlock returns the storage method and payload for one block,
// mirroring LevelDB's rule: compressed output must save at least 12.5% of
// the input or the block is stored raw.
func compressBlock(raw []byte, enabled bool) (byte, []byte) {
	if !enabled {
		return blockRaw, raw
	}
	var z bytes.Buffer
	zw, err := flate.NewWriter(&z, flate.BestSpeed)
	if err != nil {
		return blockRaw, raw
	}
	zw.Write(raw)
	zw.Close()
	if z.Len()*8 < len(raw)*7 {
		return blockFlate, z.Bytes()
	}
	return blockRaw, raw
}

// Build serializes the table and resets the writer.
func (w *Writer) Build() ([]byte, error) {
	if w.count == 0 {
		return nil, errors.New("sstable: empty table")
	}
	w.closeBlock()

	var out bytes.Buffer
	out.Write(w.data.Bytes())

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
	first := r.Block(0)
	last := r.Block(len(r.index) - 1)
	r.minKey = append([]byte(nil), first[0].Key...)
	r.maxKey = append([]byte(nil), last[len(last)-1].Key...)
	return nil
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

// Get returns the newest entry for key, or nil when absent. The block is
// located by index binary search, then the entries inside the block are
// binary-searched (entries are sorted by key; duplicates differ by seq).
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
	entries := r.Block(i)
	j := sort.Search(len(entries), func(j int) bool {
		return bytes.Compare(entries[j].Key, key) >= 0
	})
	var best *Entry
	for ; j < len(entries) && bytes.Equal(entries[j].Key, key); j++ {
		if best == nil || entries[j].Seq > best.Seq {
			best = entries[j]
		}
	}
	return best, nil
}

// IterateRange yields entries with lo <= key < hi in key order; nil lo means
// from the start, nil hi means to the end.
func (r *Reader) IterateRange(lo, hi []byte, yield func(Entry) bool) error {
	i := 0
	if lo != nil {
		i = sort.Search(len(r.index), func(i int) bool {
			return bytes.Compare(r.index[i].firstKey, lo) >= 0
		}) - 1
		if i < 0 {
			i = 0
		}
	}
	for ; i < len(r.index); i++ {
		if hi != nil && bytes.Compare(r.index[i].firstKey, hi) >= 0 {
			return nil
		}
		for _, e := range r.Block(i) {
			if lo != nil && bytes.Compare(e.Key, lo) < 0 {
				continue
			}
			if hi != nil && bytes.Compare(e.Key, hi) >= 0 {
				return nil
			}
			if !yield(*e) {
				return nil
			}
		}
	}
	return nil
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
	if p >= end {
		return nil
	}
	method := r.raw[p]
	p++
	raw := r.raw[p:end]
	if method == blockFlate {
		zr := flate.NewReader(bytes.NewReader(raw))
		dec, err := io.ReadAll(zr)
		zr.Close()
		if err != nil {
			return nil
		}
		raw = dec
	}
	var out []*Entry
	pos := 0
	for pos+14 <= len(raw) {
		klen := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		vlen := int(binary.LittleEndian.Uint32(raw[pos+2 : pos+6]))
		seq := binary.LittleEndian.Uint64(raw[pos+6 : pos+14])
		e := &Entry{Key: raw[pos+14 : pos+14+klen], Seq: seq}
		if vlen > 0 {
			e.Value = raw[pos+14+klen : pos+14+klen+vlen]
		}
		out = append(out, e)
		pos += 14 + klen + vlen
	}
	return out
}
