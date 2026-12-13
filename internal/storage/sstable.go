// SSTable implements immutable sorted-string-table files.
package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

const (
	sstableMagic         uint64 = 0x5445524d49544531 // "TERMITE1"
	sstableFooterSize           = 8 + 8 + 8 + 8 + 8  // dataOff + indexOff + filterOff + count + magic
	sstableIndexInterval        = 16
)

type indexEntry struct {
	key    []byte
	offset int64
	length uint32
}

// SSTableReader reads an immutable on-disk SSTable with sparse index and Bloom filter.
type SSTableReader struct {
	id       uint64
	path     string
	file     *os.File
	minKey   []byte
	maxKey   []byte
	dataOff  int64
	indexOff int64
	filter   *BloomFilter
	index    []indexEntry
}

func WriteSSTable(path string, id uint64, entries []Entry, fpRate float64) (SSTableMeta, error) {
	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return SSTableMeta{}, fmt.Errorf("sstable create: %w", err)
	}

	n := len(entries)
	if n < 16 {
		n = 16
	}
	bf := NewBloomFilter(n, fpRate)

	var index []indexEntry
	var offset int64
	var minKey, maxKey []byte

	for i, e := range entries {
		if i == 0 {
			minKey = append([]byte(nil), e.Key...)
		}
		maxKey = append([]byte(nil), e.Key...)
		bf.Add(e.Key)

		recBytes := encodeSSTableRecord(e)
		recLen := uint32(len(recBytes))

		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], recLen)

		if _, err := f.Write(lenBuf[:]); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return SSTableMeta{}, fmt.Errorf("sstable write len: %w", err)
		}
		if _, err := f.Write(recBytes); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return SSTableMeta{}, fmt.Errorf("sstable write rec: %w", err)
		}

		if i%sstableIndexInterval == 0 {
			index = append(index, indexEntry{
				key:    append([]byte(nil), e.Key...),
				offset: offset,
				length: 4 + recLen,
			})
		}
		offset += 4 + int64(recLen)
	}

	indexOff := offset
	indexBuf := encodeIndex(index)
	if _, err := f.Write(indexBuf); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable write index: %w", err)
	}
	offset += int64(len(indexBuf))

	filterOff := offset
	filterBuf := bf.MarshalBinary()
	if _, err := f.Write(filterBuf); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable write filter: %w", err)
	}
	offset += int64(len(filterBuf))

	var footer [sstableFooterSize]byte
	binary.BigEndian.PutUint64(footer[0:8], 0)
	binary.BigEndian.PutUint64(footer[8:16], uint64(indexOff))
	binary.BigEndian.PutUint64(footer[16:24], uint64(filterOff))
	binary.BigEndian.PutUint64(footer[24:32], uint64(len(entries)))
	binary.BigEndian.PutUint64(footer[32:40], sstableMagic)

	if _, err := f.Write(footer[:]); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable write footer: %w", err)
	}
	offset += int64(len(footer))

	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable sync: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable close: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return SSTableMeta{}, fmt.Errorf("sstable rename: %w", err)
	}
	_ = syncDir(filepath.Dir(path))

	return SSTableMeta{
		ID:       id,
		FileName: filepath.Base(path),
		MinKey:   minKey,
		MaxKey:   maxKey,
		Size:     offset,
	}, nil
}

func OpenSSTable(id uint64, path string) (*SSTableReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("sstable open: %w", err)
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sstable stat: %w", err)
	}
	if info.Size() < sstableFooterSize {
		_ = f.Close()
		return nil, fmt.Errorf("sstable corrupt footer size")
	}

	var footer [sstableFooterSize]byte
	if _, err := f.ReadAt(footer[:], info.Size()-sstableFooterSize); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sstable read footer: %w", err)
	}

	magic := binary.BigEndian.Uint64(footer[32:40])
	if magic != sstableMagic {
		_ = f.Close()
		return nil, fmt.Errorf("sstable invalid magic")
	}

	dataOff := int64(binary.BigEndian.Uint64(footer[0:8]))
	indexOff := int64(binary.BigEndian.Uint64(footer[8:16]))
	filterOff := int64(binary.BigEndian.Uint64(footer[16:24]))

	if indexOff < dataOff || filterOff < indexOff || info.Size()-sstableFooterSize < filterOff {
		_ = f.Close()
		return nil, fmt.Errorf("sstable corrupt section offsets")
	}

	indexLen := filterOff - indexOff
	indexBytes := make([]byte, indexLen)
	if _, err := f.ReadAt(indexBytes, indexOff); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sstable read index: %w", err)
	}
	index, err := decodeIndex(indexBytes)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	filterLen := (info.Size() - sstableFooterSize) - filterOff
	filterBytes := make([]byte, filterLen)
	if _, err := f.ReadAt(filterBytes, filterOff); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sstable read filter: %w", err)
	}
	bf, err := UnmarshalBloomFilter(filterBytes)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	var minKey, maxKey []byte
	if len(index) > 0 {
		minKey = append([]byte(nil), index[0].key...)
		maxKey = append([]byte(nil), index[len(index)-1].key...)
	}

	return &SSTableReader{
		id:       id,
		path:     path,
		file:     f,
		minKey:   minKey,
		maxKey:   maxKey,
		dataOff:  dataOff,
		indexOff: indexOff,
		filter:   bf,
		index:    index,
	}, nil
}

func (r *SSTableReader) Get(key []byte) (Entry, bool, error) {
	if r.filter != nil && !r.filter.MayContain(key) {
		return Entry{}, false, nil
	}
	if len(r.minKey) > 0 && bytes.Compare(key, r.minKey) < 0 {
		return Entry{}, false, nil
	}
	if len(r.maxKey) > 0 && bytes.Compare(key, r.maxKey) > 0 {
		return Entry{}, false, nil
	}

	startOff := r.dataOff
	for i := 0; i < len(r.index); i++ {
		cmp := bytes.Compare(r.index[i].key, key)
		if cmp <= 0 {
			startOff = r.index[i].offset
		} else {
			break
		}
	}

	pos := startOff
	for pos < r.indexOff {
		var lenBuf [4]byte
		if _, err := r.file.ReadAt(lenBuf[:], pos); err != nil {
			return Entry{}, false, fmt.Errorf("sstable read rec len: %w", err)
		}
		recLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		pos += 4

		if pos+recLen > r.indexOff {
			return Entry{}, false, fmt.Errorf("sstable record overflow")
		}
		buf := make([]byte, recLen)
		if _, err := r.file.ReadAt(buf, pos); err != nil {
			return Entry{}, false, fmt.Errorf("sstable read rec: %w", err)
		}
		pos += recLen

		e, err := decodeSSTableRecord(buf)
		if err != nil {
			return Entry{}, false, err
		}
		cmp := bytes.Compare(e.Key, key)
		if cmp == 0 {
			return e, true, nil
		}
		if cmp > 0 {
			break
		}
	}
	return Entry{}, false, nil
}

func (r *SSTableReader) ScanAll() ([]Entry, error) {
	var out []Entry
	pos := r.dataOff
	for pos < r.indexOff {
		var lenBuf [4]byte
		if _, err := r.file.ReadAt(lenBuf[:], pos); err != nil {
			return nil, fmt.Errorf("sstable scan len: %w", err)
		}
		recLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		pos += 4

		buf := make([]byte, recLen)
		if _, err := r.file.ReadAt(buf, pos); err != nil {
			return nil, fmt.Errorf("sstable scan rec: %w", err)
		}
		pos += recLen

		e, err := decodeSSTableRecord(buf)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

func (r *SSTableReader) Close() error {
	if r.file == nil {
		return nil
	}
	err := r.file.Close()
	r.file = nil
	return err
}

func encodeSSTableRecord(e Entry) []byte {
	// crc(4) + seq(8) + kind(1) + expires(8) + klen(4) + vlen(4) + key + val
	total := 4 + 8 + 1 + 8 + 4 + 4 + len(e.Key) + len(e.Value)
	buf := make([]byte, total)
	binary.BigEndian.PutUint64(buf[4:12], e.Seq)
	buf[12] = byte(e.Kind)
	binary.BigEndian.PutUint64(buf[13:21], uint64(e.ExpiresAt))
	binary.BigEndian.PutUint32(buf[21:25], uint32(len(e.Key)))
	binary.BigEndian.PutUint32(buf[25:29], uint32(len(e.Value)))
	copy(buf[29:29+len(e.Key)], e.Key)
	copy(buf[29+len(e.Key):], e.Value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], crc)
	return buf
}

func decodeSSTableRecord(buf []byte) (Entry, error) {
	if len(buf) < 29 {
		return Entry{}, fmt.Errorf("sstable record too short")
	}
	expectedCRC := binary.BigEndian.Uint32(buf[0:4])
	if crc32.ChecksumIEEE(buf[4:]) != expectedCRC {
		return Entry{}, fmt.Errorf("sstable record crc mismatch")
	}
	seq := binary.BigEndian.Uint64(buf[4:12])
	kind := EntryKind(buf[12])
	expiresAt := int64(binary.BigEndian.Uint64(buf[13:21]))
	klen := int(binary.BigEndian.Uint32(buf[21:25]))
	vlen := int(binary.BigEndian.Uint32(buf[25:29]))
	if 29+klen+vlen != len(buf) {
		return Entry{}, fmt.Errorf("sstable record length mismatch")
	}
	key := append([]byte(nil), buf[29:29+klen]...)
	val := append([]byte(nil), buf[29+klen:29+klen+vlen]...)
	return Entry{
		Key:       key,
		Value:     val,
		Kind:      kind,
		ExpiresAt: expiresAt,
		Seq:       seq,
	}, nil
}

func encodeIndex(index []indexEntry) []byte {
	var buf bytes.Buffer
	var numBuf [4]byte
	binary.BigEndian.PutUint32(numBuf[:], uint32(len(index)))
	buf.Write(numBuf[:])

	for _, item := range index {
		var hdr [4 + 8 + 4]byte
		binary.BigEndian.PutUint32(hdr[0:4], uint32(len(item.key)))
		binary.BigEndian.PutUint64(hdr[4:12], uint64(item.offset))
		binary.BigEndian.PutUint32(hdr[12:16], item.length)
		buf.Write(hdr[:])
		buf.Write(item.key)
	}
	return buf.Bytes()
}

func decodeIndex(b []byte) ([]indexEntry, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("sstable index too short")
	}
	count := int(binary.BigEndian.Uint32(b[0:4]))
	pos := 4
	out := make([]indexEntry, 0, count)
	for i := 0; i < count; i++ {
		if pos+16 > len(b) {
			return nil, fmt.Errorf("sstable index truncated header")
		}
		klen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		off := int64(binary.BigEndian.Uint64(b[pos+4 : pos+12]))
		length := binary.BigEndian.Uint32(b[pos+12 : pos+16])
		pos += 16
		if pos+klen > len(b) {
			return nil, fmt.Errorf("sstable index truncated key")
		}
		key := append([]byte(nil), b[pos:pos+klen]...)
		pos += klen
		out = append(out, indexEntry{key: key, offset: off, length: length})
	}
	return out, nil
}
