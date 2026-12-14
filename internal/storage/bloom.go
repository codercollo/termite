// Bloom filter implementation.
package storage

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/cespare/xxhash/v2"
)

const bloomMagic uint32 = 0x424c4d31 // "BLM1"

type BloomFilter struct {
	bits []byte
	m    uint64
	k    uint32
}

func NewBloomFilter(expectedItems int, fpRate float64) *BloomFilter {
	if expectedItems < 16 {
		expectedItems = 16
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}

	n := float64(expectedItems)
	mFloat := -n * math.Log(fpRate) / (math.Ln2 * math.Ln2)
	m := uint64(math.Ceil(mFloat))
	if m < 64 {
		m = 64
	}
	// Round up to byte boundary
	m = ((m + 7) / 8) * 8

	kFloat := (float64(m) / n) * math.Ln2
	k := uint32(math.Round(kFloat))
	if k < 1 {
		k = 1
	}
	if k > 16 {
		k = 16
	}

	return &BloomFilter{
		bits: make([]byte, m/8),
		m:    m,
		k:    k,
	}
}

func (bf *BloomFilter) Add(key []byte) {
	if bf == nil || bf.m == 0 {
		return
	}
	h1, h2 := bloomHashes(key)
	for i := uint32(0); i < bf.k; i++ {
		pos := (h1 + uint64(i)*h2) % bf.m
		bf.bits[pos/8] |= 1 << (pos % 8)
	}
}

func (bf *BloomFilter) MayContain(key []byte) bool {
	if bf == nil || bf.m == 0 {
		return true
	}
	h1, h2 := bloomHashes(key)
	for i := uint32(0); i < bf.k; i++ {
		pos := (h1 + uint64(i)*h2) % bf.m
		if (bf.bits[pos/8] & (1 << (pos % 8))) == 0 {
			return false
		}
	}
	return true
}

func (bf *BloomFilter) MarshalBinary() []byte {
	// magic(4) + m(8) + k(4) + bitlen(4) + bits
	buf := make([]byte, 20+len(bf.bits))
	binary.BigEndian.PutUint32(buf[0:4], bloomMagic)
	binary.BigEndian.PutUint64(buf[4:12], bf.m)
	binary.BigEndian.PutUint32(buf[12:16], bf.k)
	binary.BigEndian.PutUint32(buf[16:20], uint32(len(bf.bits)))
	copy(buf[20:], bf.bits)
	return buf
}

func UnmarshalBloomFilter(data []byte) (*BloomFilter, error) {
	if len(data) < 20 {
		return nil, fmt.Errorf("bloom: data too short")
	}
	if binary.BigEndian.Uint32(data[0:4]) != bloomMagic {
		return nil, fmt.Errorf("bloom: invalid magic")
	}
	m := binary.BigEndian.Uint64(data[4:12])
	k := binary.BigEndian.Uint32(data[12:16])
	bitLen := int(binary.BigEndian.Uint32(data[16:20]))
	if 20+bitLen != len(data) || m == 0 || k == 0 {
		return nil, fmt.Errorf("bloom: corrupt header")
	}
	bits := make([]byte, bitLen)
	copy(bits, data[20:])
	return &BloomFilter{
		bits: bits,
		m:    m,
		k:    k,
	}, nil
}

func bloomHashes(key []byte) (uint64, uint64) {
	h1 := xxhash.Sum64(key)
	d := xxhash.New()
	_, _ = d.Write([]byte{0x9e, 0x37, 0x79, 0xb9})
	_, _ = d.Write(key)
	h2 := d.Sum64()
	if h2 == 0 {
		h2 = 0x517cc1b727220a95
	}
	return h1, h2
}
