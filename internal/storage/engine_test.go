package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBloomFilter(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)
	for i := 0; i < 1000; i++ {
		bf.Add([]byte(fmt.Sprintf("key:%d", i)))
	}

	for i := 0; i < 1000; i++ {
		require.True(t, bf.MayContain([]byte(fmt.Sprintf("key:%d", i))))
	}

	raw := bf.MarshalBinary()
	decoded, err := UnmarshalBloomFilter(raw)
	require.NoError(t, err)

	falsePositives := 0
	for i := 1000; i < 2000; i++ {
		if decoded.MayContain([]byte(fmt.Sprintf("key:%d", i))) {
			falsePositives++
		}
	}
	require.Less(t, falsePositives, 40) // well within ~1% expectation
}

func TestWALRecoveryAndTornTail(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	eng, err := OpenEngine(EngineConfig{
		Dir:                dir,
		MemtableFlushBytes: 10 * 1024 * 1024,
	})
	require.NoError(t, err)

	require.NoError(t, eng.Put(ctx, []byte("k1"), []byte("v1"), 0))
	require.NoError(t, eng.Put(ctx, []byte("k2"), []byte("v2"), 0))
	require.NoError(t, eng.Close())

	// Append torn garbage bytes to the active WAL file
	matches, err := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	require.NoError(t, err)
	require.Len(t, matches, 1)

	f, err := os.OpenFile(matches[0], os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = f.Write([]byte("corrupt-torn-record-tail"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	// Reopen and verify committed records survive while torn tail is discarded
	eng2, err := OpenEngine(EngineConfig{Dir: dir})
	require.NoError(t, err)
	defer eng2.Close()

	v1, ok, err := eng2.Get(ctx, []byte("k1"))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("v1"), v1)

	v2, ok, err := eng2.Get(ctx, []byte("k2"))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("v2"), v2)
}

func TestFlushAndCompaction(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	now := time.Now()

	eng, err := OpenEngine(EngineConfig{
		Dir:                dir,
		MemtableFlushBytes: 256, // trigger frequent flushes
		TombstoneTTL:       time.Second,
		NowFn:              func() time.Time { return now },
	})
	require.NoError(t, err)
	defer eng.Close()

	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("user:%02d", i%5))
		v := []byte(fmt.Sprintf("val-%02d", i))
		require.NoError(t, eng.Put(ctx, k, v, 0))
	}
	require.NoError(t, eng.Delete(ctx, []byte("user:00")))

	require.GreaterOrEqual(t, len(eng.SSTablesSnapshot()), 4)

	// Advance clock past tombstone TTL and compact
	now = now.Add(2 * time.Second)
	compactor := NewCompactor(eng, 4)
	ran, err := compactor.Compact()
	require.NoError(t, err)
	require.True(t, ran)

	_, ok, err := eng.Get(ctx, []byte("user:00"))
	require.NoError(t, err)
	require.False(t, ok)

	val, ok, err := eng.Get(ctx, []byte("user:04"))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte("val-19"), val)
}

func FuzzWALRecordDecode(f *testing.F) {
	valid := encodeWALRecord(WALRecord{
		Seq:       1,
		Kind:      RecordPut,
		ExpiresAt: 0,
		Key:       []byte("hello"),
		Value:     []byte("world"),
	})
	f.Add(valid)
	f.Add([]byte("short"))

	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal-000001.log")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _, _ = ReplayWAL(p)
	})
}

func BenchmarkEnginePutGet(b *testing.B) {
	dir := b.TempDir()
	ctx := context.Background()
	eng, err := OpenEngine(EngineConfig{Dir: dir})
	if err != nil {
		b.Fatal(err)
	}
	defer eng.Close()

	key := []byte("bench:key:1")
	val := []byte("bench-value-payload-0123456789")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := eng.Put(ctx, key, val, 0); err != nil {
			b.Fatal(err)
		}
		if _, _, err := eng.Get(ctx, key); err != nil {
			b.Fatal(err)
		}
	}
}
