package termite_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/codercollo/termite"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedCRUDAndLimits(t *testing.T) {
	db, err := termite.Open(t.TempDir())
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()

	// Size limits: 1 KB key, 10 KB key+value
	require.ErrorIs(t, db.Put(ctx, make([]byte, 1025), []byte("v")), termite.ErrKeyTooLarge)
	require.ErrorIs(t, db.Put(ctx, []byte("k"), make([]byte, 10*1024)), termite.ErrEntryTooLarge)

	// Put and Get
	require.NoError(t, db.Put(ctx, []byte("user:1"), []byte("Collins")))
	got, err := db.Get(ctx, []byte("user:1"))
	require.NoError(t, err)
	require.Equal(t, []byte("Collins"), got)

	// TTL expiration
	require.NoError(t, db.Put(ctx, []byte("temp"), []byte("123"), termite.WithTTL(40*time.Millisecond)))
	time.Sleep(60 * time.Millisecond)
	_, err = db.Get(ctx, []byte("temp"))
	require.ErrorIs(t, err, termite.ErrKeyNotFound)

	// Delete
	require.NoError(t, db.Delete(ctx, []byte("user:1")))
	_, err = db.Get(ctx, []byte("user:1"))
	require.ErrorIs(t, err, termite.ErrKeyNotFound)
}

func TestPutIfAbsentSingleWinner(t *testing.T) {
	db, err := termite.Open(t.TempDir())
	require.NoError(t, err)
	defer db.Close()

	ctx := context.Background()
	const callers = 100

	var winners atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			err := db.PutIfAbsent(ctx, []byte("payment:dedup:99"), []byte("claimed"))
			if err == nil {
				winners.Add(1)
			}
		}(i)
	}

	close(start)
	wg.Wait()

	require.Equal(t, int32(1), winners.Load())
}
