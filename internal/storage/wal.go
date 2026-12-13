package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	walHeaderSize = 4 + 8 + 1 + 8 + 4 + 4 // crc32 + seq + kind + ttl_ns + key_len + val_len
	maxWALRecord  = 64 * 1024 * 1024
)

type RecordKind uint8

const (
	RecordPut       RecordKind = 1
	RecordDelete    RecordKind = 2
	RecordPutAbsent RecordKind = 3
)

type WALRecord struct {
	Seq       uint64
	Kind      RecordKind
	ExpiresAt int64 // unix nanos, 0 if no TTL
	Key       []byte
	Value     []byte
}

type syncRequest struct {
	data []byte
	done chan error
}

type WAL struct {
	mu           sync.Mutex
	file         *os.File
	path         string
	seq          uint64
	batchMax     int
	batchWait    time.Duration
	pendingBytes int
	syncCh       chan syncRequest
	stopCh       chan struct{}
	wg           sync.WaitGroup
	closed       bool
}

func OpenWAL(dir string, seq uint64, batchMax int, batchWait time.Duration) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("wal mkdir: %w", err)
	}
	if batchMax <= 0 {
		batchMax = 256 * 1024
	}
	if batchWait <= 0 {
		batchWait = 2 * time.Millisecond
	}

	path := filepath.Join(dir, fmt.Sprintf("wal-%06d.log", seq))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("wal open: %w", err)
	}

	w := &WAL{
		file:      f,
		path:      path,
		seq:       seq,
		batchMax:  batchMax,
		batchWait: batchWait,
		syncCh:    make(chan syncRequest, 256),
		stopCh:    make(chan struct{}),
	}
	w.wg.Add(1)
	go w.syncLoop()
	return w, nil
}

func encodeWALRecord(rec WALRecord) []byte {
	payloadLen := 8 + 1 + 8 + 4 + 4 + len(rec.Key) + len(rec.Value)
	buf := make([]byte, 4+payloadLen)

	binary.BigEndian.PutUint64(buf[4:12], rec.Seq)
	buf[12] = byte(rec.Kind)
	binary.BigEndian.PutUint64(buf[13:21], uint64(rec.ExpiresAt))
	binary.BigEndian.PutUint32(buf[21:25], uint32(len(rec.Key)))
	binary.BigEndian.PutUint32(buf[25:29], uint32(len(rec.Value)))
	copy(buf[29:29+len(rec.Key)], rec.Key)
	copy(buf[29+len(rec.Key):], rec.Value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], crc)
	return buf
}

func (w *WAL) Append(rec WALRecord) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("wal: closed")
	}
	w.seq++
	rec.Seq = w.seq
	encoded := encodeWALRecord(rec)
	w.pendingBytes += len(encoded)
	flushNow := w.pendingBytes >= w.batchMax
	w.pendingBytes = 0
	w.mu.Unlock()

	done := make(chan error, 1)
	req := syncRequest{data: encoded, done: done}

	if flushNow {
		w.writeAndSyncBatch([]syncRequest{req})
		return <-done
	}

	select {
	case w.syncCh <- req:
		return <-done
	case <-w.stopCh:
		return errors.New("wal: closed")
	}
}

func (w *WAL) syncLoop() {
	defer w.wg.Done()
	ticker := time.NewTicker(w.batchWait)
	defer ticker.Stop()

	batch := make([]syncRequest, 0, 64)
	for {
		select {
		case req := <-w.syncCh:
			batch = append(batch, req)
			if len(batch) >= 64 {
				w.writeAndSyncBatch(batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				w.writeAndSyncBatch(batch)
				batch = batch[:0]
			}
		case <-w.stopCh:
			for {
				select {
				case req := <-w.syncCh:
					batch = append(batch, req)
				default:
					if len(batch) > 0 {
						w.writeAndSyncBatch(batch)
					}
					return
				}
			}
		}
	}
}

func (w *WAL) writeAndSyncBatch(batch []syncRequest) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		for _, r := range batch {
			r.done <- errors.New("wal: closed")
		}
		return
	}

	var combined []byte
	for _, r := range batch {
		combined = append(combined, r.data...)
	}

	var writeErr error
	if _, err := w.file.Write(combined); err != nil {
		writeErr = fmt.Errorf("wal write: %w", err)
	} else if err := w.file.Sync(); err != nil {
		writeErr = fmt.Errorf("wal sync: %w", err)
	}

	for _, r := range batch {
		r.done <- writeErr
	}
}

func (w *WAL) Path() string {
	return w.path
}

func (w *WAL) Seq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seq
}

func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.stopCh)
	w.mu.Unlock()

	w.wg.Wait()
	return w.file.Close()
}

// ReplayWAL reads valid records from a WAL file and discards any torn/corrupt tail record.
func ReplayWAL(path string) ([]WALRecord, uint64, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("wal replay open: %w", err)
	}
	defer f.Close()

	var records []WALRecord
	var maxSeq uint64
	var validOffset int64

	for {
		hdr := make([]byte, walHeaderSize)
		_, err := io.ReadFull(f, hdr)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				_ = f.Truncate(validOffset)
			}
			break
		}

		expectedCRC := binary.BigEndian.Uint32(hdr[0:4])
		seq := binary.BigEndian.Uint64(hdr[4:12])
		kind := RecordKind(hdr[12])
		expiresAt := int64(binary.BigEndian.Uint64(hdr[13:21]))
		keyLen := binary.BigEndian.Uint32(hdr[21:25])
		valLen := binary.BigEndian.Uint32(hdr[25:29])

		if uint64(keyLen)+uint64(valLen) > maxWALRecord {
			_ = f.Truncate(validOffset)
			break
		}

		rem := make([]byte, int(keyLen)+int(valLen))
		if _, err := io.ReadFull(f, rem); err != nil {
			_ = f.Truncate(validOffset)
			break
		}

		crcInput := make([]byte, (walHeaderSize-4)+len(rem))
		copy(crcInput, hdr[4:])
		copy(crcInput[walHeaderSize-4:], rem)

		if crc32.ChecksumIEEE(crcInput) != expectedCRC {
			_ = f.Truncate(validOffset)
			break
		}

		key := make([]byte, keyLen)
		val := make([]byte, valLen)
		copy(key, rem[:keyLen])
		copy(val, rem[keyLen:])

		records = append(records, WALRecord{
			Seq:       seq,
			Kind:      kind,
			ExpiresAt: expiresAt,
			Key:       key,
			Value:     val,
		})
		if seq > maxSeq {
			maxSeq = seq
		}
		validOffset += int64(walHeaderSize + len(rem))
	}

	return records, maxSeq, nil
}
