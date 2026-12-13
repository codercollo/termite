package termite

import (
	"errors"
	"fmt"
)

var (
	ErrKeyEmpty      = errors.New("termite: key must not be empty")
	ErrKeyTooLarge   = errors.New("termite: key exceeds maximum size")
	ErrEntryTooLarge = errors.New("termite: key and value exceed maximum size")
	ErrKeyNotFound   = errors.New("termite: key not found")
	ErrKeyExists     = errors.New("termite: key already exists")
	ErrClosed        = errors.New("termite: store is closed")
	ErrCorruptRecord = errors.New("termite: corrupt record checksum")
	ErrUnavailable   = errors.New("termite: insufficient healthy replicas")
	ErrWriteTimeout  = errors.New("termite: write timed out")
	ErrDiskFull      = errors.New("termite: disk full")
	ErrUnauthorized  = errors.New("termite: unauthorized")
	ErrConflict      = errors.New("termite: version conflict")
)

func WrapError(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("termite %s: %w", op, err)
}
