package termite

import "errors"

var (
	ErrNotFound = errors.New("termite: key not found")
	ErrKeyExists = errors.New("termite: key already exists")
	ErrClosed = errors.New("termite: database is closed")
)
