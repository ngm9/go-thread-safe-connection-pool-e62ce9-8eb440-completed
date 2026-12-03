package pool

import "errors"

var (
	ErrClosed          = errors.New("connection pool is shut down")
	ErrInvalidRelease  = errors.New("connection is not currently borrowed from this pool")
	ErrNilConnection   = errors.New("connection factory returned a nil connection")
	ErrInvalidCapacity = errors.New("maximum connections must be greater than zero")
)
