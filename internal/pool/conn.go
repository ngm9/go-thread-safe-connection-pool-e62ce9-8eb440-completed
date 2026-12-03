package pool

import "context"

// Conn is the minimal contract required by the pool. Implementations must make
// Ping and Close safe to call according to their own concurrency contract, and
// Ping must return promptly when its context is cancelled.
type Conn interface {
	Ping(ctx context.Context) error
	Close() error
}

// Factory creates one new connection. The pool reserves capacity before it
// calls Factory, so concurrent calls cannot exceed the configured limit.
type Factory func(ctx context.Context) (Conn, error)
