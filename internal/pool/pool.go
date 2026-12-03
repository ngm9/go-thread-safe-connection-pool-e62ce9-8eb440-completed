package pool

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type connState uint8

const (
	stateBorrowed connState = iota
	stateIdle
	stateChecking
)

type pooledConn struct {
	conn  Conn
	state connState // protected by Pool.mu
}

// Pool is a bounded, concurrency-safe pool. A connection is validated on
// checkout as well as by the background idle health checker.
type Pool struct {
	mu       sync.Mutex
	options  Options
	factory  Factory
	all      map[*pooledConn]struct{}
	idle     []*pooledConn
	creating int
	closed   bool

	// changed is replaced whenever pool state changes. Waiters select on the
	// old channel and retry after it is closed; this avoids condition-variable
	// waits that cannot be interrupted by a context cancellation.
	changed chan struct{}

	healthCtx    context.Context
	healthCancel context.CancelFunc
	healthWG     sync.WaitGroup
	healthDone   chan struct{}

	shutdownOnce sync.Once
}

func New(options Options, factory Factory) (*Pool, error) {
	if options.MaxConns <= 0 {
		return nil, ErrInvalidCapacity
	}
	if factory == nil {
		return nil, fmt.Errorf("connection factory must not be nil")
	}
	options = options.withDefaults()
	healthCtx, healthCancel := context.WithCancel(context.Background())
	p := &Pool{
		options: options, factory: factory,
		all: make(map[*pooledConn]struct{}), changed: make(chan struct{}),
		healthCtx: healthCtx, healthCancel: healthCancel, healthDone: make(chan struct{}),
	}
	p.healthWG.Add(1)
	go p.healthLoop()
	return p, nil
}

func (p *Pool) signalLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// Acquire returns an exclusively borrowed, healthy connection. The caller
// must call Release exactly once. A cancelled context interrupts waiting,
// connection creation (if the factory honours it), and checkout validation.
func (p *Pool) Acquire(ctx context.Context) (Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrClosed
		}

		var candidate *pooledConn
		for len(p.idle) > 0 {
			last := len(p.idle) - 1
			candidate = p.idle[last]
			p.idle = p.idle[:last]
			if candidate.state == stateIdle {
				candidate.state = stateChecking // reserve it while validating
				break
			}
			candidate = nil
		}
		if candidate != nil {
			p.mu.Unlock()
			err := candidate.conn.Ping(ctx)
			if err == nil {
				p.mu.Lock()
				if p.closed {
					delete(p.all, candidate)
					p.signalLocked()
					p.mu.Unlock()
					_ = candidate.conn.Close()
					return nil, ErrClosed
				}
				if _, exists := p.all[candidate]; exists && candidate.state == stateChecking {
					candidate.state = stateBorrowed
					p.signalLocked()
					p.mu.Unlock()
					return candidate.conn, nil
				}
				p.mu.Unlock()
				continue
			}

			p.mu.Lock()
			if ctx.Err() != nil {
				if _, exists := p.all[candidate]; exists && candidate.state == stateChecking && !p.closed {
					candidate.state = stateIdle
					p.idle = append(p.idle, candidate)
					p.signalLocked()
				}
				p.mu.Unlock()
				return nil, ctx.Err()
			}
			delete(p.all, candidate)
			p.signalLocked()
			p.mu.Unlock()
			_ = candidate.conn.Close()
			continue // discard unhealthy connection and try another/create one
		}

		if len(p.all)+p.creating < p.options.MaxConns {
			p.creating++ // reserve a slot before dropping the lock
			p.mu.Unlock()
			conn, err := p.factory(ctx)
			p.mu.Lock()
			p.creating--
			if err == nil && conn == nil {
				err = ErrNilConnection
			}
			if err != nil {
				p.signalLocked()
				closed := p.closed
				p.mu.Unlock()
				if closed {
					return nil, ErrClosed
				}
				return nil, fmt.Errorf("create connection: %w", err)
			}
			if p.closed || ctx.Err() != nil {
				p.signalLocked()
				closed := p.closed
				ctxErr := ctx.Err()
				p.mu.Unlock()
				_ = conn.Close()
				if closed {
					return nil, ErrClosed
				}
				return nil, ctxErr
			}
			entry := &pooledConn{conn: conn, state: stateBorrowed}
			p.all[entry] = struct{}{}
			p.signalLocked()
			p.mu.Unlock()
			return conn, nil
		}

		wait := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

// Release returns a borrowed connection to the pool. During shutdown it
// closes the connection instead of making it available again.
func (p *Pool) Release(conn Conn) error {
	if conn == nil {
		return ErrInvalidRelease
	}
	p.mu.Lock()
	var entry *pooledConn
	for candidate := range p.all {
		if candidate.conn == conn {
			entry = candidate
			break
		}
	}
	if entry == nil || entry.state != stateBorrowed {
		p.mu.Unlock()
		return ErrInvalidRelease
	}
	if p.closed {
		delete(p.all, entry)
		p.signalLocked()
		p.mu.Unlock()
		return entry.conn.Close()
	}
	entry.state = stateIdle
	p.idle = append(p.idle, entry)
	p.signalLocked()
	p.mu.Unlock()
	return nil
}

// Shutdown prevents new acquisitions, stops health checking, closes idle
// connections, and waits for in-flight creations and borrowed connections to
// finish. If ctx expires, shutdown remains in progress; later Release calls
// still close their connections and another Shutdown call can wait again.
func (p *Pool) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.shutdownOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.healthCancel()
		var toClose []Conn
		for entry := range p.all {
			if entry.state == stateIdle {
				delete(p.all, entry)
				toClose = append(toClose, entry.conn)
			}
		}
		p.idle = nil
		p.signalLocked()
		p.mu.Unlock()
		for _, conn := range toClose {
			_ = conn.Close()
		}
	})

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.healthDone:
	}

	for {
		p.mu.Lock()
		if len(p.all) == 0 && p.creating == 0 {
			p.mu.Unlock()
			return nil
		}
		wait := p.changed
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
}

// Stats returns a race-safe snapshot useful for observability and tests.
type Stats struct {
	Total    int
	Idle     int
	Borrowed int
	Creating int
	Closed   bool
}

func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := Stats{Total: len(p.all), Creating: p.creating, Closed: p.closed}
	for entry := range p.all {
		switch entry.state {
		case stateIdle:
			s.Idle++
		case stateBorrowed, stateChecking:
			s.Borrowed++
		}
	}
	return s
}

func (p *Pool) healthLoop() {
	defer p.healthWG.Done()
	defer close(p.healthDone)
	ticker := time.NewTicker(p.options.HealthCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.healthCtx.Done():
			return
		case <-ticker.C:
			p.checkIdleConnections()
		}
	}
}

func (p *Pool) checkIdleConnections() {
	p.mu.Lock()
	candidates := make([]*pooledConn, 0, len(p.idle))
	remaining := p.idle[:0]
	for _, entry := range p.idle {
		if entry.state == stateIdle {
			entry.state = stateChecking
			candidates = append(candidates, entry)
		} else {
			remaining = append(remaining, entry)
		}
	}
	p.idle = remaining
	p.signalLocked()
	p.mu.Unlock()

	for _, entry := range candidates {
		ctx, cancel := context.WithTimeout(p.healthCtx, p.options.HealthCheckTimeout)
		err := entry.conn.Ping(ctx)
		cancel()

		p.mu.Lock()
		_, exists := p.all[entry]
		if exists && entry.state == stateChecking {
			if err != nil || p.closed {
				delete(p.all, entry)
				p.signalLocked()
				p.mu.Unlock()
				_ = entry.conn.Close()
				continue
			}
			entry.state = stateIdle
			p.idle = append(p.idle, entry)
			p.signalLocked()
		}
		p.mu.Unlock()
	}
}
