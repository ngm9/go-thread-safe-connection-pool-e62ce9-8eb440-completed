package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeConn struct {
	id       int64
	closed   atomic.Bool
	bad      atomic.Bool
	pings    atomic.Int64
	closeCnt atomic.Int64
}

func (c *fakeConn) Ping(ctx context.Context) error {
	c.pings.Add(1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if c.closed.Load() || c.bad.Load() {
		return errors.New("unhealthy connection")
	}
	return nil
}
func (c *fakeConn) Close() error {
	c.closeCnt.Add(1)
	c.closed.Store(true)
	return nil
}

type fakeFactory struct {
	created atomic.Int64
	live    atomic.Int64
	maxLive atomic.Int64
	fail    atomic.Bool
}

func (f *fakeFactory) create(context.Context) (Conn, error) {
	if f.fail.Load() {
		return nil, errors.New("factory failure")
	}
	live := f.live.Add(1)
	for {
		old := f.maxLive.Load()
		if live <= old || f.maxLive.CompareAndSwap(old, live) {
			break
		}
	}
	id := f.created.Add(1)
	return &countedConn{fakeConn: &fakeConn{id: id}, live: &f.live}, nil
}

type countedConn struct {
	*fakeConn
	live *atomic.Int64
}

func (c *countedConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.closeCnt.Add(1)
		c.live.Add(-1)
	}
	return nil
}

func newTestPool(t *testing.T, max int, interval time.Duration, factory Factory) *Pool {
	t.Helper()
	p, err := New(Options{MaxConns: max, HealthCheckInterval: interval, HealthCheckTimeout: 50 * time.Millisecond}, factory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Errorf("cleanup shutdown: %v", err)
		}
	})
	return p
}

func TestNewRejectsInvalidConfiguration(t *testing.T) {
	if _, err := New(Options{MaxConns: 0}, func(context.Context) (Conn, error) { return &fakeConn{}, nil }); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("got %v", err)
	}
}

func TestAcquireReleaseAndReuse(t *testing.T) {
	f := &fakeFactory{}
	p := newTestPool(t, 1, time.Hour, f.create)
	c1, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c1); err != nil {
		t.Fatal(err)
	}
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if c1 != c2 {
		t.Fatal("expected released connection to be reused")
	}
	if f.created.Load() != 1 {
		t.Fatalf("created %d connections", f.created.Load())
	}
	if err := p.Release(c2); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentAcquiresNeverExceedMaximum(t *testing.T) {
	f := &fakeFactory{}
	p := newTestPool(t, 10, time.Hour, f.create)
	const workers, iterations = 60, 20
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				c, err := p.Acquire(ctx)
				cancel()
				if err != nil {
					errs <- err
					return
				}
				time.Sleep(time.Millisecond)
				if err := p.Release(c); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got := f.maxLive.Load(); got > 10 {
		t.Fatalf("maximum live connections = %d", got)
	}
	if got := p.Stats().Total; got > 10 {
		t.Fatalf("pool total = %d", got)
	}
}

func TestAcquireWaitIsCancelled(t *testing.T) {
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { return &fakeConn{}, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := p.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
}

func TestFactoryFailureDoesNotConsumeCapacity(t *testing.T) {
	f := &fakeFactory{}
	f.fail.Store(true)
	p := newTestPool(t, 1, time.Hour, f.create)
	if _, err := p.Acquire(context.Background()); err == nil {
		t.Fatal("expected factory error")
	}
	f.fail.Store(false)
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
}

func TestUnhealthyIdleConnectionIsDiscarded(t *testing.T) {
	var made atomic.Pointer[fakeConn]
	factory := func(context.Context) (Conn, error) { c := &fakeConn{}; made.Store(c); return c, nil }
	p := newTestPool(t, 1, time.Hour, factory)
	c1, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c1); err != nil {
		t.Fatal(err)
	}
	made.Load().bad.Store(true)
	c2, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		t.Fatal("unhealthy connection was reissued")
	}
	if err := p.Release(c2); err != nil {
		t.Fatal(err)
	}
}

func TestBackgroundHealthCheckerRemovesUnhealthyIdleConnection(t *testing.T) {
	var made atomic.Pointer[fakeConn]
	factory := func(context.Context) (Conn, error) { c := &fakeConn{}; made.Store(c); return c, nil }
	p := newTestPool(t, 1, 10*time.Millisecond, factory)
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	made.Load().bad.Store(true)
	deadline := time.Now().Add(time.Second)
	for p.Stats().Total != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := p.Stats().Total; got != 0 {
		t.Fatalf("unhealthy idle connection remains: %d", got)
	}
}

func TestDoubleReleaseIsRejected(t *testing.T) {
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { return &fakeConn{}, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); !errors.Is(err, ErrInvalidRelease) {
		t.Fatalf("got %v", err)
	}
}

func TestShutdownRejectsAcquireAndWaitsForBorrower(t *testing.T) {
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { return &fakeConn{}, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := p.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline, got %v", err)
	}
	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := p.Shutdown(ctx2); err != nil {
		t.Fatal(err)
	}
	if got := p.Stats().Total; got != 0 {
		t.Fatalf("connections remain after shutdown: %d", got)
	}
}

func TestShutdownClosesIdleConnections(t *testing.T) {
	var made atomic.Pointer[fakeConn]
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { c := &fakeConn{}; made.Store(c); return c, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if !made.Load().closed.Load() {
		t.Fatal("idle connection was not closed")
	}
}

func TestShutdownWaitsForConnectionCreation(t *testing.T) {
	started, unblock := make(chan struct{}), make(chan struct{})
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { close(started); <-unblock; return &fakeConn{}, nil })
	acquireDone := make(chan error, 1)
	go func() { _, err := p.Acquire(context.Background()); acquireDone <- err }()
	<-started
	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		shutdownDone <- p.Shutdown(ctx)
	}()
	deadline := time.Now().Add(time.Second)
	for !p.Stats().Closed && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !p.Stats().Closed {
		t.Fatal("shutdown did not enter closing state")
	}
	close(unblock)
	if err := <-acquireDone; !errors.Is(err, ErrClosed) {
		t.Fatalf("acquire got %v", err)
	}
	if err := <-shutdownDone; err != nil {
		t.Fatal(err)
	}
}

func TestNilFactoryResultIsError(t *testing.T) {
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { return nil, nil })
	if _, err := p.Acquire(context.Background()); !errors.Is(err, ErrNilConnection) {
		t.Fatalf("got %v", err)
	}
}

func TestManyShutdownCallsAreSafe(t *testing.T) {
	p := newTestPool(t, 2, time.Hour, func(context.Context) (Conn, error) { return &fakeConn{}, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = p.Shutdown(ctx)
		}()
	}
	if err := p.Release(c); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func TestConcurrentReleaseDoesNotPanic(t *testing.T) {
	p := newTestPool(t, 1, time.Hour, func(context.Context) (Conn, error) { return &fakeConn{}, nil })
	c, err := p.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = p.Release(c) }()
	}
	wg.Wait()
	if p.Stats().Total != 1 {
		t.Fatal(fmt.Sprintf("unexpected stats: %+v", p.Stats()))
	}
}
