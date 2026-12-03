package pool

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestPoolConcurrency(t *testing.T) {
	pool := NewConnPool(4)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	acquireCount := 15
	results := make(chan error, acquireCount)

	for i := 0; i < acquireCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := pool.Acquire(ctx)
			if err == nil {
				time.Sleep(10 * time.Millisecond)
				pool.Release(conn)
			}
			results <- err
		}()
	}
	wg.Wait()
	close(results)

	success := 0
	for err := range results {
		if err == nil {
			success++
		}
	}
	if success != acquireCount {
		t.Errorf("expected all acquires to succeed (got %d/%d)", success, acquireCount)
	}
}
