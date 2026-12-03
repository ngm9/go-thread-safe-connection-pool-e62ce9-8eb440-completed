package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"connectionpooltask/internal/pool"
)

// demoConn stands in for an application-specific connection. Replace it with
// a database, RPC, or protocol connection that implements pool.Conn.
type demoConn struct {
	id     int64
	closed atomic.Bool
}

func (c *demoConn) Ping(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	if c.closed.Load() {
		return fmt.Errorf("connection %d is closed", c.id)
	}
	return nil
}
func (c *demoConn) Close() error {
	c.closed.Store(true)
	fmt.Printf("connection %d closed\n", c.id)
	return nil
}

func main() {
	var nextID atomic.Int64
	p, err := pool.New(pool.Options{
		MaxConns:            10,
		HealthCheckInterval: 5 * time.Second,
		HealthCheckTimeout:  time.Second,
	}, func(ctx context.Context) (pool.Conn, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		id := nextID.Add(1)
		fmt.Printf("created connection %d\n", id)
		return &demoConn{id: id}, nil
	})
	if err != nil {
		panic(err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	const workers, jobsPerWorker = 5, 4
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for job := 0; job < jobsPerWorker; job++ {
				conn, err := p.Acquire(ctx)
				if err != nil {
					if ctx.Err() == nil {
						fmt.Printf("worker %d acquire: %v\n", id, err)
					}
					return
				}
				fmt.Printf("worker %d acquired a connection (job %d)\n", id, job+1)
				time.Sleep(time.Duration(rand.Intn(400)+100) * time.Millisecond)
				if err := p.Release(conn); err != nil {
					fmt.Printf("worker %d release: %v\n", id, err)
					return
				}
				fmt.Printf("worker %d released its connection\n", id)
			}
		}(worker)
	}

	workersDone := make(chan struct{})
	go func() { wg.Wait(); close(workersDone) }()
	select {
	case <-ctx.Done():
		fmt.Println("shutdown signal received")
	case <-workersDone:
		fmt.Println("all worker jobs completed")
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := p.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("pool shutdown: %v\n", err)
	}
	// If shutdown was triggered by a signal, workers may still be unwinding.
	select {
	case <-workersDone:
	case <-time.After(2 * time.Second):
		fmt.Println("workers did not finish before runner exit")
	}
	fmt.Printf("final pool stats: %+v\n", p.Stats())
}
