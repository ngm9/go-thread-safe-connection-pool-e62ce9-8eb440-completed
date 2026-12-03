package main

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"sync"
	"time"

	"connectionpooltask/internal/pool"
)

func main() {
	maxConns := 10
	p := pool.NewConnPool(maxConns)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go p.StartHealthChecker(ctx)

	var wg sync.WaitGroup

	workerCount := 5

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				conn, err := p.Acquire(ctx)
				if err != nil {
					fmt.Printf("Worker %d: failed to acquire: %v\n", id, err)
					return
				}
				fmt.Printf("Worker %d: acquired connection %d\n", id, conn.ID)
				// Simulate work
				time.Sleep(time.Duration(rand.Intn(400)+100) * time.Millisecond)
				p.Release(conn)
				fmt.Printf("Worker %d: released connection %d\n", id, conn.ID)
			}
		}(i)
	}

	// Handle graceful shutdown
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-c:
		fmt.Println("\nSignal received. Shutting down pool...")
		p.Shutdown()
	case <-time.After(10 * time.Second):
		fmt.Println("\nTimeout: Shutting down pool...")
		p.Shutdown()
	}

	wg.Wait()
}
