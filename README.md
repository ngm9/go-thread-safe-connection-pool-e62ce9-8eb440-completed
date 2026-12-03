### Task Overview
Your company operates a high-throughput microservice that relies on an external scoring engine via network connections. Recent instability and resource exhaustion led to the need for a new, thread-safe connection pooling library written in idiomatic Go. You are tasked with designing and implementing this core infrastructure component, focusing on concurrent access safety, resource management efficiency, and robustness against leaks or deadlocks. Business continuity demands that connections be reused, failures be detected promptly, and pool shutdowns occur gracefully so that no active work is lost or interrupted under load.

### Objectives
- Provide a connection pool implementation that prevents more than 10 live connections at any given time and safely coordinates concurrent Acquires and Releases.
- Ensure background health-checking of idle connections is automatic and does not leak goroutines or allow stale/unhealthy connections to be lent out.
- Implement graceful shutdown: reject new connection attempts, wait for all returns, and properly close all resources.
- Organize code into logical packages/files, separating pool core, connection, and supporting utilities and tests.
- Use Go concurrency primitives idiomatically.
- Include a sample runner to demonstrate real concurrent clients acquiring and releasing connections from the pool.
- Provide robust error handling and ensure that the pool cannot deadlock or leak resources in edge scenarios.

### How to Verify
- Use the sample runner to start 5 or more worker goroutines all competing for pooled connections; ensure no data races or deadlocks occur (use `go test -race`).
- Confirm that no more than the configured maximum number of connections are created simultaneously.
- Shut down the pool during active load and validate all inflight work completes, all connections are closed, and no new acquires succeed post-initiation.
- Simulate unhealthy connections in health checks and verify they are not reused by clients.
- Review code structure: connection pool logic and synchronization must be encapsulated, with clear boundaries and separation from business logic.

### Helpful Tips
- Consider how to use buffered channels or semaphores to regulate the maximum number of live connections.
- Think about isolating connection creation and health management logic behind interfaces for testability and abstraction.
- Explore how sync.Mutex and sync.WaitGroup might coordinate shared state or pending connection tracking.
- Review the appropriate use of Go's defer and sync.Once for initialization and shutdown safety.
- Analyze error handling strategies for goroutines, especially during connection health-checking and shutdown sequences.4

Concurrent connection pool (Go)
A small, dependency-free connection pool built around a generic `pool.Conn` interface.
It demonstrates bounded concurrent acquisition, exclusive borrowing, idle health checks, context-aware waiting, and graceful shutdown.

Requirements
Go 1.22 or newer

Run tests
```sh
go test ./...
go test -race ./...
go test -count=100 ./internal/pool/...
```
Run the concurrent-client example
```sh
go run ./cmd/runner
```
Press Ctrl+C to initiate shutdown. The runner creates a pool capped at ten live
connections and starts five workers, each performing four simulated jobs.
Connection contract
Implement `pool.Conn` for the resource being pooled:
```go
type Conn interface {
    Ping(ctx context.Context) error
    Close() error
}
```
`Ping` must be safe for the pool to call while the connection is idle and must
honour context cancellation. `Close` should be idempotent. For a real protocol,
implement `Ping` using a protocol-level health request; do not blindly read from
an arbitrary stream because that could consume application data.
The pool validates connections when checking them out and periodically checks
idle connections. Validation on checkout is intentional: a connection can fail
immediately after a background health check.
Lifecycle semantics
`Acquire(ctx)` waits when the pool is at capacity and can be cancelled.
Capacity reservation includes in-progress factory calls, so concurrent
creation cannot exceed `MaxConns`.
A successful `Acquire` must be paired with exactly one `Release`.
`Shutdown(ctx)` immediately rejects new acquisitions, stops health checking,
closes idle connections, and waits for borrowed connections and in-progress
creation to finish. If its context expires, the pool remains in the closing
state; borrowers can still release, and a later `Shutdown` call can wait again.
Factories must honour their context. Health checks must honour their context.
Go cannot forcibly stop user-supplied code that ignores cancellation.
Package layout
`internal/pool/connection.go`: connection and factory contracts
`internal/pool/options.go`: pool configuration
`internal/pool/errors.go`: exported sentinel errors
`internal/pool/pool.go`: pool state, acquisition, release, health checking,
statistics, and shutdown
`internal/pool/pool_test.go`: unit, concurrency, lifecycle, and failure tests
`cmd/runner/main.go`: concurrent demonstration clients
Design note
The generic interface intentionally does not assume TCP, database, or RPC
semantics. A concrete adapter owns protocol-specific liveness checks and close
behaviour. The pool's maximum includes both established connections and
connections currently being created.
