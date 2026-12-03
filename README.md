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
- Analyze error handling strategies for goroutines, especially during connection health-checking and shutdown sequences.
