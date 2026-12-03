package pool

import "time"

type Options struct {
	MaxConns            int
	HealthCheckInterval time.Duration
	HealthCheckTimeout  time.Duration
}

func (o Options) withDefaults() Options {
	if o.HealthCheckInterval <= 0 {
		o.HealthCheckInterval = 30 * time.Second
	}
	if o.HealthCheckTimeout <= 0 {
		o.HealthCheckTimeout = 2 * time.Second
	}
	return o
}
