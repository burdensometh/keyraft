package registry

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"keyraft/internal/domain"
)

// LeaseCollector bounds the amount of catalog work performed per cycle.
// Expiration is checked by the application even between collection cycles.
type LeaseCollector struct {
	Service  Service
	Interval time.Duration
	Budget   time.Duration
	Page     int
	MaxPages int
	Log      *slog.Logger
}

func (c LeaseCollector) Run(ctx context.Context) error {
	if c.Interval <= 0 || c.Budget <= 0 || c.Page < 1 || c.Page > domain.MaxPage || c.MaxPages < 1 {
		return fmt.Errorf("invalid lease collector limits")
	}
	timer := time.NewTimer(c.Interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			c.cycle(ctx)
			timer.Reset(c.Interval)
		}
	}
}

func (c LeaseCollector) cycle(ctx context.Context) {
	step, cancel := context.WithTimeout(ctx, c.Budget)
	defer cancel()
	var removed int64
	for i := 0; i < c.MaxPages; i++ {
		n, err := c.Service.Sweep(step, c.Page)
		if err != nil {
			if ctx.Err() == nil {
				c.Log.Warn("expired view collection interrupted", "deleted", removed, "error", err)
			}
			return
		}
		removed += n
		if n < int64(c.Page) {
			break
		}
	}
	if removed > 0 {
		c.Log.Info("expired views collected", "deleted", removed)
	}
}
