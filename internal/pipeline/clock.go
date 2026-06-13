package pipeline

import "time"

// systemClock is the production aggregator.Clock backed by the wall clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }
