package chronoq

import "time"

// Clock abstracts time so the scheduler can be driven deterministically in
// tests. The default is the wall clock.
type Clock interface {
	Now() time.Time
	// TimerAt returns a timer that fires once Now() >= deadline.
	TimerAt(deadline time.Time) Timer
}

// Timer is a one-shot timer.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) TimerAt(deadline time.Time) Timer {
	return realTimer{time.NewTimer(time.Until(deadline))}
}

type realTimer struct{ t *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.t.C }
func (t realTimer) Stop() bool          { return t.t.Stop() }
