package workers

import "sync"

// Waker wakes held polls in this process when tasks may have become assignable.
type Waker struct {
	mu      sync.Mutex
	woken   chan struct{}
	stopped chan struct{}
	stop    sync.Once
}

// NewWaker returns a Waker that has not been woken or stopped.
func NewWaker() *Waker {
	return &Waker{woken: make(chan struct{}), stopped: make(chan struct{})}
}

// Woken returns a channel that is closed by the next Wake.
func (w *Waker) Woken() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.woken
}

// Wake releases every poll waiting on a channel returned by Woken.
func (w *Waker) Wake() {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.woken)
	w.woken = make(chan struct{})
}

// Stop ends all held polls, now and later: the poll handler answers 503 shutting_down to them and to every poll that
// arrives afterwards, without claiming a task. It is idempotent.
func (w *Waker) Stop() {
	w.stop.Do(func() { close(w.stopped) })
}

// Stopped returns a channel that is closed by Stop.
func (w *Waker) Stopped() <-chan struct{} {
	return w.stopped
}
