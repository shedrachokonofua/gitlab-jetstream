package sink

import (
	"context"
	"sync"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
)

// MemorySink records published events in memory for tests.
type MemorySink struct {
	mu     sync.Mutex
	events []event.Envelope
	err    error
}

// NewMemorySink creates an empty MemorySink.
func NewMemorySink() *MemorySink {
	return &MemorySink{}
}

// SetError configures Publish to fail with err until cleared.
func (m *MemorySink) SetError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

// Publish appends ev to the in-memory slice unless an error is injected.
func (m *MemorySink) Publish(_ context.Context, ev event.Envelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	m.events = append(m.events, ev)
	return nil
}

// Events returns a copy of all published events.
func (m *MemorySink) Events() []event.Envelope {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]event.Envelope, len(m.events))
	copy(out, m.events)
	return out
}

// Reset clears recorded events.
func (m *MemorySink) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = nil
}

// Ready returns true.
func (m *MemorySink) Ready() bool { return true }

// Close returns nil.
func (m *MemorySink) Close() error { return nil }
