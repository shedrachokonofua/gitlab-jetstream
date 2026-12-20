package sink

import (
	"context"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
)

// Sink publishes normalized CloudEvents 1.0 envelopes durably.
// Implementations MUST not return nil until the message is durably accepted
// (for JetStream, after receiving PubAck).
type Sink interface {
	Publish(ctx context.Context, ev event.Envelope) error
	Ready() bool
	Close() error
}
