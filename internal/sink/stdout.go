package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
)

// StdoutSink writes each CloudEvent as a single JSON line (JSONL) with its target NATS subject.
type StdoutSink struct {
	mu      sync.Mutex
	w       io.Writer
	metrics *metrics.Metrics
}

// NewStdoutSink returns a Sink that writes JSONL records to w.
func NewStdoutSink(w io.Writer, m *metrics.Metrics) *StdoutSink {
	if m != nil {
		m.NATSConnected.Set(1)
	}
	return &StdoutSink{w: w, metrics: m}
}

type stdoutRecord struct {
	NATSSubject string            `json:"nats_subject"`
	Headers     map[string]string `json:"headers"`
	Event       event.Envelope    `json:"event"`
}

// Publish encodes the CloudEvent and writes one JSON line.
func (s *StdoutSink) Publish(_ context.Context, ev event.Envelope) error {
	line, err := json.Marshal(stdoutRecord{
		NATSSubject: ev.NATSSubject,
		Headers:     ev.Headers(),
		Event:       ev,
	})
	if err != nil {
		if s.metrics != nil {
			s.metrics.PublishErrorsTotal.WithLabelValues(ev.SourceKind).Inc()
		}
		return fmt.Errorf("marshal stdout event: %w", err)
	}
	line = append(line, '\n')

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.w.Write(line); err != nil {
		if s.metrics != nil {
			s.metrics.PublishErrorsTotal.WithLabelValues(ev.SourceKind).Inc()
		}
		return fmt.Errorf("write stdout event: %w", err)
	}
	if s.metrics != nil {
		s.metrics.EventsPublishedTotal.WithLabelValues(ev.SourceKind, ev.Domain, ev.Verb).Inc()
		s.metrics.LastEventTimestampSecs.Set(float64(ev.Time.Unix()))
	}
	return nil
}

// Ready is always true for StdoutSink.
func (s *StdoutSink) Ready() bool { return true }

// Close is a no-op for StdoutSink.
func (s *StdoutSink) Close() error { return nil }
