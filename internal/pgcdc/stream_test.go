package pgcdc

import (
	"context"
	"errors"
	"testing"
	"time"
)

type stubRefresher struct {
	calls int
	err   error
}

func (s *stubRefresher) Refresh(_ context.Context) error {
	s.calls++
	return s.err
}

func TestEnsureCacheBootstrappedRetriesUntilSuccess(t *testing.T) {
	ref := &stubRefresher{err: errors.New("connection refused")}
	c := &Consumer{cacheRefresh: ref}

	// First attempt fails (PG still booting) -> stays unbootstrapped.
	if err := c.ensureCacheBootstrapped(context.Background()); err == nil {
		t.Fatal("expected error when PG is unreachable")
	}
	if c.CacheBootstrapped() {
		t.Fatal("expected CacheBootstrapped=false after failed refresh")
	}

	// PG comes up -> retry succeeds and marks bootstrapped.
	ref.err = nil
	if err := c.ensureCacheBootstrapped(context.Background()); err != nil {
		t.Fatalf("unexpected error on retry: %v", err)
	}
	if !c.CacheBootstrapped() {
		t.Fatal("expected CacheBootstrapped=true after successful refresh")
	}

	// Subsequent calls are no-ops once bootstrapped.
	if err := c.ensureCacheBootstrapped(context.Background()); err != nil {
		t.Fatalf("unexpected error on no-op call: %v", err)
	}
	if ref.calls != 2 {
		t.Fatalf("expected exactly 2 refresh calls, got %d", ref.calls)
	}
}

func TestNextReconnectBackoff(t *testing.T) {
	maxB := 30 * time.Second
	if got := nextReconnectBackoff(1*time.Second, maxB); got != 2*time.Second {
		t.Errorf("got %v, want 2s", got)
	}
	if got := nextReconnectBackoff(20*time.Second, maxB); got != 30*time.Second {
		t.Errorf("got %v, want 30s cap", got)
	}
}

func TestVerifyReportOKStreamRequirement(t *testing.T) {
	base := VerifyReport{
		WALLevel:           "logical",
		HasReplicationRole: true,
		PublicationExists:  true,
		NATSConnected:      true,
		NATSStreamFound:    false,
		NATSStreamRequired: false, // manage_stream=true: stream will be created on serve
	}
	if !base.OK("nats") {
		t.Fatal("expected OK=true when manage_stream=true and stream not yet created")
	}

	base.NATSStreamRequired = true // manage_stream=false: stream must already exist
	if base.OK("nats") {
		t.Fatal("expected OK=false when manage_stream=false and stream is missing")
	}

	base.NATSStreamFound = true
	if !base.OK("nats") {
		t.Fatal("expected OK=true when stream is found")
	}
}
