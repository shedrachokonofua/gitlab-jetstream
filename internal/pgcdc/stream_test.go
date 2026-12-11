package pgcdc

import (
	"testing"
	"time"
)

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
