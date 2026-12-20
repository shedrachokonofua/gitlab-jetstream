package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
)

func TestStdoutSinkWritesJSONL(t *testing.T) {
	var buf bytes.Buffer
	m := metrics.New()
	s := NewStdoutSink(&buf, m)

	ev := event.New(event.BuildParams{
		ID:          "gitlab-pg:0/10:1",
		SourceURL:   "https://gitlab.example.com",
		SourceKind:  "pg",
		NATSSubject: "gitlab.acme.api.git.push",
		Type:        "gitlab.git.push.v1",
		CESubject:   "acme/api/refs/main",
		Time:        time.Now().UTC(),
		Sequence:    16,
		Domain:      "git",
		Verb:        "push",
	})

	if err := s.Publish(context.Background(), ev); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("invalid JSONL output: %v", err)
	}
	if rec["nats_subject"] != "gitlab.acme.api.git.push" {
		t.Errorf("unexpected nats_subject: %v", rec["nats_subject"])
	}
}
