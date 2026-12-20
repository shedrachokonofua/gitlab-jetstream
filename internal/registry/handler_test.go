package registry

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
)

func TestRegistryHandlerAuthAndFiltering(t *testing.T) {
	mem := sink.NewMemorySink()
	m := metrics.New()
	h := NewHandler("super-secret-token", "https://gitlab.example.com", "gitlab", mem, m, nil)

	payload := `{
		"events": [
			{
				"id": "evt-blob-push-1",
				"timestamp": "2026-12-11T13:05:11Z",
				"action": "push",
				"target": {
					"mediaType": "application/octet-stream",
					"size": 1048576,
					"digest": "sha256:111111",
					"repository": "acme/platform/api"
				},
				"actor": { "name": "alice" }
			},
			{
				"id": "evt-layer-push-1",
				"timestamp": "2026-12-11T13:05:11Z",
				"action": "push",
				"target": {
					"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
					"size": 2048,
					"digest": "sha256:222222",
					"repository": "acme/platform/api"
				},
				"actor": { "name": "alice" }
			},
			{
				"id": "evt-push-1",
				"timestamp": "2026-12-11T13:05:12Z",
				"action": "push",
				"target": {
					"mediaType": "application/vnd.oci.image.manifest.v1+json",
					"size": 4096,
					"digest": "sha256:abcdef",
					"repository": "acme/platform/api",
					"tag": "v1.2.3"
				},
				"actor": { "name": "alice" }
			},
			{
				"id": "evt-blob-del-1",
				"timestamp": "2026-12-11T13:05:13Z",
				"action": "delete",
				"target": {
					"mediaType": "application/octet-stream",
					"digest": "sha256:333333",
					"repository": "acme/platform/api"
				}
			},
			{
				"id": "evt-pull-1",
				"timestamp": "2026-12-11T13:05:13Z",
				"action": "pull",
				"target": {
					"repository": "acme/platform/api",
					"tag": "v1.2.3"
				}
			},
			{
				"id": "evt-del-1",
				"timestamp": "2026-12-11T13:05:14Z",
				"action": "delete",
				"target": {
					"mediaType": "application/vnd.oci.image.manifest.v1+json",
					"digest": "sha256:deadbeef",
					"repository": "acme/platform/api"
				}
			}
		]
	}`

	// 1. Missing auth -> 401
	req := httptest.NewRequest(http.MethodPost, "/registry", bytes.NewBufferString(payload))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// 2. Wrong auth -> 401
	req = httptest.NewRequest(http.MethodPost, "/registry", bytes.NewBufferString(payload))
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", rec.Code)
	}

	// 3. Valid auth -> 200, emits push & delete, drops pull
	req = httptest.NewRequest(http.MethodPost, "/registry", bytes.NewBufferString(payload))
	req.Header.Set("Authorization", "Bearer super-secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	events := mem.Events()
	if len(events) != 2 {
		t.Fatalf("expected 2 events (push + delete), got %d", len(events))
	}
	if events[0].NATSSubject != "gitlab.acme.platform.api.registry.push" {
		t.Errorf("unexpected push subject: %q", events[0].NATSSubject)
	}
	if events[0].ID != "gitlab-reg:evt-push-1" {
		t.Errorf("unexpected push id: %q", events[0].ID)
	}
	if events[0].Data["tag"] != "v1.2.3" || events[0].Data["digest"] != "sha256:abcdef" {
		t.Errorf("unexpected push data: %+v", events[0].Data)
	}
	if events[1].NATSSubject != "gitlab.acme.platform.api.registry.delete" {
		t.Errorf("unexpected delete subject: %q", events[1].NATSSubject)
	}

	// 4. Sink failure -> 503 so registry retries
	mem.SetError(errors.New("nats down"))
	req = httptest.NewRequest(http.MethodPost, "/registry", bytes.NewBufferString(payload))
	req.Header.Set("Authorization", "Bearer super-secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on sink failure, got %d", rec.Code)
	}
}
