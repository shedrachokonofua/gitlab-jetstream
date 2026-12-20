package registry

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/sink"
)

const maxNotificationBodyBytes = 4 << 20 // 4 MiB

// NotificationEnvelope is the standard Docker/OCI Distribution v2 webhook payload.
type NotificationEnvelope struct {
	Events []NotificationEvent `json:"events"`
}

// NotificationEvent is a single event inside a Container Registry notification batch.
type NotificationEvent struct {
	ID        string             `json:"id"`
	Timestamp time.Time          `json:"timestamp"`
	Action    string             `json:"action"`
	Target    NotificationTarget `json:"target"`
	Actor     NotificationActor  `json:"actor"`
}

// NotificationTarget describes the image manifest, chart, or blob affected.
type NotificationTarget struct {
	MediaType  string `json:"mediaType"`
	Size       int64  `json:"size"`
	Length     int64  `json:"length"`
	Digest     string `json:"digest"`
	Repository string `json:"repository"`
	Tag        string `json:"tag"`
}

// NotificationActor describes the authenticated user from the Registry token.
type NotificationActor struct {
	Name string `json:"name"`
}

// Handler receives Bearer-authenticated Container Registry notifications on POST /registry,
// filters push/delete events (dropping pull), and publishes CloudEvents 1.0 envelopes.
type Handler struct {
	bearerToken string
	externalURL string
	prefix      string
	sink        sink.Sink
	metrics     *metrics.Metrics
	logger      *slog.Logger
	seq         atomic.Int64
}

// NewHandler creates a Container Registry notification HTTP handler.
func NewHandler(bearerToken, externalURL, subjectPrefix string, outSink sink.Sink, m *metrics.Metrics, logger *slog.Logger) *Handler {
	h := &Handler{
		bearerToken: bearerToken,
		externalURL: strings.TrimRight(externalURL, "/"),
		prefix:      event.SanitizeToken(subjectPrefix),
		sink:        outSink,
		metrics:     m,
		logger:      logger,
	}
	h.seq.Store(time.Now().UTC().UnixNano())
	return h
}

// ServeHTTP validates Bearer auth, decodes the registry notification envelope, and publishes events.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if !h.authorize(r.Header.Get("Authorization")) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxNotificationBodyBytes+1))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}
	if len(body) > maxNotificationBodyBytes {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}

	var payload NotificationEnvelope
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}

	for _, ev := range payload.Events {
		action := strings.ToLower(strings.TrimSpace(ev.Action))
		if action != "push" && action != "delete" {
			if h.metrics != nil {
				reason := "unsupported_action"
				if action == "pull" {
					reason = "pull_ignored"
				}
				h.metrics.EventsDroppedTotal.WithLabelValues("registry", reason).Inc()
			}
			continue
		}

		// Drop raw layer/config blob uploads and GC blob deletes; emit manifest/index events only.
		// Allow empty mediaType on delete since some registry versions emit digest-only manifest deletes.
		if !isManifestEvent(action, ev.Target.MediaType) {
			if h.metrics != nil {
				h.metrics.EventsDroppedTotal.WithLabelValues("registry", "blob_ignored").Inc()
			}
			continue
		}

		ce := h.toCloudEvent(ev, action)
		if err := h.sink.Publish(r.Context(), ce); err != nil {
			if h.logger != nil {
				h.logger.ErrorContext(r.Context(), "failed to publish registry event", "event_id", ev.ID, "err", err)
			}
			http.Error(w, "event bus unavailable", http.StatusServiceUnavailable)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
}

func isManifestEvent(action, mediaType string) bool {
	mt := strings.ToLower(strings.TrimSpace(mediaType))
	if i := strings.IndexByte(mt, ';'); i >= 0 {
		mt = strings.TrimSpace(mt[:i])
	}
	if mt == "" {
		return action == "delete"
	}
	switch mt {
	case "application/vnd.docker.distribution.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.v1+prettyjws",
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.oci.image.index.v1+json":
		return true
	default:
		return false
	}
}

func (h *Handler) authorize(authHeader string) bool {
	if h.bearerToken == "" {
		return false
	}
	const bearerPrefix = "Bearer "
	if !strings.HasPrefix(authHeader, bearerPrefix) {
		return false
	}
	provided := strings.TrimPrefix(authHeader, bearerPrefix)
	return subtle.ConstantTimeCompare([]byte(provided), []byte(h.bearerToken)) == 1
}

func (h *Handler) toCloudEvent(ev NotificationEvent, verb string) event.Envelope {
	seq := h.seq.Add(1)
	id := strings.TrimSpace(ev.ID)
	if id == "" {
		id = fmt.Sprintf("seq-%d", seq)
	}

	repo := strings.Trim(strings.TrimSpace(ev.Target.Repository), "/")
	tag := strings.TrimSpace(ev.Target.Tag)
	digest := strings.TrimSpace(ev.Target.Digest)
	size := ev.Target.Size
	if size == 0 {
		size = ev.Target.Length
	}

	ceSubject := repo
	if tag != "" {
		ceSubject = fmt.Sprintf("%s:%s", repo, tag)
	} else if digest != "" {
		ceSubject = fmt.Sprintf("%s@%s", repo, digest)
	}

	var actor *event.Actor
	if name := strings.TrimSpace(ev.Actor.Name); name != "" {
		actor = &event.Actor{Username: name}
	}

	group := event.GroupFromProjectPath(repo)
	ent := &event.Entity{
		Kind:    "container_image",
		Project: repo,
		Group:   group,
	}
	if h.externalURL != "" && repo != "" {
		ent.URL = fmt.Sprintf("%s/%s/container_registry", h.externalURL, repo)
	}

	return event.New(event.BuildParams{
		ID:          event.RegistryEventID(id),
		SourceURL:   h.externalURL,
		SourceKind:  "registry",
		NATSSubject: event.ProjectSubject(h.prefix, repo, "registry", verb),
		Type:        event.EventType(h.prefix, "registry", verb),
		CESubject:   ceSubject,
		Time:        ev.Timestamp,
		Sequence:    seq,
		Domain:      "registry",
		Verb:        verb,
		Actor:       actor,
		Entity:      ent,
		Fields: map[string]any{
			"repository": repo,
			"tag":        tag,
			"digest":     digest,
			"media_type": ev.Target.MediaType,
			"size":       size,
		},
	})
}
