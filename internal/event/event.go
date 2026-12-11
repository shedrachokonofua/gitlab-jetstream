package event

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// SpecVersion is the CNCF CloudEvents specification version emitted on all messages.
	SpecVersion = "1.0"
	// DataContentType is the CloudEvents structured content type.
	DataContentType = "application/json"
)

// Actor identifies the GitLab user (human or bot/service account) behind an event.
type Actor struct {
	ID       int64  `json:"id,omitempty"`
	Username string `json:"username,omitempty"`
	Name     string `json:"name,omitempty"`
	UserType int16  `json:"user_type"`
	IsBot    bool   `json:"is_bot"`
}

// NewActor constructs an Actor with deterministic bot detection from GitLab users.user_type.
// In GitLab, user_type == 0 is a human user; any non-zero value is a bot/service account.
func NewActor(id int64, username, name string, userType int16) *Actor {
	return &Actor{
		ID:       id,
		Username: username,
		Name:     name,
		UserType: userType,
		IsBot:    userType != 0,
	}
}

// Entity identifies the primary GitLab domain object associated with an event.
type Entity struct {
	Kind      string `json:"kind"`
	ID        int64  `json:"id,omitempty"`
	IID       int64  `json:"iid,omitempty"`
	ProjectID int64  `json:"project_id,omitempty"`
	Project   string `json:"project,omitempty"`
	Group     string `json:"group,omitempty"`
	URL       string `json:"url,omitempty"`
}

// Transition captures a semantic state change. Absent on pure creation events.
type Transition struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// Envelope is a CNCF CloudEvents 1.0 JSON message plus non-serialized NATS routing metadata.
type Envelope struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject"`
	Time            time.Time      `json:"time"`
	Sequence        int64          `json:"sequence"`
	DataContentType string         `json:"datacontenttype"`
	Data            map[string]any `json:"data"`

	// Routing and observability metadata (not serialized inside the JSON body).
	NATSSubject string `json:"-"`
	SourceKind  string `json:"-"` // "pg", "registry", "internal"
	Domain      string `json:"-"` // e.g. "mr", "pipeline", "terraform", "security", "admin"
	Verb        string `json:"-"` // e.g. "merged", "failed", "state_applied", "new_ip"
	IsBot       bool   `json:"-"`
}

// BuildParams collects fields for constructing a canonical CloudEvents 1.0 Envelope.
type BuildParams struct {
	ID          string
	SourceURL   string
	SourceKind  string
	NATSSubject string
	Type        string
	CESubject   string
	Time        time.Time
	Sequence    int64
	Domain      string
	Verb        string
	Actor       *Actor
	Entity      *Entity
	Transition  *Transition
	Fields      map[string]any
}

// New constructs a CloudEvents 1.0 Envelope with canonical fields and flattened data payload.
func New(p BuildParams) Envelope {
	ts := p.Time
	if ts.IsZero() {
		ts = time.Now().UTC()
	} else {
		ts = ts.UTC()
	}

	data := make(map[string]any, len(p.Fields)+3)
	for k, v := range p.Fields {
		if v != nil {
			data[k] = v
		}
	}
	isBot := false
	if p.Actor != nil {
		data["actor"] = p.Actor
		isBot = p.Actor.IsBot
	}
	if p.Entity != nil {
		data["entity"] = p.Entity
	}
	if p.Transition != nil {
		data["transition"] = p.Transition
	}

	return Envelope{
		SpecVersion:     SpecVersion,
		ID:              p.ID,
		Source:          strings.TrimRight(p.SourceURL, "/"),
		Type:            p.Type,
		Subject:         p.CESubject,
		Time:            ts,
		Sequence:        p.Sequence,
		DataContentType: DataContentType,
		Data:            data,
		NATSSubject:     p.NATSSubject,
		SourceKind:      p.SourceKind,
		Domain:          p.Domain,
		Verb:            p.Verb,
		IsBot:           isBot,
	}
}

// Headers returns the required NATS headers for every message (DESIGN.md Section 3.2).
func (e Envelope) Headers() map[string]string {
	isBot := "false"
	if e.IsBot {
		isBot = "true"
	}
	return map[string]string{
		"Nats-Msg-Id":     e.ID,
		"Ce-Specversion":  SpecVersion,
		"Ce-Type":         e.Type,
		"Ce-Source":       e.Source,
		"X-GitLab-Domain": e.Domain,
		"X-GitLab-Verb":   e.Verb,
		"X-GitLab-Is-Bot": isBot,
	}
}

// MarshalJSONBytes encodes the CloudEvents 1.0 envelope to JSON bytes.
func (e Envelope) MarshalJSONBytes() ([]byte, error) {
	return json.Marshal(e)
}

// SanitizeToken strictly maps a single NATS subject token to [a-zA-Z0-9_-].
// Dots, spaces, slashes, wildcards, and any other bytes are replaced with '_'.
func SanitizeToken(token string) string {
	if token == "" {
		return "_"
	}
	var b strings.Builder
	b.Grow(len(token))
	for i := 0; i < len(token); i++ {
		c := token[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" {
		return "_"
	}
	return out
}

// SplitAndSanitizePath splits a GitLab slash-delimited full path (e.g. "acme/platform/api.v2")
// into sanitized NATS subject tokens.
func SplitAndSanitizePath(fullPath string) []string {
	trimmed := strings.Trim(strings.TrimSpace(fullPath), "/")
	if trimmed == "" {
		return []string{"unknown"}
	}
	parts := strings.Split(trimmed, "/")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p == "" {
			continue
		}
		out = append(out, SanitizeToken(p))
	}
	if len(out) == 0 {
		return []string{"unknown"}
	}
	return out
}

// ProjectSubject builds `<prefix>.<group...>.<project>.<domain>.<verb>`.
func ProjectSubject(prefix, projectFullPath, domain, verb string) string {
	tokens := make([]string, 0, 6)
	tokens = append(tokens, SanitizeToken(prefix))
	tokens = append(tokens, SplitAndSanitizePath(projectFullPath)...)
	tokens = append(tokens, SanitizeToken(domain), SanitizeToken(verb))
	return strings.Join(tokens, ".")
}

// GroupSubject builds `<prefix>.<group...>.group.<domain>.<verb>`.
func GroupSubject(prefix, groupFullPath, domain, verb string) string {
	tokens := make([]string, 0, 6)
	tokens = append(tokens, SanitizeToken(prefix))
	tokens = append(tokens, SplitAndSanitizePath(groupFullPath)...)
	tokens = append(tokens, "group", SanitizeToken(domain), SanitizeToken(verb))
	return strings.Join(tokens, ".")
}

// SecuritySubject builds `<prefix>.security.<entity>.<verb>`.
func SecuritySubject(prefix, entity, verb string) string {
	return strings.Join([]string{
		SanitizeToken(prefix),
		"security",
		SanitizeToken(entity),
		SanitizeToken(verb),
	}, ".")
}

// AdminSubject builds `<prefix>.admin.<entity>.<verb>`.
func AdminSubject(prefix, entity, verb string) string {
	return strings.Join([]string{
		SanitizeToken(prefix),
		"admin",
		SanitizeToken(entity),
		SanitizeToken(verb),
	}, ".")
}

// EventType builds `<prefix>.<parts...>.v1`.
func EventType(prefix string, parts ...string) string {
	tokens := make([]string, 0, len(parts)+2)
	tokens = append(tokens, SanitizeToken(prefix))
	for _, p := range parts {
		tokens = append(tokens, SanitizeToken(p))
	}
	tokens = append(tokens, "v1")
	return strings.Join(tokens, ".")
}

// GroupFromProjectPath returns the parent group path of a full project path.
func GroupFromProjectPath(projectFullPath string) string {
	trimmed := strings.Trim(projectFullPath, "/")
	idx := strings.LastIndex(trimmed, "/")
	if idx <= 0 {
		return ""
	}
	return trimmed[:idx]
}

// TruncateUTF8 truncates s so its byte length does not exceed maxBytes without splitting
// a multi-byte UTF-8 rune.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// Walk back from maxBytes until we are on a valid rune boundary.
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	if end == 0 {
		return ""
	}
	return s[:end]
}

// PGEventID formats a deterministic PostgreSQL CDC CloudEvents id (`gitlab-pg:<lsn>:<tx_seq>`).
func PGEventID(lsn string, txSeq int) string {
	return fmt.Sprintf("gitlab-pg:%s:%d", lsn, txSeq)
}

// RegistryEventID formats a deterministic Container Registry CloudEvents id (`gitlab-reg:<event_id>`).
func RegistryEventID(eventID string) string {
	return fmt.Sprintf("gitlab-reg:%s", eventID)
}
