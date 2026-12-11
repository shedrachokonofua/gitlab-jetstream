package event

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestSanitizeAndSubjects(t *testing.T) {
	if got := SanitizeToken("api.v2* > foo/bar"); got != "api_v2____foo_bar" {
		t.Errorf("SanitizeToken mismatch: got %q", got)
	}
	if got := ProjectSubject("gitlab", "acme/platform/api.v2", "mr", "merged"); got != "gitlab.acme.platform.api_v2.mr.merged" {
		t.Errorf("ProjectSubject mismatch: got %q", got)
	}
	if got := GroupSubject("gitlab", "acme/platform", "member", "added"); got != "gitlab.acme.platform.group.member.added" {
		t.Errorf("GroupSubject mismatch: got %q", got)
	}
	if got := SecuritySubject("gitlab", "pat", "new_ip"); got != "gitlab.security.pat.new_ip" {
		t.Errorf("SecuritySubject mismatch: got %q", got)
	}
	if got := AdminSubject("gitlab", "stream", "slot_reset"); got != "gitlab.admin.stream.slot_reset" {
		t.Errorf("AdminSubject mismatch: got %q", got)
	}
}

func TestCloudEventsEnvelopeAndHeaders(t *testing.T) {
	ts := time.Date(2026, 12, 11, 13, 5, 12, 418291000, time.UTC)
	botActor := NewActor(42, "ci-bot", "CI Bot", 6)
	if !botActor.IsBot {
		t.Fatal("expected user_type=6 to set is_bot=true")
	}
	humanActor := NewActor(2, "alice", "Alice", 0)
	if humanActor.IsBot {
		t.Fatal("expected user_type=0 to set is_bot=false")
	}

	ev := New(BuildParams{
		ID:          PGEventID("0/4A2B1C80", 3),
		SourceURL:   "https://gitlab.example.com/",
		SourceKind:  "pg",
		NATSSubject: ProjectSubject("gitlab", "acme/platform/api", "mr", "merged"),
		Type:        EventType("gitlab", "mr", "merged"),
		CESubject:   "acme/platform/api/merge_requests/21",
		Time:        ts,
		Sequence:    1244339328,
		Domain:      "mr",
		Verb:        "merged",
		Actor:       botActor,
		Entity: &Entity{
			Kind:      "merge_request",
			ID:        1419,
			IID:       21,
			ProjectID: 14,
			Project:   "acme/platform/api",
			Group:     "acme/platform",
			URL:       "https://gitlab.example.com/acme/platform/api/-/merge_requests/21",
		},
		Transition: &Transition{From: "opened", To: "merged"},
		Fields: map[string]any{
			"title": "fix: widen stale scan window",
		},
	})

	raw, err := ev.MarshalJSONBytes()
	if err != nil {
		t.Fatalf("MarshalJSONBytes failed: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal CloudEvent JSON: %v", err)
	}

	if decoded["specversion"] != "1.0" {
		t.Errorf("specversion = %v, want 1.0", decoded["specversion"])
	}
	if decoded["id"] != "gitlab-pg:0/4A2B1C80:3" {
		t.Errorf("id = %v", decoded["id"])
	}
	if decoded["source"] != "https://gitlab.example.com" {
		t.Errorf("source = %v", decoded["source"])
	}
	if decoded["type"] != "gitlab.mr.merged.v1" {
		t.Errorf("type = %v", decoded["type"])
	}
	if decoded["datacontenttype"] != "application/json" {
		t.Errorf("datacontenttype = %v", decoded["datacontenttype"])
	}

	hdrs := ev.Headers()
	wantHdrs := map[string]string{
		"Nats-Msg-Id":     "gitlab-pg:0/4A2B1C80:3",
		"Ce-Specversion":  "1.0",
		"Ce-Type":         "gitlab.mr.merged.v1",
		"Ce-Source":       "https://gitlab.example.com",
		"X-GitLab-Domain": "mr",
		"X-GitLab-Verb":   "merged",
		"X-GitLab-Is-Bot": "true",
	}
	for k, want := range wantHdrs {
		if hdrs[k] != want {
			t.Errorf("header %s = %q, want %q", k, hdrs[k], want)
		}
	}
}

func TestTruncateUTF8PreservesValidRunes(t *testing.T) {
	// "🚀" is 4 bytes in UTF-8.
	input := strings.Repeat("🚀", 10)
	got := TruncateUTF8(input, 10) // 10 bytes fits 2 runes (8 bytes), not 2.5
	if len(got) > 10 {
		t.Fatalf("len(%q) = %d > 10", got, len(got))
	}
	if !utf8.ValidString(got) {
		t.Fatalf("truncated string is not valid UTF-8: %q", got)
	}
	if got != "🚀🚀" {
		t.Errorf("got %q, want 🚀🚀", got)
	}
}
