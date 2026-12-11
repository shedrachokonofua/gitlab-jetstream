package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadYAMLAndEnvOverrides(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlBody := `
gitlab:
  external_url: "https://gitlab.example.com/"
postgres:
  dsn: "postgres://gitlab_stream:secret@127.0.0.1:5432/gitlabhq_production?sslmode=disable"
  publication: "gitlab_stream_events"
  slot_name: "gitlab_stream"
  status_interval: "5s"
nats:
  mode: "nats"
  url: "nats://127.0.0.1:4222"
  stream_name: "GITLAB"
  subject_prefix: "gitlab"
  replicas: 3
http:
  listen_addr: "127.0.0.1:9095"
  registry_bearer_token: "yaml-token"
emit:
  include_jobs: false
  max_note_body_bytes: 256
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	t.Setenv("GITLAB_STREAM_HTTP_REGISTRY_BEARER_TOKEN", "env-override-token")
	t.Setenv("GITLAB_STREAM_NATS_REPLICAS", "2")
	t.Setenv("GITLAB_STREAM_EMIT_INCLUDE_JOBS", "true")
	t.Setenv("GITLAB_STREAM_LOG_LEVEL", "debug")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}

	if cfg.GitLab.ExternalURL != "https://gitlab.example.com" {
		t.Errorf("expected trimmed external URL, got %q", cfg.GitLab.ExternalURL)
	}
	if cfg.Postgres.StatusInterval.Duration != 5*time.Second {
		t.Errorf("expected 5s status_interval, got %v", cfg.Postgres.StatusInterval.Duration)
	}
	if cfg.HTTP.RegistryBearerToken != "env-override-token" {
		t.Errorf("expected env override token, got %q", cfg.HTTP.RegistryBearerToken)
	}
	if cfg.NATS.Replicas != 2 {
		t.Errorf("expected env override replicas=2, got %d", cfg.NATS.Replicas)
	}
	if !cfg.Emit.JobsIncluded() {
		t.Errorf("expected env override include_jobs=true")
	}
	if cfg.Emit.MaxNoteBodyBytes != 256 {
		t.Errorf("expected max_note_body_bytes=256, got %d", cfg.Emit.MaxNoteBodyBytes)
	}
	if cfg.Log.Level != "debug" {
		t.Errorf("expected log.level=debug, got %q", cfg.Log.Level)
	}
}

func TestValidateRejectsInvalidConfig(t *testing.T) {
	cfg := Defaults()
	cfg.GitLab.ExternalURL = "not-a-url"
	cfg.Postgres.DSN = ""
	cfg.Postgres.Publication = "bad-name!"
	cfg.NATS.Mode = "nats"
	cfg.NATS.URL = ""
	cfg.HTTP.RegistryBearerToken = ""

	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}
	for _, want := range []string{
		"gitlab.external_url",
		"postgres.dsn",
		"postgres.publication",
		"nats.url",
		"http.registry_bearer_token",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("expected validation error to mention %q, got: %v", want, err)
		}
	}
}

func TestLoadForTailDoesNotRequirePostgresDSN(t *testing.T) {
	t.Setenv("GITLAB_STREAM_NATS_URL", "nats://127.0.0.1:4222")
	cfg, err := LoadForTail("")
	if err != nil {
		t.Fatalf("LoadForTail unexpected error: %v", err)
	}
	if cfg.NATS.URL != "nats://127.0.0.1:4222" {
		t.Errorf("unexpected NATS URL: %q", cfg.NATS.URL)
	}
}
