package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration wraps time.Duration for clean YAML string unmarshaling (e.g. "10s", "720h").
type Duration struct {
	time.Duration
}

// UnmarshalYAML parses a YAML duration string or integer nanoseconds.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var raw string
	if err := value.Decode(&raw); err == nil {
		parsed, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", raw, err)
		}
		d.Duration = parsed
		return nil
	}
	var ns int64
	if err := value.Decode(&ns); err != nil {
		return fmt.Errorf("invalid duration node %q: %w", value.Value, err)
	}
	d.Duration = time.Duration(ns)
	return nil
}

// MarshalYAML emits the duration as a human-readable string.
func (d Duration) MarshalYAML() (any, error) {
	return d.String(), nil
}

// Config is the complete runtime configuration for gitlab-stream.
type Config struct {
	GitLab   GitLabConfig   `yaml:"gitlab"`
	Postgres PostgresConfig `yaml:"postgres"`
	NATS     NATSConfig     `yaml:"nats"`
	HTTP     HTTPConfig     `yaml:"http"`
	Emit     EmitConfig     `yaml:"emit"`
	Cache    CacheConfig    `yaml:"cache"`
	Log      LogConfig      `yaml:"log"`
}

// GitLabConfig identifies the source GitLab instance.
type GitLabConfig struct {
	ExternalURL string `yaml:"external_url"`
}

// PostgresConfig configures the PostgreSQL logical replication and metadata connection.
type PostgresConfig struct {
	DSN                 string   `yaml:"dsn"`
	Publication         string   `yaml:"publication"`
	SlotName            string   `yaml:"slot_name"`
	StatusInterval      Duration `yaml:"status_interval"`
	ReconnectMinBackoff Duration `yaml:"reconnect_min_backoff"`
	ReconnectMaxBackoff Duration `yaml:"reconnect_max_backoff"`
	MaxTxEvents         int      `yaml:"max_tx_events"`
}

// NATSConfig configures the output sink (NATS JetStream or stdout JSONL).
type NATSConfig struct {
	Mode            string        `yaml:"mode"`
	URL             string        `yaml:"url"`
	StreamName      string        `yaml:"stream_name"`
	SubjectPrefix   string        `yaml:"subject_prefix"`
	ManageStream    *bool         `yaml:"manage_stream"`
	Replicas        int           `yaml:"replicas"`
	MaxAge          Duration      `yaml:"max_age"`
	MaxBytes        int64         `yaml:"max_bytes"`
	DuplicateWindow Duration      `yaml:"duplicate_window"`
	PublishTimeout  Duration      `yaml:"publish_timeout"`
	CredsFile       string        `yaml:"creds_file"`
	Token           string        `yaml:"token"`
	Username        string        `yaml:"username"`
	Password        string        `yaml:"password"`
	TLS             NATSTLSConfig `yaml:"tls"`
}

// ManageStreamEnabled returns whether the NATS sink should create/verify the stream on startup.
func (c NATSConfig) ManageStreamEnabled() bool {
	if c.ManageStream == nil {
		return true
	}
	return *c.ManageStream
}

// NATSTLSConfig configures TLS for NATS connections.
type NATSTLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	CAFile             string `yaml:"ca_file"`
	CertFile           string `yaml:"cert_file"`
	KeyFile            string `yaml:"key_file"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

// HTTPConfig configures the /registry, /healthz, /readyz, and /metrics HTTP server.
type HTTPConfig struct {
	ListenAddr          string   `yaml:"listen_addr"`
	RegistryBearerToken string   `yaml:"registry_bearer_token"`
	RegistryEnabled     *bool    `yaml:"registry_enabled"`
	ReadTimeout         Duration `yaml:"read_timeout"`
	WriteTimeout        Duration `yaml:"write_timeout"`
}

// IsRegistryEnabled returns whether POST /registry is active.
func (c HTTPConfig) IsRegistryEnabled() bool {
	if c.RegistryEnabled == nil {
		return true
	}
	return *c.RegistryEnabled
}

// EmitConfig controls domain event filtering and payload truncation limits.
type EmitConfig struct {
	IncludeJobs                 *bool `yaml:"include_jobs"`
	IncludeNonTerminalPipelines bool  `yaml:"include_non_terminal_pipelines"`
	MaxNoteBodyBytes            int   `yaml:"max_note_body_bytes"`
	MaxYAMLErrorsBytes          int   `yaml:"max_yaml_errors_bytes"`
	MaxChangedPaths             int   `yaml:"max_changed_paths"`
}

// JobsIncluded returns whether terminal CI job events from p_ci_builds are emitted.
func (c EmitConfig) JobsIncluded() bool {
	if c.IncludeJobs == nil {
		return true
	}
	return *c.IncludeJobs
}

// CacheConfig configures the bounded metadata & state-transition cache.
type CacheConfig struct {
	MaxEntriesPerKind int `yaml:"max_entries_per_kind"`
}

// LogConfig controls structured logging via log/slog.
type LogConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

func boolPtr(v bool) *bool { return &v }

// Defaults returns a Config populated with documented defaults.
func Defaults() Config {
	return Config{
		Postgres: PostgresConfig{
			Publication:         "gitlab_stream_events",
			SlotName:            "gitlab_stream",
			StatusInterval:      Duration{10 * time.Second},
			ReconnectMinBackoff: Duration{1 * time.Second},
			ReconnectMaxBackoff: Duration{30 * time.Second},
			MaxTxEvents:         50000,
		},
		NATS: NATSConfig{
			Mode:            "nats",
			StreamName:      "GITLAB",
			SubjectPrefix:   "gitlab",
			ManageStream:    boolPtr(true),
			Replicas:        1,
			MaxAge:          Duration{30 * 24 * time.Hour},
			MaxBytes:        4 * 1024 * 1024 * 1024, // 4 GiB
			DuplicateWindow: Duration{5 * time.Minute},
			PublishTimeout:  Duration{10 * time.Second},
		},
		HTTP: HTTPConfig{
			ListenAddr:      "127.0.0.1:9095",
			RegistryEnabled: boolPtr(true),
			ReadTimeout:     Duration{10 * time.Second},
			WriteTimeout:    Duration{15 * time.Second},
		},
		Emit: EmitConfig{
			IncludeJobs:                 boolPtr(true),
			IncludeNonTerminalPipelines: false,
			MaxNoteBodyBytes:            512,
			MaxYAMLErrorsBytes:          512,
			MaxChangedPaths:             200,
		},
		Cache: CacheConfig{
			MaxEntriesPerKind: 100000,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// Load reads YAML from path (if non-empty), applies defaults and GITLAB_STREAM_* environment
// variable overrides, and validates the resulting configuration.
func Load(path string) (Config, error) {
	cfg := Defaults()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config %q: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("parse config %q: %w", path, err)
		}
	}
	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	normalize(&cfg)
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// LoadForTail loads config for the `tail` subcommand where PostgreSQL DSN is not required.
func LoadForTail(path string) (Config, error) {
	cfg := Defaults()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("read config %q: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("parse config %q: %w", path, err)
		}
	}
	if err := applyEnvOverrides(&cfg); err != nil {
		return Config{}, err
	}
	normalize(&cfg)
	if err := cfg.ValidateNATS(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func normalize(cfg *Config) {
	cfg.GitLab.ExternalURL = strings.TrimRight(strings.TrimSpace(cfg.GitLab.ExternalURL), "/")
	cfg.NATS.Mode = strings.ToLower(strings.TrimSpace(cfg.NATS.Mode))
	if cfg.NATS.Mode == "" {
		cfg.NATS.Mode = "nats"
	}
	cfg.NATS.SubjectPrefix = strings.Trim(strings.TrimSpace(cfg.NATS.SubjectPrefix), ".")
	if cfg.NATS.SubjectPrefix == "" {
		cfg.NATS.SubjectPrefix = "gitlab"
	}
	cfg.Log.Level = strings.ToLower(strings.TrimSpace(cfg.Log.Level))
	cfg.Log.Format = strings.ToLower(strings.TrimSpace(cfg.Log.Format))
}

func applyEnvOverrides(cfg *Config) error {
	setStr := func(key string, dst *string) {
		if v, ok := os.LookupEnv(key); ok {
			*dst = v
		}
	}
	setBool := func(key string, dst *bool) error {
		v, ok := os.LookupEnv(key)
		if !ok {
			return nil
		}
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("invalid boolean env %s=%q: %w", key, v, err)
		}
		*dst = parsed
		return nil
	}
	setBoolPtr := func(key string, dst **bool) error {
		v, ok := os.LookupEnv(key)
		if !ok {
			return nil
		}
		parsed, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("invalid boolean env %s=%q: %w", key, v, err)
		}
		*dst = &parsed
		return nil
	}
	setInt := func(key string, dst *int) error {
		v, ok := os.LookupEnv(key)
		if !ok {
			return nil
		}
		parsed, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("invalid integer env %s=%q: %w", key, v, err)
		}
		*dst = parsed
		return nil
	}
	setInt64 := func(key string, dst *int64) error {
		v, ok := os.LookupEnv(key)
		if !ok {
			return nil
		}
		parsed, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return fmt.Errorf("invalid int64 env %s=%q: %w", key, v, err)
		}
		*dst = parsed
		return nil
	}
	setDur := func(key string, dst *Duration) error {
		v, ok := os.LookupEnv(key)
		if !ok {
			return nil
		}
		parsed, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil {
			return fmt.Errorf("invalid duration env %s=%q: %w", key, v, err)
		}
		dst.Duration = parsed
		return nil
	}

	setStr("GITLAB_STREAM_GITLAB_EXTERNAL_URL", &cfg.GitLab.ExternalURL)

	setStr("GITLAB_STREAM_POSTGRES_DSN", &cfg.Postgres.DSN)
	setStr("GITLAB_STREAM_POSTGRES_PUBLICATION", &cfg.Postgres.Publication)
	setStr("GITLAB_STREAM_POSTGRES_SLOT_NAME", &cfg.Postgres.SlotName)
	if err := setDur("GITLAB_STREAM_POSTGRES_STATUS_INTERVAL", &cfg.Postgres.StatusInterval); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_POSTGRES_RECONNECT_MIN_BACKOFF", &cfg.Postgres.ReconnectMinBackoff); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_POSTGRES_RECONNECT_MAX_BACKOFF", &cfg.Postgres.ReconnectMaxBackoff); err != nil {
		return err
	}
	if err := setInt("GITLAB_STREAM_POSTGRES_MAX_TX_EVENTS", &cfg.Postgres.MaxTxEvents); err != nil {
		return err
	}

	setStr("GITLAB_STREAM_NATS_MODE", &cfg.NATS.Mode)
	setStr("GITLAB_STREAM_NATS_URL", &cfg.NATS.URL)
	setStr("GITLAB_STREAM_NATS_STREAM_NAME", &cfg.NATS.StreamName)
	setStr("GITLAB_STREAM_NATS_SUBJECT_PREFIX", &cfg.NATS.SubjectPrefix)
	if err := setBoolPtr("GITLAB_STREAM_NATS_MANAGE_STREAM", &cfg.NATS.ManageStream); err != nil {
		return err
	}
	if err := setInt("GITLAB_STREAM_NATS_REPLICAS", &cfg.NATS.Replicas); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_NATS_MAX_AGE", &cfg.NATS.MaxAge); err != nil {
		return err
	}
	if err := setInt64("GITLAB_STREAM_NATS_MAX_BYTES", &cfg.NATS.MaxBytes); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_NATS_DUPLICATE_WINDOW", &cfg.NATS.DuplicateWindow); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_NATS_PUBLISH_TIMEOUT", &cfg.NATS.PublishTimeout); err != nil {
		return err
	}
	setStr("GITLAB_STREAM_NATS_CREDS_FILE", &cfg.NATS.CredsFile)
	setStr("GITLAB_STREAM_NATS_TOKEN", &cfg.NATS.Token)
	setStr("GITLAB_STREAM_NATS_USERNAME", &cfg.NATS.Username)
	setStr("GITLAB_STREAM_NATS_PASSWORD", &cfg.NATS.Password)
	if err := setBool("GITLAB_STREAM_NATS_TLS_ENABLED", &cfg.NATS.TLS.Enabled); err != nil {
		return err
	}
	setStr("GITLAB_STREAM_NATS_TLS_CA_FILE", &cfg.NATS.TLS.CAFile)
	setStr("GITLAB_STREAM_NATS_TLS_CERT_FILE", &cfg.NATS.TLS.CertFile)
	setStr("GITLAB_STREAM_NATS_TLS_KEY_FILE", &cfg.NATS.TLS.KeyFile)
	if err := setBool("GITLAB_STREAM_NATS_TLS_INSECURE_SKIP_VERIFY", &cfg.NATS.TLS.InsecureSkipVerify); err != nil {
		return err
	}

	setStr("GITLAB_STREAM_HTTP_LISTEN_ADDR", &cfg.HTTP.ListenAddr)
	setStr("GITLAB_STREAM_HTTP_REGISTRY_BEARER_TOKEN", &cfg.HTTP.RegistryBearerToken)
	if err := setBoolPtr("GITLAB_STREAM_HTTP_REGISTRY_ENABLED", &cfg.HTTP.RegistryEnabled); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_HTTP_READ_TIMEOUT", &cfg.HTTP.ReadTimeout); err != nil {
		return err
	}
	if err := setDur("GITLAB_STREAM_HTTP_WRITE_TIMEOUT", &cfg.HTTP.WriteTimeout); err != nil {
		return err
	}

	if err := setBoolPtr("GITLAB_STREAM_EMIT_INCLUDE_JOBS", &cfg.Emit.IncludeJobs); err != nil {
		return err
	}
	if err := setBool("GITLAB_STREAM_EMIT_INCLUDE_NON_TERMINAL_PIPELINES", &cfg.Emit.IncludeNonTerminalPipelines); err != nil {
		return err
	}
	if err := setInt("GITLAB_STREAM_EMIT_MAX_NOTE_BODY_BYTES", &cfg.Emit.MaxNoteBodyBytes); err != nil {
		return err
	}
	if err := setInt("GITLAB_STREAM_EMIT_MAX_YAML_ERRORS_BYTES", &cfg.Emit.MaxYAMLErrorsBytes); err != nil {
		return err
	}
	if err := setInt("GITLAB_STREAM_EMIT_MAX_CHANGED_PATHS", &cfg.Emit.MaxChangedPaths); err != nil {
		return err
	}

	if err := setInt("GITLAB_STREAM_CACHE_MAX_ENTRIES_PER_KIND", &cfg.Cache.MaxEntriesPerKind); err != nil {
		return err
	}

	setStr("GITLAB_STREAM_LOG_LEVEL", &cfg.Log.Level)
	setStr("GITLAB_STREAM_LOG_FORMAT", &cfg.Log.Format)

	return nil
}

// Validate checks all configuration fields required for `serve` and `verify`.
func (c Config) Validate() error {
	var errs []error

	if c.GitLab.ExternalURL == "" {
		errs = append(errs, errors.New("gitlab.external_url is required"))
	} else if u, err := url.Parse(c.GitLab.ExternalURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		errs = append(errs, fmt.Errorf("gitlab.external_url must be a valid http(s) URL, got %q", c.GitLab.ExternalURL))
	}

	if strings.TrimSpace(c.Postgres.DSN) == "" {
		errs = append(errs, errors.New("postgres.dsn is required"))
	}
	if !isValidPGIdent(c.Postgres.Publication) {
		errs = append(errs, fmt.Errorf("postgres.publication %q must match [a-zA-Z_][a-zA-Z0-9_]*", c.Postgres.Publication))
	}
	if !isValidPGIdent(c.Postgres.SlotName) {
		errs = append(errs, fmt.Errorf("postgres.slot_name %q must match [a-zA-Z_][a-zA-Z0-9_]*", c.Postgres.SlotName))
	}
	if c.Postgres.StatusInterval.Duration <= 0 {
		errs = append(errs, errors.New("postgres.status_interval must be positive"))
	}
	if c.Postgres.ReconnectMinBackoff.Duration <= 0 || c.Postgres.ReconnectMaxBackoff.Duration < c.Postgres.ReconnectMinBackoff.Duration {
		errs = append(errs, errors.New("postgres reconnect backoff bounds are invalid"))
	}
	if c.Postgres.MaxTxEvents <= 0 {
		errs = append(errs, errors.New("postgres.max_tx_events must be positive"))
	}

	if err := c.ValidateNATS(); err != nil {
		errs = append(errs, err)
	}

	if c.HTTP.IsRegistryEnabled() && strings.TrimSpace(c.HTTP.RegistryBearerToken) == "" {
		errs = append(errs, errors.New("http.registry_bearer_token is required when http.registry_enabled is true"))
	}
	if c.Emit.MaxNoteBodyBytes <= 0 {
		errs = append(errs, errors.New("emit.max_note_body_bytes must be positive"))
	}
	if c.Emit.MaxYAMLErrorsBytes <= 0 {
		errs = append(errs, errors.New("emit.max_yaml_errors_bytes must be positive"))
	}
	if c.Emit.MaxChangedPaths <= 0 {
		errs = append(errs, errors.New("emit.max_changed_paths must be positive"))
	}
	if c.Cache.MaxEntriesPerKind <= 0 {
		errs = append(errs, errors.New("cache.max_entries_per_kind must be positive"))
	}

	switch c.Log.Level {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("log.level %q must be one of debug, info, warn, error", c.Log.Level))
	}
	switch c.Log.Format {
	case "json", "text":
	default:
		errs = append(errs, fmt.Errorf("log.format %q must be json or text", c.Log.Format))
	}

	return errors.Join(errs...)
}

// ValidateNATS validates NATS/sink settings.
func (c Config) ValidateNATS() error {
	var errs []error
	switch c.NATS.Mode {
	case "nats":
		if strings.TrimSpace(c.NATS.URL) == "" {
			errs = append(errs, errors.New("nats.url is required when nats.mode is nats"))
		}
		if strings.TrimSpace(c.NATS.StreamName) == "" {
			errs = append(errs, errors.New("nats.stream_name is required when nats.mode is nats"))
		}
		if c.NATS.Replicas < 1 || c.NATS.Replicas > 5 {
			errs = append(errs, fmt.Errorf("nats.replicas must be between 1 and 5, got %d", c.NATS.Replicas))
		}
		if c.NATS.PublishTimeout.Duration <= 0 {
			errs = append(errs, errors.New("nats.publish_timeout must be positive"))
		}
		if (c.NATS.TLS.CertFile != "") != (c.NATS.TLS.KeyFile != "") {
			errs = append(errs, errors.New("nats.tls.cert_file and nats.tls.key_file must both be set"))
		}
	case "stdout":
	default:
		errs = append(errs, fmt.Errorf("nats.mode %q must be nats or stdout", c.NATS.Mode))
	}
	if !isValidSubjectToken(c.NATS.SubjectPrefix) {
		errs = append(errs, fmt.Errorf("nats.subject_prefix %q must match [a-zA-Z0-9_-]+", c.NATS.SubjectPrefix))
	}
	return errors.Join(errs...)
}

func isValidPGIdent(s string) bool {
	if s == "" || len(s) > 63 {
		return false
	}
	for i, r := range s {
		isLetter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
		isDigit := r >= '0' && r <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func isValidSubjectToken(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
		if !ok {
			return false
		}
	}
	return true
}
