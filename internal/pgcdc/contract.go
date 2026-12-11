package pgcdc

import (
	"fmt"
	"strings"
)

// TableSpec defines a single GitLab table included in the PG 15+ publication contract.
// Every table MUST declare an explicit column allowlist so sensitive and large columns
// never leave PostgreSQL.
type TableSpec struct {
	Name      string
	Columns   []string
	RowFilter string // Optional PG 15+ WHERE (...) predicate for publication row filtering.
	// Optional marks tables that may be absent on older GitLab versions without aborting bootstrap.
	Optional bool
}

// BootstrapOptions configures idempotent SQL generation for `gitlab-stream bootstrap-sql`.
type BootstrapOptions struct {
	Role        string
	Publication string
	IncludeJobs bool
}

// TableSpecs returns the authoritative ordered list of published GitLab tables and their
// strict PG 15+ column allowlists (verified against GitLab 19.6.2 / PostgreSQL 17.12).
func TableSpecs() []TableSpec {
	return []TableSpec{
		// Metadata & identity caches
		{
			Name:    "users",
			Columns: []string{"id", "username", "name", "user_type", "state", "admin", "external", "updated_at"},
		},
		{
			Name:    "namespaces",
			Columns: []string{"id", "name", "path", "type", "parent_id", "visibility_level", "owner_id", "created_at", "updated_at"},
		},
		{
			Name:    "projects",
			Columns: []string{"id", "name", "path", "namespace_id", "creator_id", "visibility_level", "archived", "pending_delete", "created_at", "updated_at"},
		},
		{
			Name:    "routes",
			Columns: []string{"id", "source_id", "source_type", "path", "name"},
		},
		{
			Name:    "labels",
			Columns: []string{"id", "title", "color", "project_id", "group_id", "type"},
		},
		{
			Name:    "environments",
			Columns: []string{"id", "project_id", "name", "external_url", "tier", "state", "slug"},
		},

		// Domain 1: Code & Git
		{
			Name:    "events",
			Columns: []string{"id", "project_id", "author_id", "action", "target_type", "target_id", "group_id", "created_at"},
		},
		{
			Name:    "push_event_payloads",
			Columns: []string{"event_id", "commit_count", "action", "ref_type", "commit_from", "commit_to", "ref", "commit_title"},
		},

		// Domain 2: Merge Requests, Diffs & Reviews
		{
			Name:    "merge_requests",
			Columns: []string{"id", "iid", "target_project_id", "source_project_id", "author_id", "updated_by_id", "title", "source_branch", "target_branch", "draft", "squash", "state_id", "merge_commit_sha", "created_at", "updated_at"},
		},
		{
			Name:    "merge_request_diffs",
			Columns: []string{"id", "merge_request_id", "state", "diff_type", "base_commit_sha", "head_commit_sha", "start_commit_sha", "commits_count", "files_count", "created_at"},
		},
		{
			Name:    "merge_request_diff_files",
			Columns: []string{"merge_request_diff_id", "relative_order", "project_id", "new_path", "old_path", "new_file", "deleted_file", "renamed_file", "binary", "generated"},
		},
		{
			Name:    "merge_request_metrics",
			Columns: []string{"id", "merge_request_id", "target_project_id", "merged_by_id", "merged_at", "added_lines", "removed_lines", "commits_count"},
		},
		{
			Name:    "merge_requests_closing_issues",
			Columns: []string{"id", "merge_request_id", "issue_id", "created_at"},
		},
		{
			Name:    "approvals",
			Columns: []string{"id", "merge_request_id", "user_id", "project_id", "patch_id_sha", "created_at"},
		},
		{
			Name:    "merge_request_reviewers",
			Columns: []string{"id", "merge_request_id", "user_id", "state", "created_at"},
		},

		// Domain 3: Issues, Discussions & Mentions
		{
			Name:    "issues",
			Columns: []string{"id", "iid", "project_id", "namespace_id", "author_id", "updated_by_id", "title", "state_id", "confidential", "work_item_type_id", "created_at", "updated_at"},
		},
		{
			Name:    "resource_state_events",
			Columns: []string{"id", "user_id", "issue_id", "merge_request_id", "state", "source_commit", "source_merge_request_id", "namespace_id", "created_at"},
		},
		{
			Name:    "resource_label_events",
			Columns: []string{"id", "action", "issue_id", "merge_request_id", "label_id", "user_id", "namespace_id", "created_at"},
		},
		{
			Name:    "notes",
			Columns: []string{"id", "project_id", "author_id", "noteable_type", "noteable_id", "discussion_id", "system", "confidential", "internal", "note", "resolved_at", "resolved_by_id", "created_at", "updated_at"},
		},
		{
			Name:    "system_note_metadata",
			Columns: []string{"id", "note_id", "action", "commit_count", "created_at"},
		},
		{
			Name:    "merge_request_user_mentions",
			Columns: []string{"id", "merge_request_id", "note_id", "mentioned_users_ids", "mentioned_groups_ids"},
		},
		{
			Name:    "issue_user_mentions",
			Columns: []string{"id", "issue_id", "note_id", "mentioned_users_ids", "mentioned_groups_ids"},
		},
		{
			Name:    "commit_user_mentions",
			Columns: []string{"id", "commit_id", "note_id", "mentioned_users_ids", "mentioned_groups_ids"},
		},

		// Domain 4: CI/CD Pipelines, Ref Health, Jobs & Test Failures
		{
			Name:    "p_ci_pipelines",
			Columns: []string{"id", "partition_id", "project_id", "user_id", "ref", "sha", "before_sha", "tag", "status", "source", "duration", "protected", "failure_reason", "merge_request_id", "yaml_errors", "created_at", "updated_at", "finished_at"},
		},
		{
			Name:    "ci_refs",
			Columns: []string{"id", "project_id", "status", "ref_path"},
		},
		{
			Name: "p_ci_builds",
			// Note: PG 15+/17 publication WHERE row filters reject non-replica-identity columns
			// on UPDATE/DELETE publications under REPLICA IDENTITY DEFAULT. To keep zero schema
			// modifications on GitLab tables, p_ci_builds strips token_encrypted at the publication
			// column list and filters terminal statuses ('failed','success','canceled') in Go.
			Columns: []string{"id", "partition_id", "project_id", "user_id", "commit_id", "runner_id", "name", "stage_idx", "ref", "status", "exit_code", "failure_reason", "allow_failure", "retried", "protected", "queued_at", "started_at", "finished_at", "created_at", "updated_at"},
		},
		{
			Name:    "ci_unit_tests",
			Columns: []string{"id", "project_id", "suite_name", "name", "key_hash"},
		},
		{
			Name:    "ci_unit_test_failures",
			Columns: []string{"id", "project_id", "unit_test_id", "build_id", "partition_id", "failed_at"},
		},
		{
			Name:    "deployments",
			Columns: []string{"id", "iid", "project_id", "environment_id", "user_id", "ref", "sha", "tag", "status", "finished_at", "created_at", "updated_at"},
		},

		// Domain 5: Terraform State, Packages, Releases, Mirrors & KAS
		{
			Name:    "terraform_states",
			Columns: []string{"id", "project_id", "name", "lock_xid", "locked_at", "locked_by_user_id", "updated_at"},
		},
		{
			Name:    "terraform_state_versions",
			Columns: []string{"id", "terraform_state_id", "project_id", "created_by_user_id", "version", "ci_build_id", "verification_state", "is_encrypted", "created_at"},
		},
		{
			Name:    "packages_packages",
			Columns: []string{"id", "project_id", "creator_id", "name", "version", "package_type", "status", "created_at", "updated_at"},
		},
		{
			Name:    "packages_package_files",
			Columns: []string{"id", "package_id", "file_name", "size", "file_sha256", "created_at"},
		},
		{
			Name:     "packages_helm_file_metadata",
			Columns:  []string{"package_file_id", "channel", "metadata", "created_at"},
			Optional: true,
		},
		{
			Name:    "releases",
			Columns: []string{"id", "project_id", "author_id", "tag", "name", "sha", "released_at", "created_at"},
		},
		{
			Name:    "remote_mirrors",
			Columns: []string{"id", "project_id", "remote_name", "enabled", "update_status", "last_error", "only_protected_branches", "updated_at"},
		},
		{
			Name:     "agent_activity_events",
			Columns:  []string{"id", "agent_id", "user_id", "project_id", "merge_request_id", "kind", "level", "detail", "recorded_at"},
			Optional: true,
		},

		// Domain 6: Security & Admin Audit Stream
		{
			Name:    "personal_access_tokens",
			Columns: []string{"id", "user_id", "name", "revoked", "expires_at", "scopes", "impersonation", "created_at", "updated_at"},
		},
		{
			Name:     "personal_access_token_last_used_ips",
			Columns:  []string{"id", "personal_access_token_id", "ip_address", "created_at"},
			Optional: true,
		},
		{
			Name:    "oauth_access_tokens",
			Columns: []string{"id", "resource_owner_id", "application_id", "scopes", "revoked_at", "created_at"},
		},
		{
			Name:     "authentication_events",
			Columns:  []string{"id", "user_id", "user_name", "provider", "ip_address", "result", "created_at"},
			Optional: true,
		},
		{
			Name:     "ci_job_token_authorizations",
			Columns:  []string{"id", "origin_project_id", "accessed_project_id", "last_authorized_at", "job_token_policies"},
			Optional: true,
		},
		{
			Name:     "gpg_signatures",
			Columns:  []string{"id", "project_id", "commit_sha", "verification_status", "committer_email", "gpg_key_primary_keyid", "created_at", "updated_at"},
			Optional: true,
		},
		{
			Name:    "keys",
			Columns: []string{"id", "user_id", "title", "type", "usage_type", "fingerprint_sha256", "expires_at", "created_at"},
		},
		{
			Name:     "cluster_agent_tokens",
			Columns:  []string{"id", "agent_id", "project_id", "created_by_user_id", "name", "status", "created_at", "updated_at"},
			Optional: true,
		},
		{
			Name:    "members",
			Columns: []string{"id", "source_type", "source_id", "user_id", "created_by_id", "access_level", "expires_at", "created_at", "updated_at"},
		},
		{
			Name:    "protected_branches",
			Columns: []string{"id", "project_id", "name", "allow_force_push", "code_owner_approval_required", "created_at", "updated_at"},
		},
		{
			Name:    "protected_branch_push_access_levels",
			Columns: []string{"id", "protected_branch_id", "access_level", "user_id", "group_id", "deploy_key_id"},
		},
		{
			Name:    "protected_branch_merge_access_levels",
			Columns: []string{"id", "protected_branch_id", "access_level", "user_id", "group_id"},
		},
		{
			Name:    "ci_variables",
			Columns: []string{"id", "project_id", "key", "environment_scope", "protected", "masked", "hidden", "variable_type"},
		},
		{
			Name:    "ci_group_variables",
			Columns: []string{"id", "group_id", "key", "environment_scope", "protected", "masked", "hidden", "variable_type", "created_at", "updated_at"},
		},
		{
			Name:    "web_hooks",
			Columns: []string{"id", "project_id", "group_id", "type", "name", "push_events", "issues_events", "merge_requests_events", "tag_push_events", "note_events", "pipeline_events", "job_events", "deployment_events", "releases_events", "member_events", "project_events", "created_at", "updated_at"},
		},
		{
			Name:    "project_settings",
			Columns: []string{"project_id", "allow_merge_without_pipeline", "runner_registration_enabled", "updated_at"},
		},
		{
			Name:    "project_ci_cd_settings",
			Columns: []string{"id", "project_id", "job_token_scope_enabled", "inbound_job_token_scope_enabled", "merge_trains_enabled", "merge_pipelines_enabled", "allow_fork_pipelines_to_run_in_parent_project"},
		},
		{
			Name:     "instance_type_ci_runners",
			Columns:  []string{"id", "creator_id", "name", "active", "locked", "runner_type", "created_at", "updated_at"},
			Optional: true,
		},
		{
			Name:     "instance_type_ci_runner_machines",
			Columns:  []string{"id", "runner_type", "runner_id", "version", "platform", "architecture", "executor_type", "created_at", "updated_at"},
			Optional: true,
		},
		{
			Name:    "audit_events",
			Columns: []string{"id", "author_id", "entity_id", "entity_type", "details", "created_at"},
		},
	}
}

// ForbiddenColumns enumerates every sensitive or oversized column from DESIGN.md Section 5.2
// that MUST NEVER appear in any publication column list, SELECT grant, or emitted CloudEvent.
func ForbiddenColumns() map[string][]string {
	return map[string][]string{
		"users": {
			"encrypted_password", "email", "reset_password_token", "confirmation_token",
			"unlock_token", "feed_token", "incoming_email_token", "otp_secret",
			"encrypted_otp_secret", "encrypted_otp_secret_iv", "encrypted_otp_secret_salt",
			"otp_backup_codes", "static_object_token_encrypted",
			"current_sign_in_ip", "last_sign_in_ip",
		},
		"personal_access_tokens": {
			"token_digest",
		},
		"oauth_access_tokens": {
			"token", "refresh_token",
		},
		"ci_variables": {
			"encrypted_value", "encrypted_value_salt", "encrypted_value_iv",
		},
		"ci_group_variables": {
			"encrypted_value", "encrypted_value_salt", "encrypted_value_iv",
		},
		"web_hooks": {
			"encrypted_token", "encrypted_token_iv", "encrypted_url", "encrypted_url_iv",
			"encrypted_url_variables", "encrypted_url_variables_iv",
			"encrypted_custom_headers", "encrypted_custom_headers_iv", "signing_token",
		},
		"remote_mirrors": {
			"encrypted_credentials", "encrypted_credentials_iv", "encrypted_credentials_salt", "url",
		},
		"p_ci_builds": {
			"token_encrypted",
		},
		"cluster_agent_tokens": {
			"token_encrypted",
		},
		"instance_type_ci_runners": {
			"token_encrypted",
		},
		"projects": {
			"runners_token", "runners_token_encrypted", "external_webhook_token", "import_url",
		},
		"namespaces": {
			"runners_token", "runners_token_encrypted", "saml_discovery_token",
		},
		"project_settings": {
			"encrypted_cube_api_key", "encrypted_cube_api_key_iv",
			"encrypted_product_analytics_configurator_connection_string",
			"product_analytics_instrumentation_key",
		},
		"keys": {
			"key",
		},
		"merge_request_diff_files": {
			"diff",
		},
		"notes": {
			"note_html",
		},
		"issues": {
			"title_html", "description_html",
		},
		"merge_requests": {
			"title_html", "description_html",
		},
		"releases": {
			"description_html",
		},
	}
}

// BootstrapSQL renders idempotent PostgreSQL 15+ SQL that creates the least-privilege role,
// grants explicit column-level SELECT permissions (never SELECT *), and creates or updates
// the column/row-filtered logical replication publication with publish_via_partition_root = true.
func BootstrapSQL(opts BootstrapOptions) (string, error) {
	role := opts.Role
	if role == "" {
		role = "gitlab_stream"
	}
	pub := opts.Publication
	if pub == "" {
		pub = "gitlab_stream_events"
	}
	if !isSafeIdent(role) {
		return "", fmt.Errorf("invalid PostgreSQL role identifier %q", role)
	}
	if !isSafeIdent(pub) {
		return "", fmt.Errorf("invalid PostgreSQL publication identifier %q", pub)
	}

	specs := filterSpecs(TableSpecs(), opts.IncludeJobs)
	return RenderBootstrapSQLForSpecs(role, pub, specs), nil
}

// RenderBootstrapSQLForSpecs generates idempotent bootstrap SQL for the given TableSpecs.
// Exported so integration tests can bootstrap subsets or the complete table list cleanly.
func RenderBootstrapSQLForSpecs(role, pub string, specs []TableSpec) string {
	var b strings.Builder

	fmt.Fprintf(&b, "-- gitlab-stream PostgreSQL 15+ idempotent bootstrap SQL\n")
	fmt.Fprintf(&b, "-- Role: %s | Publication: %s\n", role, pub)
	fmt.Fprintf(&b, "-- Zero schema modifications, zero triggers, zero secret columns.\n\n")
	fmt.Fprintf(&b, "BEGIN;\n\n")

	fmt.Fprintf(&b, "DO $$\nBEGIN\n")
	fmt.Fprintf(&b, "  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%s') THEN\n", role)
	fmt.Fprintf(&b, "    CREATE ROLE %s WITH LOGIN REPLICATION;\n", quoteIdent(role))
	fmt.Fprintf(&b, "  ELSE\n")
	fmt.Fprintf(&b, "    ALTER ROLE %s WITH LOGIN REPLICATION;\n", quoteIdent(role))
	fmt.Fprintf(&b, "  END IF;\n")
	fmt.Fprintf(&b, "END $$;\n\n")

	fmt.Fprintf(&b, "-- Set a strong password out of band before starting gitlab-stream:\n")
	fmt.Fprintf(&b, "-- ALTER ROLE %s WITH PASSWORD '<generated-secret>';\n\n", quoteIdent(role))

	fmt.Fprintf(&b, "GRANT USAGE ON SCHEMA public TO %s;\n\n", quoteIdent(role))

	var requiredSpecs, optionalSpecs []TableSpec
	for _, spec := range specs {
		if spec.Optional {
			optionalSpecs = append(optionalSpecs, spec)
		} else {
			requiredSpecs = append(requiredSpecs, spec)
		}
	}

	fmt.Fprintf(&b, "-- Explicit column-level SELECT grants only (never SELECT * on sensitive tables).\n")
	for _, spec := range requiredSpecs {
		cols := joinQuotedIdents(spec.Columns)
		fmt.Fprintf(&b, "GRANT SELECT (%s) ON TABLE public.%s TO %s;\n", cols, quoteIdent(spec.Name), quoteIdent(role))
	}
	if len(optionalSpecs) > 0 {
		fmt.Fprintf(&b, "\n-- Optional table grants (guarded with to_regclass for older GitLab versions).\n")
		fmt.Fprintf(&b, "DO $$\nBEGIN\n")
		for _, spec := range optionalSpecs {
			cols := joinQuotedIdents(spec.Columns)
			fmt.Fprintf(&b, "  IF to_regclass('public.%s') IS NOT NULL THEN\n", quoteIdent(spec.Name))
			fmt.Fprintf(&b, "    EXECUTE 'GRANT SELECT (%s) ON TABLE public.%s TO %s';\n", cols, quoteIdent(spec.Name), quoteIdent(role))
			fmt.Fprintf(&b, "  END IF;\n")
		}
		fmt.Fprintf(&b, "END $$;\n")
	}

	fmt.Fprintf(&b, "\n-- Column-filtered PG 15+ publication.\n")
	formatClause := func(spec TableSpec) string {
		clause := fmt.Sprintf("public.%s (%s)", quoteIdent(spec.Name), joinQuotedIdents(spec.Columns))
		if spec.RowFilter != "" {
			clause += fmt.Sprintf(" WHERE (%s)", spec.RowFilter)
		}
		return clause
	}

	requiredClauses := make([]string, 0, len(requiredSpecs))
	for _, spec := range requiredSpecs {
		requiredClauses = append(requiredClauses, formatClause(spec))
	}
	joinedRequired := strings.Join(requiredClauses, ",\n    ")

	fmt.Fprintf(&b, "DO $$\nBEGIN\n")
	if len(requiredClauses) > 0 {
		fmt.Fprintf(&b, "  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = '%s') THEN\n", pub)
		fmt.Fprintf(&b, "    CREATE PUBLICATION %s FOR TABLE\n    %s\n    WITH (publish_via_partition_root = true);\n",
			quoteIdent(pub), joinedRequired)
		fmt.Fprintf(&b, "  ELSE\n")
		fmt.Fprintf(&b, "    ALTER PUBLICATION %s SET (publish_via_partition_root = true);\n", quoteIdent(pub))
		fmt.Fprintf(&b, "    ALTER PUBLICATION %s SET TABLE\n    %s;\n", quoteIdent(pub), joinedRequired)
		fmt.Fprintf(&b, "  END IF;\n")
	} else {
		fmt.Fprintf(&b, "  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = '%s') THEN\n", pub)
		fmt.Fprintf(&b, "    CREATE PUBLICATION %s WITH (publish_via_partition_root = true);\n", quoteIdent(pub))
		fmt.Fprintf(&b, "  ELSE\n")
		fmt.Fprintf(&b, "    ALTER PUBLICATION %s SET (publish_via_partition_root = true);\n", quoteIdent(pub))
		fmt.Fprintf(&b, "  END IF;\n")
	}
	for _, spec := range optionalSpecs {
		fmt.Fprintf(&b, "  IF to_regclass('public.%s') IS NOT NULL AND NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = '%s' AND schemaname = 'public' AND tablename = '%s') THEN\n",
			quoteIdent(spec.Name), pub, spec.Name)
		fmt.Fprintf(&b, "    EXECUTE 'ALTER PUBLICATION %s ADD TABLE %s';\n", quoteIdent(pub), strings.ReplaceAll(formatClause(spec), "'", "''"))
		fmt.Fprintf(&b, "  END IF;\n")
	}
	fmt.Fprintf(&b, "END $$;\n\n")

	fmt.Fprintf(&b, "COMMIT;\n")
	return b.String()
}

func filterSpecs(specs []TableSpec, includeJobs bool) []TableSpec {
	if includeJobs {
		return specs
	}
	out := make([]TableSpec, 0, len(specs))
	for _, s := range specs {
		if s.Name == "p_ci_builds" {
			continue
		}
		out = append(out, s)
	}
	return out
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

func joinQuotedIdents(cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = quoteIdent(c)
	}
	return strings.Join(quoted, ", ")
}

func isSafeIdent(s string) bool {
	if s == "" || len(s) > 63 {
		return false
	}
	for i, r := range s {
		letter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_'
		digit := r >= '0' && r <= '9'
		if i == 0 && !letter {
			return false
		}
		if !letter && !digit {
			return false
		}
	}
	return true
}
