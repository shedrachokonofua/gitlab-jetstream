package pgcdc

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
)

// BootstrapCache loads non-sensitive metadata and prior-state transition baselines from PostgreSQL
// inside a single REPEATABLE READ READ ONLY transaction using ONLY explicitly allowlisted columns.
// It tags loaded entries as bootstrapped and records the snapshot WAL LSN on store so the normalizer
// never suppresses real state transitions replayed from WAL with FinalLSN <= bootstrapLSN.
func BootstrapCache(ctx context.Context, conn *pgx.Conn, store *cache.Store, maxPerKind int, logger *slog.Logger) error {
	if maxPerKind <= 0 {
		maxPerKind = 100000
	}
	existing, err := loadTableColumns(ctx, conn)
	if err != nil {
		return fmt.Errorf("inspect schema before bootstrap: %w", err)
	}

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return fmt.Errorf("begin repeatable-read bootstrap tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Establish the REPEATABLE READ MVCC snapshot and capture a WAL LSN upper bound
	// strictly >= every committed transaction visible in this snapshot.
	var lsnText string
	var snapLSN pglogrepl.LSN
	if err := tx.QueryRow(ctx, `
		SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END)::text
	`).Scan(&lsnText); err != nil {
		logger.Warn("failed to capture bootstrap WAL LSN", "err", err)
	} else if parsed, parseErr := pglogrepl.ParseLSN(lsnText); parseErr == nil {
		snapLSN = parsed
	}

	hasCols := func(table string, cols ...string) bool {
		tc, ok := existing[table]
		if !ok {
			return false
		}
		for _, c := range cols {
			if !tc[c] {
				return false
			}
		}
		return true
	}

	// queryTable executes a single table query inside a nested savepoint so an individual
	// table failure (e.g. missing optional grant) never aborts the enclosing snapshot tx.
	queryTable := func(table, query string, scanRow func(rows pgx.Rows)) {
		sub, err := tx.Begin(ctx)
		if err != nil {
			logger.Warn("bootstrap savepoint failed", "table", table, "err", err)
			return
		}
		rows, err := sub.Query(ctx, query, maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", table, "err", err)
			_ = sub.Rollback(ctx)
			return
		}
		for rows.Next() {
			scanRow(rows)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			logger.Warn("bootstrap row iteration failed", "table", table, "err", err)
			_ = sub.Rollback(ctx)
			return
		}
		_ = sub.Commit(ctx)
	}

	// 1. users (strictly non-sensitive columns)
	if hasCols("users", "id", "username", "name", "user_type") {
		queryTable("users",
			`SELECT id, COALESCE(username, ''), COALESCE(name, ''), COALESCE(user_type, 0) FROM public.users ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var u cache.User
				if err := rows.Scan(&u.ID, &u.Username, &u.Name, &u.UserType); err == nil {
					store.Users.SetBootstrapped(u.ID, u)
				}
			})
	}

	// 2. namespaces
	if hasCols("namespaces", "id", "name", "path", "type", "parent_id", "visibility_level") {
		queryTable("namespaces",
			`SELECT id, COALESCE(name, ''), COALESCE(path, ''), COALESCE(type, ''), COALESCE(parent_id, 0), COALESCE(visibility_level, 0) FROM public.namespaces ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var ns cache.Namespace
				if err := rows.Scan(&ns.ID, &ns.Name, &ns.Path, &ns.Type, &ns.ParentID, &ns.VisibilityLevel); err == nil {
					store.Namespaces.SetBootstrapped(ns.ID, ns)
				}
			})
	}

	// 3. projects
	if hasCols("projects", "id", "name", "path", "namespace_id", "visibility_level", "archived", "pending_delete") {
		queryTable("projects",
			`SELECT id, COALESCE(name, ''), COALESCE(path, ''), COALESCE(namespace_id, 0), COALESCE(visibility_level, 0), COALESCE(archived, false), COALESCE(pending_delete, false) FROM public.projects ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var p cache.Project
				if err := rows.Scan(&p.ID, &p.Name, &p.Path, &p.NamespaceID, &p.VisibilityLevel, &p.Archived, &p.PendingDelete); err == nil {
					store.Projects.SetBootstrapped(p.ID, p)
				}
			})
	}

	// 4. routes (populates canonical FullPath on Projects and Namespaces, preserving bootstrap origin)
	if hasCols("routes", "source_id", "source_type", "path") {
		queryTable("routes",
			`SELECT COALESCE(source_type, ''), COALESCE(source_id, 0), COALESCE(path, '') FROM public.routes ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var srcType, path string
				var srcID int64
				if err := rows.Scan(&srcType, &srcID, &path); err == nil {
					store.ApplyRoute(srcType, srcID, path)
				}
			})
	}

	// 5. labels
	if hasCols("labels", "id", "title", "color") {
		queryTable("labels",
			`SELECT id, COALESCE(title, ''), COALESCE(color, '') FROM public.labels ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var l cache.Label
				if err := rows.Scan(&l.ID, &l.Title, &l.Color); err == nil {
					store.Labels.SetBootstrapped(l.ID, l)
				}
			})
	}

	// 6. environments
	if hasCols("environments", "id", "project_id", "name", "external_url", "tier") {
		queryTable("environments",
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(external_url, ''), COALESCE(tier, 0) FROM public.environments ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var e cache.Environment
				if err := rows.Scan(&e.ID, &e.ProjectID, &e.Name, &e.ExternalURL, &e.Tier); err == nil {
					store.Environments.SetBootstrapped(e.ID, e)
				}
			})
	}

	// 7. merge_requests
	if hasCols("merge_requests", "id", "iid", "target_project_id", "author_id", "title", "source_branch", "target_branch", "draft", "squash", "state_id", "merge_commit_sha") {
		queryTable("merge_requests",
			`SELECT id, COALESCE(iid, 0), COALESCE(target_project_id, 0), COALESCE(author_id, 0), COALESCE(title, ''), COALESCE(source_branch, ''), COALESCE(target_branch, ''), COALESCE(draft, false), COALESCE(squash, false), COALESCE(state_id, 0), COALESCE(merge_commit_sha, '') FROM public.merge_requests ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var mr cache.MRState
				if err := rows.Scan(&mr.ID, &mr.IID, &mr.ProjectID, &mr.AuthorID, &mr.Title, &mr.SourceBranch, &mr.TargetBranch, &mr.Draft, &mr.Squash, &mr.StateID, &mr.MergeCommitSHA); err == nil {
					store.MergeRequests.SetBootstrapped(mr.ID, mr)
				}
			})
	}

	// 8. issues
	if hasCols("issues", "id", "iid", "project_id", "author_id", "title", "state_id", "confidential", "work_item_type_id") {
		queryTable("issues",
			`SELECT id, COALESCE(iid, 0), COALESCE(project_id, 0), COALESCE(author_id, 0), COALESCE(title, ''), COALESCE(state_id, 0), COALESCE(confidential, false), COALESCE(work_item_type_id, 0) FROM public.issues ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var iss cache.IssueState
				if err := rows.Scan(&iss.ID, &iss.IID, &iss.ProjectID, &iss.AuthorID, &iss.Title, &iss.StateID, &iss.Confidential, &iss.WorkItemTypeID); err == nil {
					store.Issues.SetBootstrapped(iss.ID, iss)
				}
			})
	}

	// 9. p_ci_pipelines & p_ci_builds (terminal-status dedup baseline)
	if hasCols("p_ci_pipelines", "id", "project_id", "status", "ref", "sha") {
		queryTable("p_ci_pipelines",
			`SELECT id, COALESCE(project_id, 0), COALESCE(status, ''), COALESCE(ref, ''), COALESCE(sha, '') FROM public.p_ci_pipelines ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var p cache.PipelineState
				if err := rows.Scan(&p.ID, &p.ProjectID, &p.Status, &p.Ref, &p.SHA); err == nil {
					store.Pipelines.SetBootstrapped(p.ID, p)
				}
			})
	}
	if hasCols("p_ci_builds", "id", "status") {
		queryTable("p_ci_builds",
			`SELECT id, COALESCE(status, '') FROM public.p_ci_builds ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var id int64
				var status string
				if err := rows.Scan(&id, &status); err == nil && id > 0 {
					store.Builds.SetBootstrapped(id, strings.ToLower(strings.TrimSpace(status)))
				}
			})
	}

	// 10. ci_refs
	if hasCols("ci_refs", "id", "project_id", "status", "ref_path") {
		queryTable("ci_refs",
			`SELECT id, COALESCE(project_id, 0), COALESCE(status, 0), COALESCE(ref_path, '') FROM public.ci_refs ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var r cache.CIRefState
				if err := rows.Scan(&r.ID, &r.ProjectID, &r.Status, &r.RefPath); err == nil {
					store.CIRefs.SetBootstrapped(r.ID, r)
				}
			})
	}

	// 11. ci_unit_tests
	if hasCols("ci_unit_tests", "id", "project_id", "suite_name", "name", "key_hash") {
		queryTable("ci_unit_tests",
			`SELECT id, COALESCE(project_id, 0), COALESCE(suite_name, ''), COALESCE(name, ''), COALESCE(key_hash, '') FROM public.ci_unit_tests ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var t cache.CIUnitTest
				if err := rows.Scan(&t.ID, &t.ProjectID, &t.SuiteName, &t.Name, &t.KeyHash); err == nil {
					store.CIUnitTests.SetBootstrapped(t.ID, t)
				}
			})
	}

	// 12. deployments
	if hasCols("deployments", "id", "project_id", "environment_id", "status", "ref", "sha") {
		queryTable("deployments",
			`SELECT id, COALESCE(project_id, 0), COALESCE(environment_id, 0), COALESCE(status, 0), COALESCE(ref, ''), COALESCE(sha, '') FROM public.deployments ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var d cache.DeploymentState
				if err := rows.Scan(&d.ID, &d.ProjectID, &d.EnvironmentID, &d.Status, &d.Ref, &d.SHA); err == nil {
					store.Deployments.SetBootstrapped(d.ID, d)
				}
			})
	}

	// 13. terraform_states
	if hasCols("terraform_states", "id", "project_id", "name", "lock_xid") {
		queryTable("terraform_states",
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(lock_xid, '') FROM public.terraform_states ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var tf cache.TerraformState
				if err := rows.Scan(&tf.ID, &tf.ProjectID, &tf.Name, &tf.LockXID); err == nil {
					store.TerraformStates.SetBootstrapped(tf.ID, tf)
				}
			})
	}

	// 14. packages_packages
	if hasCols("packages_packages", "id", "project_id", "name", "version", "package_type", "status") {
		queryTable("packages_packages",
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(version, ''), COALESCE(package_type, 0), COALESCE(status, 0) FROM public.packages_packages ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var pkg cache.PackageState
				if err := rows.Scan(&pkg.ID, &pkg.ProjectID, &pkg.Name, &pkg.Version, &pkg.PackageType, &pkg.Status); err == nil {
					store.Packages.SetBootstrapped(pkg.ID, pkg)
				}
			})
	}

	// 15. remote_mirrors
	if hasCols("remote_mirrors", "id", "project_id", "remote_name", "update_status", "only_protected_branches") {
		queryTable("remote_mirrors",
			`SELECT id, COALESCE(project_id, 0), COALESCE(remote_name, ''), COALESCE(update_status, ''), COALESCE(only_protected_branches, false) FROM public.remote_mirrors ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var rm cache.RemoteMirrorState
				if err := rows.Scan(&rm.ID, &rm.ProjectID, &rm.RemoteName, &rm.UpdateStatus, &rm.OnlyProtectedBranches); err == nil {
					store.RemoteMirrors.SetBootstrapped(rm.ID, rm)
				}
			})
	}

	// 16. personal_access_tokens (strictly no token_digest)
	if hasCols("personal_access_tokens", "id", "user_id", "name", "revoked") {
		queryTable("personal_access_tokens",
			`SELECT id, COALESCE(user_id, 0), COALESCE(name, ''), COALESCE(revoked, false) FROM public.personal_access_tokens ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var pat cache.PATState
				if err := rows.Scan(&pat.ID, &pat.UserID, &pat.Name, &pat.Revoked); err == nil {
					store.PATs.SetBootstrapped(pat.ID, pat)
				}
			})
	}

	// 17. oauth_access_tokens (strictly no token/refresh_token)
	if hasCols("oauth_access_tokens", "id", "resource_owner_id", "application_id", "revoked_at") {
		queryTable("oauth_access_tokens",
			`SELECT id, COALESCE(resource_owner_id, 0), COALESCE(application_id, 0), (revoked_at IS NOT NULL) FROM public.oauth_access_tokens ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var tok cache.OAuthTokenState
				if err := rows.Scan(&tok.ID, &tok.ResourceOwnerID, &tok.ApplicationID, &tok.Revoked); err == nil {
					store.OAuthTokens.SetBootstrapped(tok.ID, tok)
				}
			})
	}

	// 18. cluster_agent_tokens (strictly no token_encrypted)
	if hasCols("cluster_agent_tokens", "id", "agent_id", "project_id", "name", "status") {
		queryTable("cluster_agent_tokens",
			`SELECT id, COALESCE(agent_id, 0), COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(status, 0) FROM public.cluster_agent_tokens ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var tok cache.ClusterAgentTokenState
				if err := rows.Scan(&tok.ID, &tok.AgentID, &tok.ProjectID, &tok.Name, &tok.Status); err == nil {
					store.ClusterAgentTokens.SetBootstrapped(tok.ID, tok)
				}
			})
	}

	// 19. members
	if hasCols("members", "id", "source_type", "source_id", "user_id", "access_level") {
		queryTable("members",
			`SELECT id, COALESCE(source_type, ''), COALESCE(source_id, 0), COALESCE(user_id, 0), COALESCE(access_level, 0) FROM public.members ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var m cache.MemberState
				if err := rows.Scan(&m.ID, &m.SourceType, &m.SourceID, &m.UserID, &m.AccessLevel); err == nil {
					store.Members.SetBootstrapped(m.ID, m)
				}
			})
	}

	// 20. protected_branches
	if hasCols("protected_branches", "id", "project_id", "name", "allow_force_push", "code_owner_approval_required") {
		queryTable("protected_branches",
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(allow_force_push, false), COALESCE(code_owner_approval_required, false) FROM public.protected_branches ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var pb cache.ProtectedBranchState
				if err := rows.Scan(&pb.ID, &pb.ProjectID, &pb.Name, &pb.AllowForcePush, &pb.CodeOwnerApprovalRequired); err == nil {
					store.ProtectedBranches.SetBootstrapped(pb.ID, pb)
				}
			})
	}

	// 21. approvals (for DELETE enrichment under REPLICA IDENTITY DEFAULT)
	if hasCols("approvals", "id", "merge_request_id", "user_id", "project_id", "patch_id_sha") {
		queryTable("approvals",
			`SELECT id, COALESCE(merge_request_id, 0), COALESCE(user_id, 0), COALESCE(project_id, 0), patch_id_sha FROM public.approvals ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var a cache.ApprovalState
				var shaBytes []byte
				if err := rows.Scan(&a.ID, &a.MergeRequestID, &a.UserID, &a.ProjectID, &shaBytes); err == nil {
					if len(shaBytes) > 0 {
						a.PatchIDSHA = hex.EncodeToString(shaBytes)
					}
					store.Approvals.SetBootstrapped(a.ID, a)
				}
			})
	}

	// 22. keys (strictly no `key` column)
	if hasCols("keys", "id", "user_id", "title", "type", "usage_type", "fingerprint_sha256") {
		queryTable("keys",
			`SELECT id, COALESCE(user_id, 0), COALESCE(title, ''), COALESCE(type, ''), COALESCE(usage_type, 0), fingerprint_sha256 FROM public.keys ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var k cache.KeyState
				var fp []byte
				if err := rows.Scan(&k.ID, &k.UserID, &k.Title, &k.Type, &k.UsageType, &fp); err == nil {
					if len(fp) > 0 {
						k.FingerprintSHA256 = hex.EncodeToString(fp)
					}
					store.Keys.SetBootstrapped(k.ID, k)
				}
			})
	}

	// 23. ci_variables & ci_group_variables (strictly no encrypted_value*)
	if hasCols("ci_variables", "id", "project_id", "key", "environment_scope", "protected", "masked", "hidden") {
		queryTable("ci_variables",
			`SELECT id, COALESCE(project_id, 0), COALESCE(key, ''), COALESCE(environment_scope, '*'), COALESCE(protected, false), COALESCE(masked, false), COALESCE(hidden, false) FROM public.ci_variables ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var v cache.CIVarState
				if err := rows.Scan(&v.ID, &v.OwnerID, &v.Key, &v.EnvironmentScope, &v.Protected, &v.Masked, &v.Hidden); err == nil {
					store.CIVariables.SetBootstrapped(v.ID, v)
				}
			})
	}
	if hasCols("ci_group_variables", "id", "group_id", "key", "environment_scope", "protected", "masked", "hidden") {
		queryTable("ci_group_variables",
			`SELECT id, COALESCE(group_id, 0), COALESCE(key, ''), COALESCE(environment_scope, '*'), COALESCE(protected, false), COALESCE(masked, false), COALESCE(hidden, false) FROM public.ci_group_variables ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var v cache.CIVarState
				if err := rows.Scan(&v.ID, &v.OwnerID, &v.Key, &v.EnvironmentScope, &v.Protected, &v.Masked, &v.Hidden); err == nil {
					store.CIGroupVariables.SetBootstrapped(v.ID, v)
				}
			})
	}

	// 24. web_hooks (strictly no encrypted_url / encrypted_token)
	if hasCols("web_hooks", "id", "project_id", "group_id", "type", "name") {
		queryTable("web_hooks",
			`SELECT id, COALESCE(project_id, 0), COALESCE(group_id, 0), COALESCE(type, ''), COALESCE(name, '') FROM public.web_hooks ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var wh cache.WebHookState
				if err := rows.Scan(&wh.ID, &wh.ProjectID, &wh.GroupID, &wh.Type, &wh.Name); err == nil {
					store.WebHooks.SetBootstrapped(wh.ID, wh)
				}
			})
	}

	// 25. project_settings & project_ci_cd_settings
	if hasCols("project_settings", "project_id", "allow_merge_without_pipeline", "runner_registration_enabled") {
		queryTable("project_settings",
			`SELECT project_id, COALESCE(allow_merge_without_pipeline, false), COALESCE(runner_registration_enabled, false) FROM public.project_settings ORDER BY project_id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var ps cache.ProjectSettingsState
				if err := rows.Scan(&ps.ProjectID, &ps.AllowMergeWithoutPipeline, &ps.RunnerRegistrationEnabled); err == nil {
					store.ProjectSettings.SetBootstrapped(ps.ProjectID, ps)
				}
			})
	}
	if hasCols("project_ci_cd_settings", "project_id", "job_token_scope_enabled", "inbound_job_token_scope_enabled", "merge_trains_enabled", "merge_pipelines_enabled", "allow_fork_pipelines_to_run_in_parent_project") {
		queryTable("project_ci_cd_settings",
			`SELECT project_id, COALESCE(job_token_scope_enabled, false), COALESCE(inbound_job_token_scope_enabled, false), COALESCE(merge_trains_enabled, false), COALESCE(merge_pipelines_enabled, false), COALESCE(allow_fork_pipelines_to_run_in_parent_project, false) FROM public.project_ci_cd_settings ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var cs cache.ProjectCICDSettingsState
				if err := rows.Scan(&cs.ProjectID, &cs.JobTokenScopeEnabled, &cs.InboundJobTokenScopeEnabled, &cs.MergeTrainsEnabled, &cs.MergePipelinesEnabled, &cs.AllowForkPipelinesToRunInParentProject); err == nil {
					store.ProjectCICDSettings.SetBootstrapped(cs.ProjectID, cs)
				}
			})
	}

	// 26. instance_type_ci_runners & machines
	if hasCols("instance_type_ci_runners", "id", "name", "active", "locked") {
		queryTable("instance_type_ci_runners",
			`SELECT id, COALESCE(name, ''), COALESCE(active, false), COALESCE(locked, false) FROM public.instance_type_ci_runners ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var r cache.RunnerState
				if err := rows.Scan(&r.ID, &r.Name, &r.Active, &r.Locked); err == nil {
					store.Runners.SetBootstrapped(r.ID, r)
				}
			})
	}
	if hasCols("instance_type_ci_runner_machines", "id", "runner_id", "version", "platform", "architecture", "executor_type") {
		queryTable("instance_type_ci_runner_machines",
			`SELECT id, COALESCE(runner_id, 0), COALESCE(version, ''), COALESCE(platform, ''), COALESCE(architecture, ''), COALESCE(executor_type, 0) FROM public.instance_type_ci_runner_machines ORDER BY id DESC LIMIT $1`,
			func(rows pgx.Rows) {
				var rm cache.RunnerMachineState
				if err := rows.Scan(&rm.ID, &rm.RunnerID, &rm.Version, &rm.Platform, &rm.Architecture, &rm.ExecutorType); err == nil {
					store.RunnerMachines.SetBootstrapped(rm.ID, rm)
				}
			})
	}

	_ = tx.Commit(ctx)
	if snapLSN > 0 {
		store.SetBootstrapLSN(uint64(snapLSN))
	}

	logger.Info("cache bootstrap completed",
		"bootstrap_lsn", snapLSN.String(),
		"users", store.Users.Len(),
		"projects", store.Projects.Len(),
		"namespaces", store.Namespaces.Len(),
		"merge_requests", store.MergeRequests.Len(),
		"issues", store.Issues.Len(),
		"pipelines", store.Pipelines.Len(),
	)
	return nil
}

func loadTableColumns(ctx context.Context, conn *pgx.Conn) (map[string]map[string]bool, error) {
	rows, err := conn.Query(ctx, `
		SELECT table_name, column_name
		FROM information_schema.columns
		WHERE table_schema = 'public'
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make(map[string]map[string]bool)
	for rows.Next() {
		var tbl, col string
		if err := rows.Scan(&tbl, &col); err != nil {
			return nil, err
		}
		tbl = strings.ToLower(tbl)
		col = strings.ToLower(col)
		if res[tbl] == nil {
			res[tbl] = make(map[string]bool)
		}
		res[tbl][col] = true
	}
	return res, rows.Err()
}
