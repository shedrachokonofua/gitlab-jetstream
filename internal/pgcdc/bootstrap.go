package pgcdc

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/shdrch/gitlab-stream/internal/cache"
)

// BootstrapCache loads non-sensitive metadata and prior-state transition baselines from PostgreSQL
// into store using ONLY explicitly allowlisted columns. Missing optional tables are skipped safely.
func BootstrapCache(ctx context.Context, conn *pgx.Conn, store *cache.Store, maxPerKind int, logger *slog.Logger) error {
	if maxPerKind <= 0 {
		maxPerKind = 100000
	}
	existing, err := loadTableColumns(ctx, conn)
	if err != nil {
		return fmt.Errorf("inspect schema before bootstrap: %w", err)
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

	// 1. users (strictly non-sensitive columns)
	if hasCols("users", "id", "username", "name", "user_type") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(username, ''), COALESCE(name, ''), COALESCE(user_type, 0) FROM public.users ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "users", "err", err)
		} else {
			for rows.Next() {
				var u cache.User
				if err := rows.Scan(&u.ID, &u.Username, &u.Name, &u.UserType); err == nil {
					store.Users.Set(u.ID, u)
				}
			}
			rows.Close()
		}
	}

	// 2. namespaces
	if hasCols("namespaces", "id", "name", "path", "type", "parent_id", "visibility_level") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(name, ''), COALESCE(path, ''), COALESCE(type, ''), COALESCE(parent_id, 0), COALESCE(visibility_level, 0) FROM public.namespaces ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "namespaces", "err", err)
		} else {
			for rows.Next() {
				var ns cache.Namespace
				if err := rows.Scan(&ns.ID, &ns.Name, &ns.Path, &ns.Type, &ns.ParentID, &ns.VisibilityLevel); err == nil {
					store.Namespaces.Set(ns.ID, ns)
				}
			}
			rows.Close()
		}
	}

	// 3. projects
	if hasCols("projects", "id", "name", "path", "namespace_id", "visibility_level", "archived", "pending_delete") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(name, ''), COALESCE(path, ''), COALESCE(namespace_id, 0), COALESCE(visibility_level, 0), COALESCE(archived, false), COALESCE(pending_delete, false) FROM public.projects ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "projects", "err", err)
		} else {
			for rows.Next() {
				var p cache.Project
				if err := rows.Scan(&p.ID, &p.Name, &p.Path, &p.NamespaceID, &p.VisibilityLevel, &p.Archived, &p.PendingDelete); err == nil {
					store.Projects.Set(p.ID, p)
				}
			}
			rows.Close()
		}
	}

	// 4. routes (populates canonical FullPath on Projects and Namespaces)
	if hasCols("routes", "source_id", "source_type", "path") {
		rows, err := conn.Query(ctx,
			`SELECT COALESCE(source_type, ''), COALESCE(source_id, 0), COALESCE(path, '') FROM public.routes ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "routes", "err", err)
		} else {
			for rows.Next() {
				var srcType, path string
				var srcID int64
				if err := rows.Scan(&srcType, &srcID, &path); err == nil {
					store.ApplyRoute(srcType, srcID, path)
				}
			}
			rows.Close()
		}
	}

	// 5. labels
	if hasCols("labels", "id", "title", "color") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(title, ''), COALESCE(color, '') FROM public.labels ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "labels", "err", err)
		} else {
			for rows.Next() {
				var l cache.Label
				if err := rows.Scan(&l.ID, &l.Title, &l.Color); err == nil {
					store.Labels.Set(l.ID, l)
				}
			}
			rows.Close()
		}
	}

	// 6. environments
	if hasCols("environments", "id", "project_id", "name", "external_url", "tier") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(external_url, ''), COALESCE(tier, 0) FROM public.environments ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "environments", "err", err)
		} else {
			for rows.Next() {
				var e cache.Environment
				if err := rows.Scan(&e.ID, &e.ProjectID, &e.Name, &e.ExternalURL, &e.Tier); err == nil {
					store.Environments.Set(e.ID, e)
				}
			}
			rows.Close()
		}
	}

	// 7. merge_requests
	if hasCols("merge_requests", "id", "iid", "target_project_id", "author_id", "title", "source_branch", "target_branch", "draft", "squash", "state_id", "merge_commit_sha") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(iid, 0), COALESCE(target_project_id, 0), COALESCE(author_id, 0), COALESCE(title, ''), COALESCE(source_branch, ''), COALESCE(target_branch, ''), COALESCE(draft, false), COALESCE(squash, false), COALESCE(state_id, 0), COALESCE(merge_commit_sha, '') FROM public.merge_requests ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "merge_requests", "err", err)
		} else {
			for rows.Next() {
				var mr cache.MRState
				if err := rows.Scan(&mr.ID, &mr.IID, &mr.ProjectID, &mr.AuthorID, &mr.Title, &mr.SourceBranch, &mr.TargetBranch, &mr.Draft, &mr.Squash, &mr.StateID, &mr.MergeCommitSHA); err == nil {
					store.MergeRequests.Set(mr.ID, mr)
				}
			}
			rows.Close()
		}
	}

	// 8. issues
	if hasCols("issues", "id", "iid", "project_id", "author_id", "title", "state_id", "confidential", "work_item_type_id") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(iid, 0), COALESCE(project_id, 0), COALESCE(author_id, 0), COALESCE(title, ''), COALESCE(state_id, 0), COALESCE(confidential, false), COALESCE(work_item_type_id, 0) FROM public.issues ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "issues", "err", err)
		} else {
			for rows.Next() {
				var iss cache.IssueState
				if err := rows.Scan(&iss.ID, &iss.IID, &iss.ProjectID, &iss.AuthorID, &iss.Title, &iss.StateID, &iss.Confidential, &iss.WorkItemTypeID); err == nil {
					store.Issues.Set(iss.ID, iss)
				}
			}
			rows.Close()
		}
	}

	// 9. p_ci_pipelines & p_ci_builds (terminal-status dedup baseline)
	if hasCols("p_ci_pipelines", "id", "project_id", "status", "ref", "sha") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(status, ''), COALESCE(ref, ''), COALESCE(sha, '') FROM public.p_ci_pipelines ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "p_ci_pipelines", "err", err)
		} else {
			for rows.Next() {
				var p cache.PipelineState
				if err := rows.Scan(&p.ID, &p.ProjectID, &p.Status, &p.Ref, &p.SHA); err == nil {
					store.Pipelines.Set(p.ID, p)
				}
			}
			rows.Close()
		}
	}
	if hasCols("p_ci_builds", "id", "status") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(status, '') FROM public.p_ci_builds ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "p_ci_builds", "err", err)
		} else {
			for rows.Next() {
				var id int64
				var status string
				if err := rows.Scan(&id, &status); err == nil && id > 0 {
					store.Builds.Set(id, strings.ToLower(strings.TrimSpace(status)))
				}
			}
			rows.Close()
		}
	}

	// 10. ci_refs
	if hasCols("ci_refs", "id", "project_id", "status", "ref_path") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(status, 0), COALESCE(ref_path, '') FROM public.ci_refs ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "ci_refs", "err", err)
		} else {
			for rows.Next() {
				var r cache.CIRefState
				if err := rows.Scan(&r.ID, &r.ProjectID, &r.Status, &r.RefPath); err == nil {
					store.CIRefs.Set(r.ID, r)
				}
			}
			rows.Close()
		}
	}

	// 11. ci_unit_tests
	if hasCols("ci_unit_tests", "id", "project_id", "suite_name", "name", "key_hash") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(suite_name, ''), COALESCE(name, ''), COALESCE(key_hash, '') FROM public.ci_unit_tests ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "ci_unit_tests", "err", err)
		} else {
			for rows.Next() {
				var t cache.CIUnitTest
				if err := rows.Scan(&t.ID, &t.ProjectID, &t.SuiteName, &t.Name, &t.KeyHash); err == nil {
					store.CIUnitTests.Set(t.ID, t)
				}
			}
			rows.Close()
		}
	}

	// 12. deployments
	if hasCols("deployments", "id", "project_id", "environment_id", "status", "ref", "sha") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(environment_id, 0), COALESCE(status, 0), COALESCE(ref, ''), COALESCE(sha, '') FROM public.deployments ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "deployments", "err", err)
		} else {
			for rows.Next() {
				var d cache.DeploymentState
				if err := rows.Scan(&d.ID, &d.ProjectID, &d.EnvironmentID, &d.Status, &d.Ref, &d.SHA); err == nil {
					store.Deployments.Set(d.ID, d)
				}
			}
			rows.Close()
		}
	}

	// 13. terraform_states
	if hasCols("terraform_states", "id", "project_id", "name", "lock_xid") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(lock_xid, '') FROM public.terraform_states ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "terraform_states", "err", err)
		} else {
			for rows.Next() {
				var tf cache.TerraformState
				if err := rows.Scan(&tf.ID, &tf.ProjectID, &tf.Name, &tf.LockXID); err == nil {
					store.TerraformStates.Set(tf.ID, tf)
				}
			}
			rows.Close()
		}
	}

	// 14. packages_packages
	if hasCols("packages_packages", "id", "project_id", "name", "version", "package_type", "status") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(version, ''), COALESCE(package_type, 0), COALESCE(status, 0) FROM public.packages_packages ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "packages_packages", "err", err)
		} else {
			for rows.Next() {
				var pkg cache.PackageState
				if err := rows.Scan(&pkg.ID, &pkg.ProjectID, &pkg.Name, &pkg.Version, &pkg.PackageType, &pkg.Status); err == nil {
					store.Packages.Set(pkg.ID, pkg)
				}
			}
			rows.Close()
		}
	}

	// 15. remote_mirrors
	if hasCols("remote_mirrors", "id", "project_id", "remote_name", "update_status", "only_protected_branches") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(remote_name, ''), COALESCE(update_status, ''), COALESCE(only_protected_branches, false) FROM public.remote_mirrors ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "remote_mirrors", "err", err)
		} else {
			for rows.Next() {
				var rm cache.RemoteMirrorState
				if err := rows.Scan(&rm.ID, &rm.ProjectID, &rm.RemoteName, &rm.UpdateStatus, &rm.OnlyProtectedBranches); err == nil {
					store.RemoteMirrors.Set(rm.ID, rm)
				}
			}
			rows.Close()
		}
	}

	// 16. personal_access_tokens (strictly no token_digest)
	if hasCols("personal_access_tokens", "id", "user_id", "name", "revoked") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(user_id, 0), COALESCE(name, ''), COALESCE(revoked, false) FROM public.personal_access_tokens ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "personal_access_tokens", "err", err)
		} else {
			for rows.Next() {
				var pat cache.PATState
				if err := rows.Scan(&pat.ID, &pat.UserID, &pat.Name, &pat.Revoked); err == nil {
					store.PATs.Set(pat.ID, pat)
				}
			}
			rows.Close()
		}
	}

	// 17. oauth_access_tokens (strictly no token/refresh_token)
	if hasCols("oauth_access_tokens", "id", "resource_owner_id", "application_id", "revoked_at") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(resource_owner_id, 0), COALESCE(application_id, 0), (revoked_at IS NOT NULL) FROM public.oauth_access_tokens ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "oauth_access_tokens", "err", err)
		} else {
			for rows.Next() {
				var tok cache.OAuthTokenState
				if err := rows.Scan(&tok.ID, &tok.ResourceOwnerID, &tok.ApplicationID, &tok.Revoked); err == nil {
					store.OAuthTokens.Set(tok.ID, tok)
				}
			}
			rows.Close()
		}
	}

	// 18. cluster_agent_tokens (strictly no token_encrypted)
	if hasCols("cluster_agent_tokens", "id", "agent_id", "project_id", "name", "status") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(agent_id, 0), COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(status, 0) FROM public.cluster_agent_tokens ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "cluster_agent_tokens", "err", err)
		} else {
			for rows.Next() {
				var tok cache.ClusterAgentTokenState
				if err := rows.Scan(&tok.ID, &tok.AgentID, &tok.ProjectID, &tok.Name, &tok.Status); err == nil {
					store.ClusterAgentTokens.Set(tok.ID, tok)
				}
			}
			rows.Close()
		}
	}

	// 19. members
	if hasCols("members", "id", "source_type", "source_id", "user_id", "access_level") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(source_type, ''), COALESCE(source_id, 0), COALESCE(user_id, 0), COALESCE(access_level, 0) FROM public.members ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "members", "err", err)
		} else {
			for rows.Next() {
				var m cache.MemberState
				if err := rows.Scan(&m.ID, &m.SourceType, &m.SourceID, &m.UserID, &m.AccessLevel); err == nil {
					store.Members.Set(m.ID, m)
				}
			}
			rows.Close()
		}
	}

	// 20. protected_branches
	if hasCols("protected_branches", "id", "project_id", "name", "allow_force_push", "code_owner_approval_required") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(name, ''), COALESCE(allow_force_push, false), COALESCE(code_owner_approval_required, false) FROM public.protected_branches ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "protected_branches", "err", err)
		} else {
			for rows.Next() {
				var pb cache.ProtectedBranchState
				if err := rows.Scan(&pb.ID, &pb.ProjectID, &pb.Name, &pb.AllowForcePush, &pb.CodeOwnerApprovalRequired); err == nil {
					store.ProtectedBranches.Set(pb.ID, pb)
				}
			}
			rows.Close()
		}
	}

	// 21. approvals (for DELETE enrichment under REPLICA IDENTITY DEFAULT)
	if hasCols("approvals", "id", "merge_request_id", "user_id", "project_id", "patch_id_sha") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(merge_request_id, 0), COALESCE(user_id, 0), COALESCE(project_id, 0), patch_id_sha FROM public.approvals ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "approvals", "err", err)
		} else {
			for rows.Next() {
				var a cache.ApprovalState
				var shaBytes []byte
				if err := rows.Scan(&a.ID, &a.MergeRequestID, &a.UserID, &a.ProjectID, &shaBytes); err == nil {
					if len(shaBytes) > 0 {
						a.PatchIDSHA = hex.EncodeToString(shaBytes)
					}
					store.Approvals.Set(a.ID, a)
				}
			}
			rows.Close()
		}
	}

	// 22. keys (strictly no `key` column)
	if hasCols("keys", "id", "user_id", "title", "type", "usage_type", "fingerprint_sha256") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(user_id, 0), COALESCE(title, ''), COALESCE(type, ''), COALESCE(usage_type, 0), fingerprint_sha256 FROM public.keys ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "keys", "err", err)
		} else {
			for rows.Next() {
				var k cache.KeyState
				var fp []byte
				if err := rows.Scan(&k.ID, &k.UserID, &k.Title, &k.Type, &k.UsageType, &fp); err == nil {
					if len(fp) > 0 {
						k.FingerprintSHA256 = hex.EncodeToString(fp)
					}
					store.Keys.Set(k.ID, k)
				}
			}
			rows.Close()
		}
	}

	// 23. ci_variables & ci_group_variables (strictly no encrypted_value*)
	if hasCols("ci_variables", "id", "project_id", "key", "environment_scope", "protected", "masked", "hidden") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(key, ''), COALESCE(environment_scope, '*'), COALESCE(protected, false), COALESCE(masked, false), COALESCE(hidden, false) FROM public.ci_variables ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "ci_variables", "err", err)
		} else {
			for rows.Next() {
				var v cache.CIVarState
				if err := rows.Scan(&v.ID, &v.OwnerID, &v.Key, &v.EnvironmentScope, &v.Protected, &v.Masked, &v.Hidden); err == nil {
					store.CIVariables.Set(v.ID, v)
				}
			}
			rows.Close()
		}
	}
	if hasCols("ci_group_variables", "id", "group_id", "key", "environment_scope", "protected", "masked", "hidden") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(group_id, 0), COALESCE(key, ''), COALESCE(environment_scope, '*'), COALESCE(protected, false), COALESCE(masked, false), COALESCE(hidden, false) FROM public.ci_group_variables ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "ci_group_variables", "err", err)
		} else {
			for rows.Next() {
				var v cache.CIVarState
				if err := rows.Scan(&v.ID, &v.OwnerID, &v.Key, &v.EnvironmentScope, &v.Protected, &v.Masked, &v.Hidden); err == nil {
					store.CIGroupVariables.Set(v.ID, v)
				}
			}
			rows.Close()
		}
	}

	// 24. web_hooks (strictly no encrypted_url / encrypted_token)
	if hasCols("web_hooks", "id", "project_id", "group_id", "type", "name") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(project_id, 0), COALESCE(group_id, 0), COALESCE(type, ''), COALESCE(name, '') FROM public.web_hooks ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "web_hooks", "err", err)
		} else {
			for rows.Next() {
				var wh cache.WebHookState
				if err := rows.Scan(&wh.ID, &wh.ProjectID, &wh.GroupID, &wh.Type, &wh.Name); err == nil {
					store.WebHooks.Set(wh.ID, wh)
				}
			}
			rows.Close()
		}
	}

	// 25. project_settings & project_ci_cd_settings
	if hasCols("project_settings", "project_id", "allow_merge_without_pipeline", "runner_registration_enabled") {
		rows, err := conn.Query(ctx,
			`SELECT project_id, COALESCE(allow_merge_without_pipeline, false), COALESCE(runner_registration_enabled, false) FROM public.project_settings ORDER BY project_id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "project_settings", "err", err)
		} else {
			for rows.Next() {
				var ps cache.ProjectSettingsState
				if err := rows.Scan(&ps.ProjectID, &ps.AllowMergeWithoutPipeline, &ps.RunnerRegistrationEnabled); err == nil {
					store.ProjectSettings.Set(ps.ProjectID, ps)
				}
			}
			rows.Close()
		}
	}
	if hasCols("project_ci_cd_settings", "project_id", "job_token_scope_enabled", "inbound_job_token_scope_enabled", "merge_trains_enabled", "merge_pipelines_enabled", "allow_fork_pipelines_to_run_in_parent_project") {
		rows, err := conn.Query(ctx,
			`SELECT project_id, COALESCE(job_token_scope_enabled, false), COALESCE(inbound_job_token_scope_enabled, false), COALESCE(merge_trains_enabled, false), COALESCE(merge_pipelines_enabled, false), COALESCE(allow_fork_pipelines_to_run_in_parent_project, false) FROM public.project_ci_cd_settings ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "project_ci_cd_settings", "err", err)
		} else {
			for rows.Next() {
				var cs cache.ProjectCICDSettingsState
				if err := rows.Scan(&cs.ProjectID, &cs.JobTokenScopeEnabled, &cs.InboundJobTokenScopeEnabled, &cs.MergeTrainsEnabled, &cs.MergePipelinesEnabled, &cs.AllowForkPipelinesToRunInParentProject); err == nil {
					store.ProjectCICDSettings.Set(cs.ProjectID, cs)
				}
			}
			rows.Close()
		}
	}

	// 26. instance_type_ci_runners & machines
	if hasCols("instance_type_ci_runners", "id", "name", "active", "locked") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(name, ''), COALESCE(active, false), COALESCE(locked, false) FROM public.instance_type_ci_runners ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "instance_type_ci_runners", "err", err)
		} else {
			for rows.Next() {
				var r cache.RunnerState
				if err := rows.Scan(&r.ID, &r.Name, &r.Active, &r.Locked); err == nil {
					store.Runners.Set(r.ID, r)
				}
			}
			rows.Close()
		}
	}
	if hasCols("instance_type_ci_runner_machines", "id", "runner_id", "version", "platform", "architecture", "executor_type") {
		rows, err := conn.Query(ctx,
			`SELECT id, COALESCE(runner_id, 0), COALESCE(version, ''), COALESCE(platform, ''), COALESCE(architecture, ''), COALESCE(executor_type, 0) FROM public.instance_type_ci_runner_machines ORDER BY id DESC LIMIT $1`,
			maxPerKind)
		if err != nil {
			logger.Warn("bootstrap query failed", "table", "instance_type_ci_runner_machines", "err", err)
		} else {
			for rows.Next() {
				var rm cache.RunnerMachineState
				if err := rows.Scan(&rm.ID, &rm.RunnerID, &rm.Version, &rm.Platform, &rm.Architecture, &rm.ExecutorType); err == nil {
					store.RunnerMachines.Set(rm.ID, rm)
				}
			}
			rows.Close()
		}
	}

	logger.Info("cache bootstrap completed",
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
