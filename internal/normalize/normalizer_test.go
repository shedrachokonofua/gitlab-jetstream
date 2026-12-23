package normalize

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
)

func cols(kv ...string) map[string]*string {
	m := make(map[string]*string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		v := kv[i+1]
		if v == "<NULL>" {
			m[kv[i]] = nil
		} else {
			val := v
			m[kv[i]] = &val
		}
	}
	return m
}

func newTestNormalizer() (*Normalizer, *cache.Store, *metrics.Metrics) {
	m := metrics.New()
	store := cache.NewStore(1000, m)
	store.Users.Set(2, cache.User{ID: 2, Username: "alice", Name: "Alice", UserType: 0})
	store.Users.Set(9, cache.User{ID: 9, Username: "ci-bot", Name: "CI Bot", UserType: 6})
	store.Namespaces.Set(10, cache.Namespace{ID: 10, Path: "acme", Type: "Group", FullPath: "acme"})
	store.Namespaces.Set(11, cache.Namespace{ID: 11, Path: "platform", Type: "Group", ParentID: 10, FullPath: "acme/platform"})
	store.Projects.Set(14, cache.Project{ID: 14, NamespaceID: 11, Path: "api", FullPath: "acme/platform/api"})
	store.Projects.Set(15, cache.Project{ID: 15, NamespaceID: 11, Path: "infra", FullPath: "acme/platform/infra"})
	store.Labels.Set(7, cache.Label{ID: 7, Title: "bug", Color: "#ff0000"})
	store.Environments.Set(3, cache.Environment{ID: 3, ProjectID: 14, Name: "production", ExternalURL: "https://api.example.com", Tier: 0})

	emitCfg := config.Defaults().Emit
	emitCfg.MaxNoteBodyBytes = 20
	norm := New("https://gitlab.example.com", "gitlab", emitCfg, store, m)
	return norm, store, m
}

func TestDomain1GitPushAndTags(t *testing.T) {
	norm, _, _ := newTestNormalizer()
	now := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)

	tx := pgcdc.Transaction{
		Xid:        100,
		FinalLSN:   pglogrepl.LSN(0x4A2B1C80),
		CommitTime: now,
		Changes: []pgcdc.RowChange{
			{
				Table: "events",
				Op:    pgcdc.OpInsert,
				Columns: cols(
					"id", "501", "project_id", "14", "author_id", "2", "action", "5",
					"created_at", "2026-12-11 13:00:00+00",
				),
			},
			{
				Table: "push_event_payloads",
				Op:    pgcdc.OpInsert,
				Columns: cols(
					"event_id", "501", "commit_count", "2", "action", "0", "ref_type", "0",
					"commit_from", `\x00000000`, "commit_to", `\xdeadbeef`,
					"ref", "feat/stream", "commit_title", "add stream",
				),
			},
			{
				Table: "events",
				Op:    pgcdc.OpInsert,
				Columns: cols("id", "502", "project_id", "14", "author_id", "2", "action", "5"),
			},
			{
				Table: "push_event_payloads",
				Op:    pgcdc.OpInsert,
				Columns: cols(
					"event_id", "502", "action", "1", "ref_type", "0",
					"commit_from", `\xdeadbeef`, "ref", "feat/old",
				),
			},
			{
				Table: "events",
				Op:    pgcdc.OpInsert,
				Columns: cols("id", "503", "project_id", "14", "author_id", "2", "action", "5"),
			},
			{
				Table: "push_event_payloads",
				Op:    pgcdc.OpInsert,
				Columns: cols(
					"event_id", "503", "action", "0", "ref_type", "1",
					"commit_to", `\xcafebabe`, "ref", "v1.0.0", "commit_title", "release v1.0.0",
				),
			},
		},
	}

	evs := norm.NormalizeTx(tx)
	if len(evs) != 3 {
		t.Fatalf("expected 3 git events, got %d", len(evs))
	}
	if evs[0].NATSSubject != "gitlab.acme.platform.api.git.push" {
		t.Errorf("got subject %q", evs[0].NATSSubject)
	}
	if evs[0].Data["after_sha"] != "deadbeef" || evs[0].Data["created"] != true {
		t.Errorf("unexpected push payload: %+v", evs[0].Data)
	}
	if evs[1].NATSSubject != "gitlab.acme.platform.api.git.branch_deleted" {
		t.Errorf("got subject %q", evs[1].NATSSubject)
	}
	if evs[2].NATSSubject != "gitlab.acme.platform.api.git.tag" {
		t.Errorf("got subject %q", evs[2].NATSSubject)
	}
}

func TestDomain2MergeRequestLifecycleAndJoins(t *testing.T) {
	norm, store, _ := newTestNormalizer()
	store.Issues.Set(900, cache.IssueState{ID: 900, IID: 812, ProjectID: 14, Title: "stale scan"})

	// 1. MR opened with initial diff + diff_files + closing issue in same tx
	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1000),
		Changes: []pgcdc.RowChange{
			{
				Table: "merge_requests", Op: pgcdc.OpInsert,
				Columns: cols(
					"id", "1419", "iid", "21", "target_project_id", "14", "author_id", "2",
					"title", "fix: widen stale scan", "source_branch", "fix/stale", "target_branch", "main",
					"draft", "true", "squash", "true", "state_id", "1",
				),
			},
			{
				Table: "merge_request_diffs", Op: pgcdc.OpInsert,
				Columns: cols("id", "3001", "merge_request_id", "1419", "diff_type", "1", "commits_count", "1", "files_count", "1"),
			},
			{
				Table: "merge_request_diff_files", Op: pgcdc.OpInsert,
				Columns: cols(
					"merge_request_diff_id", "3001", "relative_order", "0", "project_id", "14",
					"new_path", "alerts/scan-stale.yaml", "old_path", "alerts/scan-stale.yaml",
					"new_file", "false", "deleted_file", "false", "renamed_file", "false",
				),
			},
			{
				Table: "merge_requests_closing_issues", Op: pgcdc.OpInsert,
				Columns: cols("id", "1", "merge_request_id", "1419", "issue_id", "900"),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.opened" {
		t.Fatalf("expected 1 mr.opened event, got %d (%+v)", len(evs), evs)
	}
	if _, ok := evs[0].Data["changed_paths"]; !ok {
		t.Errorf("expected changed_paths on mr.opened")
	}
	closes, _ := evs[0].Data["closes_issues"].([]int64)
	if len(closes) != 1 || closes[0] != 812 {
		t.Errorf("expected closes_issues=[812], got %v", evs[0].Data["closes_issues"])
	}

	// 2. Unchanged MR updated_at churn -> dropped
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1010),
		Changes: []pgcdc.RowChange{
			{
				Table: "merge_requests", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1419", "target_project_id", "14", "draft", "true", "updated_at", "2026-12-11 13:01:00+00"),
			},
		},
	})
	if len(evs) != 0 {
		t.Fatalf("expected unchanged MR update to be dropped, got %d", len(evs))
	}

	// 3. Draft -> Ready flip
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1020),
		Changes: []pgcdc.RowChange{
			{
				Table: "merge_requests", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1419", "target_project_id", "14", "draft", "false", "updated_by_id", "2"),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.ready" {
		t.Fatalf("expected mr.ready, got %+v", evs)
	}

	// 4. Subsequent diff push -> mr.synchronized
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1030),
		Changes: []pgcdc.RowChange{
			{
				Table: "merge_request_diffs", Op: pgcdc.OpInsert,
				Columns: cols(
					"id", "3002", "merge_request_id", "1419", "diff_type", "1",
					"head_commit_sha", "abc123", "base_commit_sha", "000111", "commits_count", "2", "files_count", "1",
				),
			},
			{
				Table: "merge_request_diff_files", Op: pgcdc.OpInsert,
				Columns: cols("merge_request_diff_id", "3002", "relative_order", "0", "new_path", "README.md"),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.synchronized" {
		t.Fatalf("expected mr.synchronized, got %+v", evs)
	}

	// 5. Approval INSERT + DELETE (with only id under REPLICA IDENTITY DEFAULT!)
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1040),
		Changes: []pgcdc.RowChange{
			{
				Table: "approvals", Op: pgcdc.OpInsert,
				Columns: cols("id", "77", "merge_request_id", "1419", "user_id", "2", "project_id", "14", "patch_id_sha", `\xabcd`),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.approved" {
		t.Fatalf("expected mr.approved, got %+v", evs)
	}
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1050),
		Changes: []pgcdc.RowChange{
			{Table: "approvals", Op: pgcdc.OpDelete, Columns: cols("id", "77")},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.unapproved" {
		t.Fatalf("expected mr.unapproved from cache on DELETE, got %+v", evs)
	}

	// 6. Reviewer assigned + changes requested + label added
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1060),
		Changes: []pgcdc.RowChange{
			{Table: "merge_request_reviewers", Op: pgcdc.OpInsert, Columns: cols("id", "88", "merge_request_id", "1419", "user_id", "9", "state", "0")},
			{Table: "merge_request_reviewers", Op: pgcdc.OpUpdate, Columns: cols("id", "88", "merge_request_id", "1419", "user_id", "9", "state", "2")},
			{Table: "resource_label_events", Op: pgcdc.OpInsert, Columns: cols("id", "91", "action", "1", "merge_request_id", "1419", "label_id", "7", "user_id", "2")},
		},
	})
	if len(evs) != 3 {
		t.Fatalf("expected 3 events, got %d", len(evs))
	}
	if evs[0].NATSSubject != "gitlab.acme.platform.api.mr.reviewer_assigned" ||
		evs[1].NATSSubject != "gitlab.acme.platform.api.mr.changes_requested" ||
		evs[2].NATSSubject != "gitlab.acme.platform.api.mr.labeled" {
		t.Fatalf("unexpected subjects: %q, %q, %q", evs[0].NATSSubject, evs[1].NATSSubject, evs[2].NATSSubject)
	}
	if !evs[1].IsBot {
		t.Errorf("expected bot reviewer to set IsBot=true")
	}

	// 7. Merged via resource_state_events joined with merge_request_metrics
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(1070),
		Changes: []pgcdc.RowChange{
			{
				Table: "merge_requests", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1419", "target_project_id", "14", "draft", "false", "merge_commit_sha", "9e4a1f"),
			},
			{
				Table: "merge_request_metrics", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1", "merge_request_id", "1419", "added_lines", "4", "removed_lines", "2", "commits_count", "2"),
			},
			{
				Table: "resource_state_events", Op: pgcdc.OpInsert,
				Columns: cols("id", "500", "user_id", "2", "merge_request_id", "1419", "state", "3"),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.mr.merged" {
		t.Fatalf("expected mr.merged, got %+v", evs)
	}
	if evs[0].Data["merge_commit_sha"] != "9e4a1f" || evs[0].Data["added_lines"] != int64(4) {
		t.Errorf("unexpected merged enrichment: %+v", evs[0].Data)
	}
}

func TestDomain3IssuesNotesAndMentions(t *testing.T) {
	norm, _, _ := newTestNormalizer()

	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(2000),
		Changes: []pgcdc.RowChange{
			{
				Table: "issues", Op: pgcdc.OpInsert,
				Columns: cols("id", "10", "iid", "42", "project_id", "14", "author_id", "2", "title", "DB lag", "confidential", "true", "work_item_type_id", "1"),
			},
			{
				Table: "notes", Op: pgcdc.OpInsert,
				Columns: cols(
					"id", "300", "project_id", "14", "author_id", "2", "noteable_type", "Issue", "noteable_id", "10",
					"discussion_id", "disc-1", "system", "false", "note", "Hello @alice @ci-bot this is a very long comment body",
				),
			},
			{
				Table: "system_note_metadata", Op: pgcdc.OpInsert,
				Columns: cols("id", "1", "note_id", "300", "action", "mention"),
			},
			{
				Table: "issue_user_mentions", Op: pgcdc.OpInsert,
				Columns: cols("id", "1", "issue_id", "10", "note_id", "300", "mentioned_users_ids", "{2,9}", "mentioned_groups_ids", "{11}"),
			},
		},
	})
	if len(evs) != 2 {
		t.Fatalf("expected 2 events (issue.opened + note.created), got %d", len(evs))
	}
	if evs[0].NATSSubject != "gitlab.acme.platform.api.issue.opened" {
		t.Errorf("got %q", evs[0].NATSSubject)
	}
	if evs[1].NATSSubject != "gitlab.acme.platform.api.note.created" {
		t.Errorf("got %q", evs[1].NATSSubject)
	}
	preview := evs[1].Data["body_preview"].(string)
	if len(preview) > 20 {
		t.Errorf("expected body_preview truncated <= 20 bytes, got %d (%q)", len(preview), preview)
	}
	mentions := evs[1].Data["mentions"].([]string)
	if len(mentions) != 3 || mentions[0] != "@alice" || mentions[1] != "@ci-bot" || mentions[2] != "@acme/platform" {
		t.Errorf("unexpected mentions: %v", mentions)
	}

	// Resolve note transition
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(2010),
		Changes: []pgcdc.RowChange{
			{
				Table: "notes", Op: pgcdc.OpUpdate,
				Columns: cols("id", "300", "project_id", "14", "resolved_at", "2026-12-11 13:05:00+00", "resolved_by_id", "2"),
			},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.note.resolved" {
		t.Fatalf("expected note.resolved, got %+v", evs)
	}
}

func TestDomain4CIPipelinesRefsJobsTestsDeployments(t *testing.T) {
	norm, _, _ := newTestNormalizer()

	// Non-terminal pipeline status dropped; terminal failed emitted; duplicate failed dropped.
	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(3000),
		Changes: []pgcdc.RowChange{
			{Table: "p_ci_pipelines", Op: pgcdc.OpInsert, Columns: cols("id", "50", "project_id", "14", "status", "running", "ref", "main", "sha", "aaa")},
			{Table: "p_ci_pipelines", Op: pgcdc.OpUpdate, Columns: cols("id", "50", "project_id", "14", "status", "failed", "ref", "main", "sha", "aaa", "duration", "45")},
			{Table: "p_ci_pipelines", Op: pgcdc.OpUpdate, Columns: cols("id", "50", "project_id", "14", "status", "failed", "ref", "main", "sha", "aaa")},
		},
	})
	if len(evs) != 1 || evs[0].NATSSubject != "gitlab.acme.platform.api.pipeline.failed" {
		t.Fatalf("expected single pipeline.failed, got %+v", evs)
	}

	// ci_refs broken -> recovered
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(3010),
		Changes: []pgcdc.RowChange{
			{Table: "ci_refs", Op: pgcdc.OpInsert, Columns: cols("id", "1", "project_id", "14", "status", "1", "ref_path", "refs/heads/main")},
			{Table: "ci_refs", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "14", "status", "4", "ref_path", "refs/heads/main")},
			{Table: "ci_refs", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "14", "status", "3", "ref_path", "refs/heads/main")},
		},
	})
	if len(evs) != 2 || evs[0].NATSSubject != "gitlab.acme.platform.api.ref.broken" || evs[1].NATSSubject != "gitlab.acme.platform.api.ref.recovered" {
		t.Fatalf("expected ref.broken + ref.recovered, got %+v", evs)
	}

	// Job failed + unit test failure + deployment success
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(3020),
		Changes: []pgcdc.RowChange{
			{
				Table: "p_ci_builds", Op: pgcdc.OpUpdate,
				Columns: cols(
					"id", "600", "project_id", "14", "commit_id", "50", "name", "unit-test", "status", "failed",
					"exit_code", "1", "queued_at", "2026-12-11 13:00:00+00", "started_at", "2026-12-11 13:00:05+00", "finished_at", "2026-12-11 13:00:35+00",
				),
			},
			{
				Table: "ci_unit_tests", Op: pgcdc.OpInsert,
				Columns: cols("id", "9", "project_id", "14", "suite_name", "pkg/auth", "name", "TestLogin", "key_hash", "h1"),
			},
			{
				Table: "ci_unit_test_failures", Op: pgcdc.OpInsert,
				Columns: cols("id", "10", "project_id", "14", "unit_test_id", "9", "build_id", "600", "failed_at", "2026-12-11 13:00:35+00"),
			},
			{
				Table: "deployments", Op: pgcdc.OpInsert,
				Columns: cols("id", "70", "iid", "5", "project_id", "14", "environment_id", "3", "status", "1", "ref", "main", "sha", "aaa"),
			},
			{
				Table: "deployments", Op: pgcdc.OpUpdate,
				Columns: cols("id", "70", "iid", "5", "project_id", "14", "environment_id", "3", "status", "2", "ref", "main", "sha", "aaa"),
			},
		},
	})
	if len(evs) != 3 {
		t.Fatalf("expected 3 events (job.failed, test.failed, deployment.success), got %d", len(evs))
	}
	if evs[0].Data["queue_wait_sec"] != float64(5) || evs[0].Data["duration_sec"] != float64(30) {
		t.Errorf("unexpected job timing: %+v", evs[0].Data)
	}
	if evs[1].NATSSubject != "gitlab.acme.platform.api.test.failed" || evs[1].Data["test_name"] != "TestLogin" {
		t.Errorf("unexpected test failure event: %+v", evs[1])
	}
	if evs[2].NATSSubject != "gitlab.acme.platform.api.deployment.success" || evs[2].Data["environment"] != "production" {
		t.Errorf("unexpected deployment event: %+v", evs[2])
	}

	// Post-completion UPDATE on the same terminal job (e.g. updated_at/processed touch) must not re-emit.
	dupJobEvs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(3030),
		Changes: []pgcdc.RowChange{
			{
				Table: "p_ci_builds", Op: pgcdc.OpUpdate,
				Columns: cols(
					"id", "600", "project_id", "14", "commit_id", "50", "name", "unit-test", "status", "failed",
					"exit_code", "1", "queued_at", "2026-12-11 13:00:00+00", "started_at", "2026-12-11 13:00:05+00", "finished_at", "2026-12-11 13:00:35+00",
				),
			},
		},
	})
	if len(dupJobEvs) != 0 {
		t.Fatalf("expected duplicate terminal p_ci_builds UPDATE to be dropped, got %d events: %+v", len(dupJobEvs), dupJobEvs)
	}
}

func TestDomain5TerraformPackagesReleasesMirrorsKAS(t *testing.T) {
	norm, _, _ := newTestNormalizer()

	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(4000),
		Changes: []pgcdc.RowChange{
			{Table: "terraform_states", Op: pgcdc.OpInsert, Columns: cols("id", "1", "project_id", "15", "name", "prod", "lock_xid", "<NULL>")},
			{Table: "terraform_states", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "15", "name", "prod", "lock_xid", "lock-abc", "locked_by_user_id", "2")},
			{Table: "terraform_state_versions", Op: pgcdc.OpInsert, Columns: cols("id", "2", "terraform_state_id", "1", "project_id", "15", "created_by_user_id", "2", "version", "42", "ci_build_id", "600", "is_encrypted", "true")},
			{Table: "terraform_states", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "15", "name", "prod", "lock_xid", "<NULL>")},
			{Table: "packages_packages", Op: pgcdc.OpInsert, Columns: cols("id", "10", "project_id", "14", "creator_id", "2", "name", "api-chart", "version", "1.0.0", "package_type", "11", "status", "0")},
			{Table: "packages_package_files", Op: pgcdc.OpInsert, Columns: cols("id", "11", "package_id", "10", "file_name", "api-chart-1.0.0.tgz", "size", "2048", "file_sha256", `\x1234`)},
			{Table: "packages_helm_file_metadata", Op: pgcdc.OpInsert, Columns: cols("package_file_id", "11", "channel", "stable", "metadata", `{"name":"api-chart"}`)},
			{Table: "releases", Op: pgcdc.OpInsert, Columns: cols("id", "20", "project_id", "14", "author_id", "2", "tag", "v1.0.0", "name", "Release 1.0", "sha", "abc")},
			{Table: "remote_mirrors", Op: pgcdc.OpInsert, Columns: cols("id", "30", "project_id", "14", "remote_name", "github", "update_status", "started")},
			{Table: "remote_mirrors", Op: pgcdc.OpUpdate, Columns: cols("id", "30", "project_id", "14", "remote_name", "github", "update_status", "failed", "last_error", "auth rejected")},
			{Table: "agent_activity_events", Op: pgcdc.OpInsert, Columns: cols("id", "40", "agent_id", "5", "user_id", "2", "project_id", "15", "kind", "1", "level", "0", "detail", "sync ok")},
		},
	})

	wantSubjects := []string{
		"gitlab.acme.platform.infra.terraform.state_locked",
		"gitlab.acme.platform.infra.terraform.state_applied",
		"gitlab.acme.platform.infra.terraform.state_unlocked",
		"gitlab.acme.platform.api.helm.published",
		"gitlab.acme.platform.api.release.created",
		"gitlab.acme.platform.api.mirror.failed",
		"gitlab.acme.platform.infra.kas.event",
	}
	if len(evs) != len(wantSubjects) {
		t.Fatalf("expected %d events, got %d", len(wantSubjects), len(evs))
	}
	for i, want := range wantSubjects {
		if evs[i].NATSSubject != want {
			t.Errorf("event[%d] subject = %q, want %q", i, evs[i].NATSSubject, want)
		}
	}
}

func TestDomain6SecurityAndAdminAndNoSecretLeakage(t *testing.T) {
	norm, _, _ := newTestNormalizer()

	// Even if a malicious/buggy upstream ever injected secret columns into RowChange,
	// our normalizer must never copy them into emitted CloudEvents JSON!
	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(5000),
		Changes: []pgcdc.RowChange{
			{
				Table: "personal_access_tokens", Op: pgcdc.OpInsert,
				Columns: cols("id", "1", "user_id", "2", "name", "deploy", "scopes", "---\n- api\n- sudo\n", "revoked", "false", "token_digest", "LEAK_PAT_DIGEST"),
			},
			{
				Table: "personal_access_tokens", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1", "user_id", "2", "name", "deploy", "revoked", "false"), // last_used_at churn -> dropped
			},
			{
				Table: "personal_access_token_last_used_ips", Op: pgcdc.OpInsert,
				Columns: cols("id", "2", "personal_access_token_id", "1", "ip_address", "203.0.113.42"),
			},
			{
				Table: "personal_access_tokens", Op: pgcdc.OpUpdate,
				Columns: cols("id", "1", "user_id", "2", "name", "deploy", "revoked", "true"),
			},
			{
				Table: "oauth_access_tokens", Op: pgcdc.OpInsert,
				Columns: cols("id", "3", "resource_owner_id", "2", "application_id", "9", "scopes", "read_user", "token", "LEAK_OAUTH"),
			},
			{
				Table: "authentication_events", Op: pgcdc.OpInsert,
				Columns: cols("id", "4", "user_id", "2", "user_name", "alice", "provider", "openid_connect", "ip_address", "10.0.0.1", "result", "1"),
			},
			{
				Table: "ci_job_token_authorizations", Op: pgcdc.OpInsert,
				Columns: cols("id", "5", "origin_project_id", "14", "accessed_project_id", "15", "job_token_policies", `["read_deployments"]`),
			},
			{
				Table: "gpg_signatures", Op: pgcdc.OpInsert,
				Columns: cols("id", "6", "project_id", "14", "commit_sha", `\xdeadbeef`, "verification_status", "1", "committer_email", "alice@example.com"),
			},
			{
				Table: "keys", Op: pgcdc.OpInsert,
				Columns: cols("id", "7", "user_id", "2", "title", "laptop", "type", "Key", "usage_type", "0", "fingerprint_sha256", `\x1122`, "key", "LEAK_SSH_KEY"),
			},
			{
				Table: "cluster_agent_tokens", Op: pgcdc.OpInsert,
				Columns: cols("id", "8", "agent_id", "1", "project_id", "15", "created_by_user_id", "2", "name", "prod", "status", "0", "token_encrypted", "LEAK_KAS_TOKEN"),
			},
			{
				Table: "members", Op: pgcdc.OpInsert,
				Columns: cols("id", "9", "source_type", "Namespace", "source_id", "11", "user_id", "2", "created_by_id", "2", "access_level", "40"),
			},
			{
				Table: "protected_branches", Op: pgcdc.OpInsert,
				Columns: cols("id", "10", "project_id", "14", "name", "main", "allow_force_push", "false", "code_owner_approval_required", "true"),
			},
			{
				Table: "ci_variables", Op: pgcdc.OpInsert,
				Columns: cols("id", "11", "project_id", "14", "key", "DEPLOY_KEY", "environment_scope", "prod", "protected", "true", "masked", "true", "encrypted_value", "LEAK_CI_VAR"),
			},
			{
				Table: "web_hooks", Op: pgcdc.OpInsert,
				Columns: cols("id", "12", "project_id", "14", "type", "ProjectHook", "name", "ci", "push_events", "true", "encrypted_token", "LEAK_HOOK_TOKEN", "encrypted_url", "LEAK_HOOK_URL"),
			},
			{
				Table: "instance_type_ci_runners", Op: pgcdc.OpInsert,
				Columns: cols("id", "13", "creator_id", "2", "name", "runner-01", "active", "true", "locked", "false", "token_encrypted", "LEAK_RUNNER_TOKEN"),
			},
			{
				Table: "audit_events", Op: pgcdc.OpInsert,
				Columns: cols("id", "14", "author_id", "2", "entity_id", "14", "entity_type", "Project", "details", "custom_message: test"),
			},
		},
	})

	wantSubjects := []string{
		"gitlab.security.pat.created",
		"gitlab.security.pat.new_ip",
		"gitlab.security.pat.revoked",
		"gitlab.security.oauth_token.created",
		"gitlab.security.auth.success",
		"gitlab.security.job_token.cross_project",
		"gitlab.security.commit.signature",
		"gitlab.security.key.created",
		"gitlab.security.kas_token.created",
		"gitlab.admin.member.added",
		"gitlab.admin.protection.created",
		"gitlab.admin.ci_variable.created",
		"gitlab.admin.web_hook.created",
		"gitlab.admin.runner.registered",
		"gitlab.admin.audit.recorded",
	}

	if len(evs) != len(wantSubjects) {
		t.Fatalf("expected %d security/admin events, got %d", len(wantSubjects), len(evs))
	}

	rawAll, err := json.Marshal(evs)
	if err != nil {
		t.Fatalf("marshal events: %v", err)
	}
	body := string(rawAll)
	for _, secret := range []string{
		"LEAK_PAT_DIGEST", "LEAK_OAUTH", "LEAK_SSH_KEY", "LEAK_KAS_TOKEN",
		"LEAK_CI_VAR", "LEAK_HOOK_TOKEN", "LEAK_HOOK_URL", "LEAK_RUNNER_TOKEN",
	} {
		if strings.Contains(body, secret) {
			t.Fatalf("SECURITY VIOLATION: secret value %q leaked into emitted CloudEvents JSON", secret)
		}
	}

	for i, want := range wantSubjects {
		if evs[i].NATSSubject != want {
			t.Errorf("event[%d] subject = %q, want %q", i, evs[i].NATSSubject, want)
		}
	}

	// Verify slot_reset operational event builder
	resetEv := norm.BuildSlotResetEvent("gitlab_stream", "wal_status=lost", time.Now().UTC())
	if resetEv.NATSSubject != "gitlab.admin.stream.slot_reset" {
		t.Errorf("unexpected slot_reset subject: %q", resetEv.NATSSubject)
	}
}

func TestCrashRestartBootstrapReplaySemantics(t *testing.T) {
	norm, store, _ := newTestNormalizer()

	// Simulate BootstrapCache reading post-crash state at snapshot LSN 5000.
	store.Pipelines.SetBootstrapped(50, cache.PipelineState{ID: 50, ProjectID: 14, Status: "failed", Ref: "main", SHA: "aaa"})
	store.Pipelines.SetBootstrapped(51, cache.PipelineState{ID: 51, ProjectID: 14, Status: "success", Ref: "main", SHA: "bbb"})
	store.CIRefs.SetBootstrapped(1, cache.CIRefState{ID: 1, ProjectID: 14, Status: 4, RefPath: "refs/heads/main"})          // broken
	store.CIRefs.SetBootstrapped(2, cache.CIRefState{ID: 2, ProjectID: 14, Status: 3, RefPath: "refs/heads/release"})       // fixed
	store.CIRefs.SetBootstrapped(3, cache.CIRefState{ID: 3, ProjectID: 14, Status: 5, RefPath: "refs/heads/still-broken"})  // still_failing (must stay quiet)
	store.Deployments.SetBootstrapped(70, cache.DeploymentState{ID: 70, ProjectID: 14, EnvironmentID: 3, Status: 2, Ref: "main", SHA: "aaa"})
	store.TerraformStates.SetBootstrapped(1, cache.TerraformState{ID: 1, ProjectID: 15, Name: "prod", LockXID: "lock-123"})
	store.PATs.SetBootstrapped(9, cache.PATState{ID: 9, UserID: 2, Name: "deploy", Revoked: true})
	store.SetBootstrapLSN(5000)

	// 1. WAL replay at FinalLSN 4500 <= 5000 must emit all post-crash transitions despite matching bootstrap state.
	evs := norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(4500),
		Changes: []pgcdc.RowChange{
			{Table: "p_ci_pipelines", Op: pgcdc.OpUpdate, Columns: cols("id", "50", "project_id", "14", "status", "failed", "ref", "main", "sha", "aaa")},
			{Table: "ci_refs", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "14", "status", "4", "ref_path", "refs/heads/main")},
			{Table: "ci_refs", Op: pgcdc.OpUpdate, Columns: cols("id", "2", "project_id", "14", "status", "3", "ref_path", "refs/heads/release")},
			{Table: "ci_refs", Op: pgcdc.OpUpdate, Columns: cols("id", "3", "project_id", "14", "status", "5", "ref_path", "refs/heads/still-broken")},
			{Table: "deployments", Op: pgcdc.OpUpdate, Columns: cols("id", "70", "iid", "5", "project_id", "14", "environment_id", "3", "status", "2", "ref", "main", "sha", "aaa")},
			{Table: "terraform_states", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "project_id", "15", "name", "prod", "lock_xid", "lock-123")},
			{Table: "personal_access_tokens", Op: pgcdc.OpUpdate, Columns: cols("id", "9", "user_id", "2", "name", "deploy", "revoked", "true")},
		},
	})

	wantSubjects := []string{
		"gitlab.acme.platform.api.pipeline.failed",
		"gitlab.acme.platform.api.ref.broken",
		"gitlab.acme.platform.api.ref.recovered",
		"gitlab.acme.platform.api.deployment.success",
		"gitlab.acme.platform.infra.terraform.state_locked",
		"gitlab.security.pat.revoked",
	}
	if len(evs) != len(wantSubjects) {
		t.Fatalf("expected %d replayed transition events, got %d (%+v)", len(wantSubjects), len(evs), evs)
	}
	for i, want := range wantSubjects {
		if evs[i].NATSSubject != want {
			t.Errorf("replay event[%d] subject = %q, want %q", i, evs[i].NATSSubject, want)
		}
	}

	// 2. Subsequent churn on pipeline 50 STILL inside replay window (4600 <= 5000) must be dropped
	// because pipeline 50 is now WAL-observed (fromBootstrap == false).
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(4600),
		Changes: []pgcdc.RowChange{
			{Table: "p_ci_pipelines", Op: pgcdc.OpUpdate, Columns: cols("id", "50", "project_id", "14", "status", "failed", "ref", "main", "sha", "aaa")},
		},
	})
	if len(evs) != 0 {
		t.Fatalf("expected second churn update on already-replayed pipeline 50 to be dropped, got %d", len(evs))
	}

	// 3. Once WAL advances past bootstrapLSN (5500 > 5000), untouched bootstrapped pipeline 51
	// with unchanged status 'success' must be dropped as unchanged_state.
	evs = norm.NormalizeTx(pgcdc.Transaction{
		FinalLSN: pglogrepl.LSN(5500),
		Changes: []pgcdc.RowChange{
			{Table: "p_ci_pipelines", Op: pgcdc.OpUpdate, Columns: cols("id", "51", "project_id", "14", "status", "success", "ref", "main", "sha", "bbb")},
		},
	})
	if len(evs) != 0 {
		t.Fatalf("expected post-bootstrap churn on pipeline 51 to be dropped, got %d", len(evs))
	}
}

func TestProjectPathChanges(t *testing.T) {
	norm, store, _ := newTestNormalizer()
	route := func(sourceType, id, path string) pgcdc.RowChange {
		return pgcdc.RowChange{Table: "routes", Op: pgcdc.OpUpdate, Columns: cols("id", "1", "source_type", sourceType, "source_id", id, "path", path)}
	}
	normalize := func(lsn uint64, changes ...pgcdc.RowChange) []string {
		t.Helper()
		var got []string
		for _, ev := range norm.NormalizeTx(pgcdc.Transaction{FinalLSN: pglogrepl.LSN(lsn), Changes: changes}) {
			if ev.NATSSubject != "gitlab.admin.project.updated" {
				t.Fatalf("unexpected subject %q", ev.NATSSubject)
			}
			got = append(got, ev.Data["previous_path"].(string)+" -> "+ev.Data["path"].(string))
		}
		return got
	}
	expect := func(what string, got []string, want ...string) {
		t.Helper()
		if strings.Join(got, "; ") != strings.Join(want, "; ") {
			t.Fatalf("%s: got %v, want %v", what, got, want)
		}
	}

	rename := pgcdc.RowChange{Table: "projects", Op: pgcdc.OpUpdate, Columns: cols("id", "14", "namespace_id", "11", "path", "gateway", "visibility_level", "0", "archived", "f")}
	expect("rename", normalize(100, rename, route("Project", "14", "acme/platform/gateway")),
		"acme/platform/api -> acme/platform/gateway")
	expect("same path again", normalize(101, route("Project", "14", "acme/platform/gateway")))

	// Renaming a group rewrites the routes below it, and no row in `projects`.
	expect("group rename", normalize(102,
		route("Namespace", "11", "acme/core"),
		route("Project", "14", "acme/core/gateway"),
		route("Project", "15", "acme/core/infra")),
		"acme/platform/gateway -> acme/core/gateway", "acme/platform/infra -> acme/core/infra")

	// A project seen for the first time is told of by its `created` event.
	expect("unknown project", normalize(103, route("Project", "99", "acme/new")))

	// After a crash the snapshot may hold the new path already. The change is told all the same.
	store.Projects.SetBootstrapped(14, cache.Project{ID: 14, NamespaceID: 11, Path: "edge", FullPath: "acme/core/edge"})
	store.SetBootstrapLSN(5000)
	expect("replay", normalize(4500, route("Project", "14", "acme/core/edge")), "acme/core/edge -> acme/core/edge")
}

func TestMergeRequestEdited(t *testing.T) {
	norm, store, _ := newTestNormalizer()
	store.MergeRequests.Set(5, cache.MRState{ID: 5, IID: 3, ProjectID: 14, Title: "one", SourceBranch: "topic", TargetBranch: "main"})
	store.MergeRequests.Set(6, cache.MRState{ID: 6, DiffCount: 1})
	update := func(id, title, target, draft string) []string {
		var got []string
		for _, ev := range norm.NormalizeTx(pgcdc.Transaction{FinalLSN: 100, Changes: []pgcdc.RowChange{
			{Table: "merge_requests", Op: pgcdc.OpUpdate, Columns: cols("id", id, "iid", "3", "target_project_id", "14", "title", title, "source_branch", "topic", "target_branch", target, "draft", draft)},
		}}) {
			got = append(got, ev.Type)
		}
		return got
	}
	for _, tc := range []struct{ name, id, title, target, draft, want string }{
		{"churn", "5", "one", "main", "f", ""},
		{"title", "5", "two", "main", "f", "gitlab.mr.edited.v1"},
		{"target", "5", "two", "release", "f", "gitlab.mr.edited.v1"},
		{"again", "5", "two", "release", "f", ""},
		{"draft renames too", "5", "Draft: two", "release", "t", "gitlab.mr.drafted.v1"},
		{"known only from a diff", "6", "three", "main", "f", ""},
	} {
		if got := strings.Join(update(tc.id, tc.title, tc.target, tc.draft), ","); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
