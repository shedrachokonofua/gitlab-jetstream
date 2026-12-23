package normalize

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/config"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
)

// Normalizer converts committed PostgreSQL transactions into canonical CloudEvents 1.0 envelopes.
type Normalizer struct {
	externalURL string
	prefix      string
	emit        config.EmitConfig
	cache       *cache.Store
	metrics     *metrics.Metrics
	internalSeq atomic.Int64
}

// New creates a Normalizer backed by the given metadata/transition cache.
func New(externalURL, subjectPrefix string, emitCfg config.EmitConfig, store *cache.Store, m *metrics.Metrics) *Normalizer {
	return &Normalizer{
		externalURL: strings.TrimRight(externalURL, "/"),
		prefix:      event.SanitizeToken(subjectPrefix),
		emit:        emitCfg,
		cache:       store,
		metrics:     m,
	}
}

// txContext holds intra-transaction join indexes built before domain normalization.
type txContext struct {
	tx              pgcdc.Transaction
	seq             int
	inReplay        bool                        // true when tx.FinalLSN <= cache.BootstrapLSN()
	pushEvents      map[int64]pgcdc.RowChange   // events.id -> row (action=5)
	mrDiffFiles     map[int64][]pgcdc.RowChange // merge_request_diff_id -> files
	mrDiffsByMR     map[int64][]pgcdc.RowChange // merge_request_id -> diffs
	mrMetricsByMR   map[int64]pgcdc.RowChange   // merge_request_id -> metrics
	mrClosingIssues map[int64][]int64           // merge_request_id -> issue_ids
	sysNoteMeta     map[int64]pgcdc.RowChange   // note_id -> system_note_metadata
	noteMentions    map[int64][]pgcdc.RowChange // note_id -> *_user_mentions rows
	pkgFilesByPkg   map[int64][]pgcdc.RowChange // package_id -> packages_package_files
	helmByFile      map[int64]pgcdc.RowChange   // package_file_id -> packages_helm_file_metadata
	protPushLevels  map[int64][]pgcdc.RowChange // protected_branch_id -> push access levels
	protMergeLevels map[int64][]pgcdc.RowChange // protected_branch_id -> merge access levels
	emittedMRDiffs  map[int64]bool              // tracks diffs already emitted via mr.opened
	movedFrom       map[int64]string            // project ID -> full path before this transaction
}

// isFutureBootstrap reports whether a cached entry originated from a bootstrap snapshot
// taken at or after this transaction's FinalLSN. During that crash-recovery replay window,
// the cached entry may already reflect the post-transition state of this transaction, so
// handlers must not suppress a replayed state change as "unchanged_state".
func (tc *txContext) isFutureBootstrap(fromBootstrap bool) bool {
	return tc.inReplay && fromBootstrap
}

func (n *Normalizer) drop(table, reason string) {
	if n.metrics != nil {
		n.metrics.EventsDroppedTotal.WithLabelValues(table, reason).Inc()
	}
}

func (n *Normalizer) nextID(tc *txContext) string {
	tc.seq++
	return event.PGEventID(tc.tx.FinalLSN.String(), tc.seq)
}

func (n *Normalizer) txTime(tc *txContext, fallback time.Time) time.Time {
	if !fallback.IsZero() {
		return fallback.UTC()
	}
	if !tc.tx.CommitTime.IsZero() {
		return tc.tx.CommitTime.UTC()
	}
	return time.Now().UTC()
}

func (n *Normalizer) projectEntity(kind string, id, iid, projectID int64, urlSuffix string) *event.Entity {
	projPath := n.cache.ResolveProjectPath(projectID)
	groupPath := event.GroupFromProjectPath(projPath)
	ent := &event.Entity{
		Kind:      kind,
		ID:        id,
		IID:       iid,
		ProjectID: projectID,
		Project:   projPath,
		Group:     groupPath,
	}
	if n.externalURL != "" && projPath != "" && !strings.HasPrefix(projPath, "project-") && projPath != "unknown" {
		if urlSuffix != "" {
			ent.URL = fmt.Sprintf("%s/%s/%s", n.externalURL, projPath, strings.TrimLeft(urlSuffix, "/"))
		} else {
			ent.URL = fmt.Sprintf("%s/%s", n.externalURL, projPath)
		}
	}
	return ent
}

// NormalizeTx processes a single committed PG transaction and returns all resulting CloudEvents.
func (n *Normalizer) NormalizeTx(tx pgcdc.Transaction) []event.Envelope {
	bootLSN := n.cache.BootstrapLSN()
	inReplay := bootLSN > 0 && tx.FinalLSN > 0 && uint64(tx.FinalLSN) <= bootLSN

	tc := &txContext{
		tx:              tx,
		inReplay:        inReplay,
		pushEvents:      make(map[int64]pgcdc.RowChange),
		mrDiffFiles:     make(map[int64][]pgcdc.RowChange),
		mrDiffsByMR:     make(map[int64][]pgcdc.RowChange),
		mrMetricsByMR:   make(map[int64]pgcdc.RowChange),
		mrClosingIssues: make(map[int64][]int64),
		sysNoteMeta:     make(map[int64]pgcdc.RowChange),
		noteMentions:    make(map[int64][]pgcdc.RowChange),
		pkgFilesByPkg:   make(map[int64][]pgcdc.RowChange),
		helmByFile:      make(map[int64]pgcdc.RowChange),
		protPushLevels:  make(map[int64][]pgcdc.RowChange),
		protMergeLevels: make(map[int64][]pgcdc.RowChange),
		emittedMRDiffs:  make(map[int64]bool),
		movedFrom:       make(map[int64]string),
	}

	// Pass 1: update metadata lookup caches & index intra-transaction join rows.
	for _, ch := range tx.Changes {
		n.indexAndUpdateMetadata(tc, ch)
	}

	// Pass 2: emit semantic domain events.
	var out []event.Envelope
	for _, ch := range tx.Changes {
		switch ch.Table {
		// Domain 1: Code & Git
		case "push_event_payloads":
			if ev, ok := n.handlePushPayload(tc, ch); ok {
				out = append(out, ev)
			}

		// Domain 2: Merge Requests, Diffs & Reviews
		case "merge_requests":
			if ev, ok := n.handleMergeRequest(tc, ch); ok {
				out = append(out, ev)
			}
		case "merge_request_diffs":
			if ev, ok := n.handleMergeRequestDiff(tc, ch); ok {
				out = append(out, ev)
			}
		case "approvals":
			if ev, ok := n.handleApproval(tc, ch); ok {
				out = append(out, ev)
			}
		case "merge_request_reviewers":
			if ev, ok := n.handleMRReviewer(tc, ch); ok {
				out = append(out, ev)
			}

		// Domain 3: Issues, Discussions & Mentions
		case "issues":
			if ev, ok := n.handleIssue(tc, ch); ok {
				out = append(out, ev)
			}
		case "resource_state_events":
			if ev, ok := n.handleResourceStateEvent(tc, ch); ok {
				out = append(out, ev)
			}
		case "resource_label_events":
			if ev, ok := n.handleResourceLabelEvent(tc, ch); ok {
				out = append(out, ev)
			}
		case "notes":
			if ev, ok := n.handleNote(tc, ch); ok {
				out = append(out, ev)
			}

		// Domain 4: CI/CD Pipelines, Ref Health, Jobs & Test Failures
		case "p_ci_pipelines":
			if ev, ok := n.handlePipeline(tc, ch); ok {
				out = append(out, ev)
			}
		case "ci_refs":
			if ev, ok := n.handleCIRef(tc, ch); ok {
				out = append(out, ev)
			}
		case "p_ci_builds":
			if ev, ok := n.handleCIBuild(tc, ch); ok {
				out = append(out, ev)
			}
		case "ci_unit_test_failures":
			if ev, ok := n.handleUnitTestFailure(tc, ch); ok {
				out = append(out, ev)
			}
		case "deployments":
			if ev, ok := n.handleDeployment(tc, ch); ok {
				out = append(out, ev)
			}

		// Domain 5: Terraform, Packages, Releases, Mirrors, KAS
		case "terraform_state_versions":
			if ev, ok := n.handleTerraformVersion(tc, ch); ok {
				out = append(out, ev)
			}
		case "terraform_states":
			if ev, ok := n.handleTerraformState(tc, ch); ok {
				out = append(out, ev)
			}
		case "packages_packages":
			if ev, ok := n.handlePackage(tc, ch); ok {
				out = append(out, ev)
			}
		case "packages_helm_file_metadata":
			if ev, ok := n.handleHelmMetadata(tc, ch); ok {
				out = append(out, ev)
			}
		case "releases":
			if ev, ok := n.handleRelease(tc, ch); ok {
				out = append(out, ev)
			}
		case "remote_mirrors":
			if ev, ok := n.handleRemoteMirror(tc, ch); ok {
				out = append(out, ev)
			}
		case "agent_activity_events":
			if ev, ok := n.handleAgentActivity(tc, ch); ok {
				out = append(out, ev)
			}

		// Domain 6: Security & Admin Audit Stream
		case "personal_access_tokens":
			if ev, ok := n.handlePAT(tc, ch); ok {
				out = append(out, ev)
			}
		case "personal_access_token_last_used_ips":
			if ev, ok := n.handlePATNewIP(tc, ch); ok {
				out = append(out, ev)
			}
		case "oauth_access_tokens":
			if ev, ok := n.handleOAuthToken(tc, ch); ok {
				out = append(out, ev)
			}
		case "authentication_events":
			if ev, ok := n.handleAuthEvent(tc, ch); ok {
				out = append(out, ev)
			}
		case "ci_job_token_authorizations":
			if ev, ok := n.handleJobTokenAuth(tc, ch); ok {
				out = append(out, ev)
			}
		case "gpg_signatures":
			if ev, ok := n.handleGPGSignature(tc, ch); ok {
				out = append(out, ev)
			}
		case "keys":
			if ev, ok := n.handleKey(tc, ch); ok {
				out = append(out, ev)
			}
		case "cluster_agent_tokens":
			if ev, ok := n.handleClusterAgentToken(tc, ch); ok {
				out = append(out, ev)
			}
		case "members":
			if ev, ok := n.handleMember(tc, ch); ok {
				out = append(out, ev)
			}
		case "protected_branches":
			if ev, ok := n.handleProtectedBranch(tc, ch); ok {
				out = append(out, ev)
			}
		case "protected_branch_push_access_levels", "protected_branch_merge_access_levels":
			if ev, ok := n.handleProtectedBranchAccessLevel(tc, ch); ok {
				out = append(out, ev)
			}
		case "ci_variables":
			if ev, ok := n.handleCIVariable(tc, ch, false); ok {
				out = append(out, ev)
			}
		case "ci_group_variables":
			if ev, ok := n.handleCIVariable(tc, ch, true); ok {
				out = append(out, ev)
			}
		case "web_hooks":
			if ev, ok := n.handleWebHook(tc, ch); ok {
				out = append(out, ev)
			}
		case "project_settings":
			if ev, ok := n.handleProjectSettings(tc, ch); ok {
				out = append(out, ev)
			}
		case "project_ci_cd_settings":
			if ev, ok := n.handleProjectCICDSettings(tc, ch); ok {
				out = append(out, ev)
			}
		case "projects":
			if ev, ok := n.handleProject(tc, ch); ok {
				out = append(out, ev)
			}
		case "routes":
			if ev, ok := n.handleProjectRoute(tc, ch); ok {
				out = append(out, ev)
			}
		case "namespaces":
			if ev, ok := n.handleNamespace(tc, ch); ok {
				out = append(out, ev)
			}
		case "instance_type_ci_runners":
			if ev, ok := n.handleRunner(tc, ch); ok {
				out = append(out, ev)
			}
		case "instance_type_ci_runner_machines":
			if ev, ok := n.handleRunnerMachine(tc, ch); ok {
				out = append(out, ev)
			}
		case "audit_events":
			if ev, ok := n.handleAuditEvent(tc, ch); ok {
				out = append(out, ev)
			}
		}
	}

	return out
}

func (n *Normalizer) indexAndUpdateMetadata(tc *txContext, ch pgcdc.RowChange) {
	switch ch.Table {
	case "users":
		id := ch.Int64("id")
		if id <= 0 {
			return
		}
		if ch.Op == pgcdc.OpDelete {
			n.cache.Users.Delete(id)
			return
		}
		n.cache.Users.Set(id, cache.User{
			ID:       id,
			Username: ch.String("username"),
			Name:     ch.String("name"),
			UserType: ch.Int16("user_type"),
		})

	case "routes":
		if ch.Op == pgcdc.OpDelete {
			return
		}
		sourceType, id, path := ch.String("source_type"), ch.Int64("source_id"), ch.String("path")
		if sourceType == "Project" && ch.Op == pgcdc.OpUpdate {
			old, ok, fromBoot := n.cache.Projects.GetWithOrigin(id)
			if ok && old.FullPath != "" && (old.FullPath != path || tc.isFutureBootstrap(fromBoot)) {
				tc.movedFrom[id] = old.FullPath
			}
		}
		n.cache.ApplyRoute(sourceType, id, path)

	case "labels":
		id := ch.Int64("id")
		if id <= 0 {
			return
		}
		if ch.Op == pgcdc.OpDelete {
			n.cache.Labels.Delete(id)
			return
		}
		n.cache.Labels.Set(id, cache.Label{
			ID:    id,
			Title: ch.String("title"),
			Color: ch.String("color"),
		})

	case "environments":
		id := ch.Int64("id")
		if id <= 0 {
			return
		}
		if ch.Op == pgcdc.OpDelete {
			n.cache.Environments.Delete(id)
			return
		}
		n.cache.Environments.Set(id, cache.Environment{
			ID:          id,
			ProjectID:   ch.Int64("project_id"),
			Name:        ch.String("name"),
			ExternalURL: ch.String("external_url"),
			Tier:        ch.Int16("tier"),
		})

	case "ci_unit_tests":
		id := ch.Int64("id")
		if id <= 0 {
			return
		}
		if ch.Op == pgcdc.OpDelete {
			n.cache.CIUnitTests.Delete(id)
			return
		}
		n.cache.CIUnitTests.Set(id, cache.CIUnitTest{
			ID:        id,
			ProjectID: ch.Int64("project_id"),
			SuiteName: ch.String("suite_name"),
			Name:      ch.String("name"),
			KeyHash:   ch.String("key_hash"),
		})

	case "events":
		// GitLab events.action == 5 is Event::PUSHED
		if ch.Op == pgcdc.OpInsert && ch.Int16("action") == 5 {
			tc.pushEvents[ch.Int64("id")] = ch
		}

	case "merge_request_diffs":
		if ch.Op == pgcdc.OpInsert {
			mrID := ch.Int64("merge_request_id")
			if mrID > 0 {
				tc.mrDiffsByMR[mrID] = append(tc.mrDiffsByMR[mrID], ch)
			}
		}

	case "merge_request_diff_files":
		if ch.Op == pgcdc.OpInsert {
			diffID := ch.Int64("merge_request_diff_id")
			if diffID > 0 {
				tc.mrDiffFiles[diffID] = append(tc.mrDiffFiles[diffID], ch)
			}
		}

	case "merge_request_metrics":
		if ch.Op != pgcdc.OpDelete {
			mrID := ch.Int64("merge_request_id")
			if mrID > 0 {
				tc.mrMetricsByMR[mrID] = ch
				if mr, ok := n.cache.MergeRequests.Get(mrID); ok {
					if v := ch.Int64("added_lines"); v > 0 {
						mr.AddedLines = v
					}
					if v := ch.Int64("removed_lines"); v > 0 {
						mr.RemovedLines = v
					}
					if v := ch.Int64("commits_count"); v > 0 {
						mr.CommitsCount = v
					}
					n.cache.MergeRequests.Set(mrID, mr)
				}
			}
		}

	case "merge_requests_closing_issues":
		if ch.Op == pgcdc.OpInsert {
			mrID := ch.Int64("merge_request_id")
			issueID := ch.Int64("issue_id")
			if mrID > 0 && issueID > 0 {
				tc.mrClosingIssues[mrID] = appendUniqueInt64(tc.mrClosingIssues[mrID], issueID)
				if mr, ok := n.cache.MergeRequests.Get(mrID); ok {
					mr.ClosingIssues = appendUniqueInt64(mr.ClosingIssues, issueID)
					n.cache.MergeRequests.Set(mrID, mr)
				}
			}
		}

	case "system_note_metadata":
		if ch.Op == pgcdc.OpInsert {
			noteID := ch.Int64("note_id")
			if noteID > 0 {
				tc.sysNoteMeta[noteID] = ch
			}
		}

	case "merge_request_user_mentions", "issue_user_mentions", "commit_user_mentions":
		if ch.Op == pgcdc.OpInsert {
			noteID := ch.Int64("note_id")
			if noteID > 0 {
				tc.noteMentions[noteID] = append(tc.noteMentions[noteID], ch)
			}
		}

	case "packages_package_files":
		if ch.Op == pgcdc.OpInsert {
			pkgID := ch.Int64("package_id")
			if pkgID > 0 {
				tc.pkgFilesByPkg[pkgID] = append(tc.pkgFilesByPkg[pkgID], ch)
			}
		}

	case "packages_helm_file_metadata":
		if ch.Op == pgcdc.OpInsert {
			fileID := ch.Int64("package_file_id")
			if fileID > 0 {
				tc.helmByFile[fileID] = ch
			}
		}

	case "protected_branch_push_access_levels":
		if ch.Op != pgcdc.OpDelete {
			pbID := ch.Int64("protected_branch_id")
			if pbID > 0 {
				tc.protPushLevels[pbID] = append(tc.protPushLevels[pbID], ch)
			}
		}

	case "protected_branch_merge_access_levels":
		if ch.Op != pgcdc.OpDelete {
			pbID := ch.Int64("protected_branch_id")
			if pbID > 0 {
				tc.protMergeLevels[pbID] = append(tc.protMergeLevels[pbID], ch)
			}
		}
	}
}

// BuildSlotResetEvent constructs the `<prefix>.admin.stream.slot_reset` operational event.
func (n *Normalizer) BuildSlotResetEvent(slotName, reason string, at time.Time) event.Envelope {
	seq := n.internalSeq.Add(1)
	if at.IsZero() {
		at = time.Now().UTC()
	}
	return event.New(event.BuildParams{
		ID:          fmt.Sprintf("gitlab-internal:slot_reset:%d:%d", at.UnixNano(), seq),
		SourceURL:   n.externalURL,
		SourceKind:  "internal",
		NATSSubject: event.AdminSubject(n.prefix, "stream", "slot_reset"),
		Type:        event.EventType(n.prefix, "admin", "stream", "slot_reset"),
		CESubject:   fmt.Sprintf("stream/slots/%s", slotName),
		Time:        at.UTC(),
		Sequence:    seq,
		Domain:      "admin",
		Verb:        "slot_reset",
		Entity: &event.Entity{
			Kind: "replication_slot",
		},
		Fields: map[string]any{
			"slot_name": slotName,
			"reason":    reason,
		},
	})
}

func appendUniqueInt64(slice []int64, val int64) []int64 {
	for _, existing := range slice {
		if existing == val {
			return slice
		}
	}
	return append(slice, val)
}
