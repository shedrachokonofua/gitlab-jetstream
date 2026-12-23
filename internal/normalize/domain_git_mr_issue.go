package normalize

import (
	"fmt"
	"strings"
	"time"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
)

// Domain 1: Code & Git (events + push_event_payloads)
func (n *Normalizer) handlePushPayload(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("push_event_payloads", "non_insert")
		return event.Envelope{}, false
	}

	eventID := ch.Int64("event_id")
	evRow, hasEvent := tc.pushEvents[eventID]

	var projectID, authorID int64
	ts := tc.tx.CommitTime
	if hasEvent {
		projectID = evRow.Int64("project_id")
		authorID = evRow.Int64("author_id")
		if t := evRow.Time("created_at"); !t.IsZero() {
			ts = t
		}
	}

	refType := ch.Int16("ref_type") // 0 = branch, 1 = tag
	action := ch.Int16("action")    // 0 = created, 1 = removed, 2 = pushed
	ref := ch.String("ref")
	beforeSHA := ch.ByteaHex("commit_from")
	afterSHA := ch.ByteaHex("commit_to")

	var verb string
	switch {
	case refType == 0 && action == 1:
		verb = "branch_deleted"
	case refType == 0:
		verb = "push"
	case refType == 1 && action == 1:
		verb = "tag_deleted"
	default:
		verb = "tag"
	}

	projPath := n.cache.ResolveProjectPath(projectID)
	fields := map[string]any{
		"ref": ref,
	}
	switch verb {
	case "push":
		fields["before_sha"] = beforeSHA
		fields["after_sha"] = afterSHA
		fields["commit_count"] = ch.Int64("commit_count")
		fields["commit_title"] = ch.String("commit_title")
		fields["created"] = action == 0
	case "branch_deleted", "tag_deleted":
		fields["before_sha"] = beforeSHA
	case "tag":
		fields["after_sha"] = afterSHA
		fields["commit_title"] = ch.String("commit_title")
	}

	ceSubject := fmt.Sprintf("%s/refs/%s", projPath, ref)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "git", verb),
		Type:        event.EventType(n.prefix, "git", verb),
		CESubject:   ceSubject,
		Time:        n.txTime(tc, ts),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "git",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(authorID),
		Entity:      n.projectEntity("git_ref", eventID, 0, projectID, "-/tree/"+ref),
		Fields:      fields,
	}), true
}

// Domain 2: Merge Requests
func (n *Normalizer) handleMergeRequest(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.MergeRequests.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed := n.cache.MergeRequests.Get(id)
	mr := prev
	mr.ID = id
	if v := ch.Int64("iid"); v > 0 {
		mr.IID = v
	}
	if v := ch.Int64("target_project_id"); v > 0 {
		mr.ProjectID = v
	}
	if ch.HasNonNull("title") {
		mr.Title = ch.String("title")
	}
	if ch.HasNonNull("source_branch") {
		mr.SourceBranch = ch.String("source_branch")
	}
	if ch.HasNonNull("target_branch") {
		mr.TargetBranch = ch.String("target_branch")
	}
	if ch.HasNonNull("draft") {
		mr.Draft = ch.Bool("draft")
	}
	if ch.HasNonNull("squash") {
		mr.Squash = ch.Bool("squash")
	}
	if ch.HasNonNull("state_id") {
		mr.StateID = ch.Int16("state_id")
	}
	if ch.HasNonNull("merge_commit_sha") {
		mr.MergeCommitSHA = ch.String("merge_commit_sha")
	}
	if v := ch.Int64("author_id"); v > 0 {
		mr.AuthorID = v
	}
	if closes := tc.mrClosingIssues[id]; len(closes) > 0 {
		for _, issueID := range closes {
			mr.ClosingIssues = appendUniqueInt64(mr.ClosingIssues, issueID)
		}
	}

	projPath := n.cache.ResolveProjectPath(mr.ProjectID)
	ceSubject := fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID)
	ent := n.projectEntity("merge_request", mr.ID, mr.IID, mr.ProjectID, fmt.Sprintf("-/merge_requests/%d", mr.IID))

	if ch.Op == pgcdc.OpInsert {
		// Attach changed_paths from any initial merge_request_diffs created in the same transaction.
		var changedPaths []map[string]any
		for _, diffRow := range tc.mrDiffsByMR[id] {
			diffID := diffRow.Int64("id")
			tc.emittedMRDiffs[diffID] = true
			mr.DiffCount++
			changedPaths = append(changedPaths, n.extractDiffFileObjects(tc.mrDiffFiles[diffID])...)
		}
		n.cache.MergeRequests.Set(id, mr)

		fields := map[string]any{
			"title":         mr.Title,
			"source_branch": mr.SourceBranch,
			"target_branch": mr.TargetBranch,
			"draft":         mr.Draft,
			"squash":        mr.Squash,
		}
		if len(changedPaths) > 0 {
			fields["changed_paths"] = changedPaths
		}
		if len(mr.ClosingIssues) > 0 {
			fields["closes_issues"] = n.resolveIssueIIDs(mr.ClosingIssues)
		}

		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", "opened"),
			Type:        event.EventType(n.prefix, "mr", "opened"),
			CESubject:   ceSubject,
			Time:        n.txTime(tc, ch.Time("created_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "mr",
			Verb:        "opened",
			Actor:       n.cache.ResolveActor(mr.AuthorID),
			Entity:      ent,
			Fields:      fields,
		}), true
	}

	n.cache.MergeRequests.Set(id, mr)

	// UPDATE: emit .mr.ready / .mr.drafted when draft flips, .mr.edited when only the title or
	// target branch changes; otherwise drop updated_at churn. A state cached from a diff alone
	// has neither title nor target to compare with.
	var verb string
	var transition *event.Transition
	switch {
	case existed && prev.Draft != mr.Draft && mr.Draft:
		verb, transition = "drafted", &event.Transition{From: "ready", To: "draft"}
	case existed && prev.Draft != mr.Draft:
		verb, transition = "ready", &event.Transition{From: "draft", To: "ready"}
	case prev.Title != "" && prev.Title != mr.Title,
		prev.TargetBranch != "" && prev.TargetBranch != mr.TargetBranch:
		verb = "edited"
	}
	if verb != "" {
		actorID := ch.Int64("updated_by_id")
		if actorID <= 0 {
			actorID = mr.AuthorID
		}
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", verb),
			Type:        event.EventType(n.prefix, "mr", verb),
			CESubject:   ceSubject,
			Time:        n.txTime(tc, ch.Time("updated_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "mr",
			Verb:        verb,
			Actor:       n.cache.ResolveActor(actorID),
			Entity:      ent,
			Transition:  transition,
			Fields: map[string]any{
				"title":         mr.Title,
				"source_branch": mr.SourceBranch,
				"target_branch": mr.TargetBranch,
			},
		}), true
	}

	n.drop("merge_requests", "unchanged_state")
	return event.Envelope{}, false
}

// Domain 2: MR Diff Synchronization (merge_request_diffs + merge_request_diff_files)
func (n *Normalizer) handleMergeRequestDiff(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("merge_request_diffs", "non_insert")
		return event.Envelope{}, false
	}
	diffID := ch.Int64("id")
	if tc.emittedMRDiffs[diffID] {
		n.drop("merge_request_diffs", "initial_diff_in_mr_opened")
		return event.Envelope{}, false
	}
	// diff_type == 1 is regular diff (2 is merge_head). If diff_type is set and != 1, drop.
	if ch.HasNonNull("diff_type") && ch.Int16("diff_type") != 1 {
		n.drop("merge_request_diffs", "non_regular_diff_type")
		return event.Envelope{}, false
	}

	mrID := ch.Int64("merge_request_id")
	mr, ok := n.cache.MergeRequests.Get(mrID)
	if !ok {
		mr = cache.MRState{ID: mrID}
	}
	// First ever diff on an existing MR with DiffCount == 0? If MR was just opened in an earlier tx
	// we still treat subsequent regular diffs as synchronized; if DiffCount == 0 and no prior diffs,
	// increment and emit if MR already existed before this tx.
	mr.DiffCount++
	n.cache.MergeRequests.Set(mrID, mr)

	projPath := n.cache.ResolveProjectPath(mr.ProjectID)
	files := n.extractDiffFileObjects(tc.mrDiffFiles[diffID])
	filesCount := ch.Int64("files_count")
	if filesCount == 0 && len(files) > 0 {
		filesCount = int64(len(files))
	}

	fields := map[string]any{
		"head_commit_sha": ch.String("head_commit_sha"),
		"base_commit_sha": ch.String("base_commit_sha"),
		"commits_count":   ch.Int64("commits_count"),
		"files_count":     filesCount,
		"changed_paths":   files,
	}
	if mr.Title != "" {
		fields["title"] = mr.Title
	}
	if mr.SourceBranch != "" {
		fields["source_branch"] = mr.SourceBranch
	}
	if mr.TargetBranch != "" {
		fields["target_branch"] = mr.TargetBranch
	}

	ceSubject := fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", "synchronized"),
		Type:        event.EventType(n.prefix, "mr", "synchronized"),
		CESubject:   ceSubject,
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "mr",
		Verb:        "synchronized",
		Actor:       n.cache.ResolveActor(mr.AuthorID),
		Entity:      n.projectEntity("merge_request", mr.ID, mr.IID, mr.ProjectID, fmt.Sprintf("-/merge_requests/%d", mr.IID)),
		Fields:      fields,
	}), true
}

func (n *Normalizer) extractDiffFileObjects(rows []pgcdc.RowChange) []map[string]any {
	if len(rows) == 0 {
		return nil
	}
	limit := n.emit.MaxChangedPaths
	if limit <= 0 {
		limit = 200
	}
	out := make([]map[string]any, 0, min(len(rows), limit))
	for _, r := range rows {
		if len(out) >= limit {
			break
		}
		out = append(out, map[string]any{
			"new_path":     r.String("new_path"),
			"old_path":     r.String("old_path"),
			"new_file":     r.Bool("new_file"),
			"deleted_file": r.Bool("deleted_file"),
			"renamed_file": r.Bool("renamed_file"),
		})
	}
	return out
}

// Domain 2: MR Approvals
func (n *Normalizer) handleApproval(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	switch ch.Op {
	case pgcdc.OpInsert:
		a := cache.ApprovalState{
			ID:             id,
			MergeRequestID: ch.Int64("merge_request_id"),
			UserID:         ch.Int64("user_id"),
			ProjectID:      ch.Int64("project_id"),
			PatchIDSHA:     ch.ByteaHex("patch_id_sha"),
		}
		n.cache.Approvals.Set(id, a)
		return n.buildApprovalEvent(tc, a, "approved", ch.Time("created_at")), true

	case pgcdc.OpDelete:
		a, ok := n.cache.Approvals.Delete(id)
		if !ok {
			a = cache.ApprovalState{
				ID:             id,
				MergeRequestID: ch.Int64("merge_request_id"),
				UserID:         ch.Int64("user_id"),
				ProjectID:      ch.Int64("project_id"),
			}
		}
		return n.buildApprovalEvent(tc, a, "unapproved", tc.tx.CommitTime), true

	default:
		n.drop("approvals", "non_insert_or_delete")
		return event.Envelope{}, false
	}
}

func (n *Normalizer) buildApprovalEvent(tc *txContext, a cache.ApprovalState, verb string, ts time.Time) event.Envelope {
	mr, _ := n.cache.MergeRequests.Get(a.MergeRequestID)
	projectID := a.ProjectID
	if projectID <= 0 {
		projectID = mr.ProjectID
	}
	projPath := n.cache.ResolveProjectPath(projectID)
	fields := map[string]any{
		"mr_iid":       mr.IID,
		"title":        mr.Title,
		"patch_id_sha": a.PatchIDSHA,
	}
	ceSubject := fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", verb),
		Type:        event.EventType(n.prefix, "mr", verb),
		CESubject:   ceSubject,
		Time:        n.txTime(tc, ts),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "mr",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(a.UserID),
		Entity:      n.projectEntity("merge_request", a.MergeRequestID, mr.IID, projectID, fmt.Sprintf("-/merge_requests/%d", mr.IID)),
		Fields:      fields,
	})
}

// Domain 2: MR Reviewers (.mr.reviewer_assigned / .mr.changes_requested)
func (n *Normalizer) handleMRReviewer(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.MRReviewers.Delete(id)
		n.drop("merge_request_reviewers", "delete_ignored")
		return event.Envelope{}, false
	}

	prev, existed := n.cache.MRReviewers.Get(id)
	cur := cache.MRReviewerState{
		ID:             id,
		MergeRequestID: ch.Int64("merge_request_id"),
		UserID:         ch.Int64("user_id"),
		State:          ch.Int16("state"),
	}
	if cur.MergeRequestID == 0 {
		cur.MergeRequestID = prev.MergeRequestID
	}
	if cur.UserID == 0 {
		cur.UserID = prev.UserID
	}
	n.cache.MRReviewers.Set(id, cur)

	if ch.Op == pgcdc.OpUpdate && existed && prev.State == cur.State {
		n.drop("merge_request_reviewers", "unchanged_state")
		return event.Envelope{}, false
	}

	// GitLab MergeRequestReviewer states:
	// 0 = unreviewed, 1 = reviewed, 2 = requested_changes, 3 = approved, 4 = unapproved, 5 = review_started
	var verb string
	var tr *event.Transition
	if ch.Op == pgcdc.OpInsert {
		if cur.State == 2 {
			verb = "changes_requested"
		} else {
			verb = "reviewer_assigned"
		}
	} else {
		fromName := reviewerStateName(prev.State)
		toName := reviewerStateName(cur.State)
		tr = &event.Transition{From: fromName, To: toName}
		if cur.State == 2 {
			verb = "changes_requested"
		} else {
			verb = "reviewer_assigned"
		}
	}

	mr, _ := n.cache.MergeRequests.Get(cur.MergeRequestID)
	projPath := n.cache.ResolveProjectPath(mr.ProjectID)
	reviewer := n.cache.ResolveActor(cur.UserID)
	ceSubject := fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID)

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", verb),
		Type:        event.EventType(n.prefix, "mr", verb),
		CESubject:   ceSubject,
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "mr",
		Verb:        verb,
		Actor:       reviewer,
		Entity:      n.projectEntity("merge_request", cur.MergeRequestID, mr.IID, mr.ProjectID, fmt.Sprintf("-/merge_requests/%d", mr.IID)),
		Transition:  tr,
		Fields: map[string]any{
			"reviewer": reviewer,
			"title":    mr.Title,
		},
	}), true
}

func reviewerStateName(state int16) string {
	switch state {
	case 0:
		return "unreviewed"
	case 1:
		return "reviewed"
	case 2:
		return "requested_changes"
	case 3:
		return "approved"
	case 4:
		return "unapproved"
	case 5:
		return "review_started"
	default:
		return fmt.Sprintf("state_%d", state)
	}
}

// Domain 3: Issues (.issue.opened)
func (n *Normalizer) handleIssue(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.Issues.Delete(id)
		return event.Envelope{}, false
	}

	prev, _ := n.cache.Issues.Get(id)
	iss := prev
	iss.ID = id
	if v := ch.Int64("iid"); v > 0 {
		iss.IID = v
	}
	if v := ch.Int64("project_id"); v > 0 {
		iss.ProjectID = v
	}
	if ch.HasNonNull("title") {
		iss.Title = ch.String("title")
	}
	if ch.HasNonNull("state_id") {
		iss.StateID = ch.Int16("state_id")
	}
	if ch.HasNonNull("confidential") {
		iss.Confidential = ch.Bool("confidential")
	}
	if ch.HasNonNull("work_item_type_id") {
		iss.WorkItemTypeID = ch.Int64("work_item_type_id")
	}
	if v := ch.Int64("author_id"); v > 0 {
		iss.AuthorID = v
	}
	n.cache.Issues.Set(id, iss)

	if ch.Op != pgcdc.OpInsert {
		n.drop("issues", "update_delegated_to_state_events")
		return event.Envelope{}, false
	}

	projPath := n.cache.ResolveProjectPath(iss.ProjectID)
	ceSubject := fmt.Sprintf("%s/issues/%d", projPath, iss.IID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "issue", "opened"),
		Type:        event.EventType(n.prefix, "issue", "opened"),
		CESubject:   ceSubject,
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "issue",
		Verb:        "opened",
		Actor:       n.cache.ResolveActor(iss.AuthorID),
		Entity:      n.projectEntity("issue", iss.ID, iss.IID, iss.ProjectID, fmt.Sprintf("-/issues/%d", iss.IID)),
		Fields: map[string]any{
			"title":             iss.Title,
			"confidential":      iss.Confidential,
			"work_item_type_id": iss.WorkItemTypeID,
		},
	}), true
}

// Domains 2 & 3: Append-only resource_state_events (.mr.merged/.closed/.reopened, .issue.closed/.reopened)
func (n *Normalizer) handleResourceStateEvent(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("resource_state_events", "non_insert")
		return event.Envelope{}, false
	}

	// GitLab ResourceStateEvent states: 1 = opened (reopened), 2 = closed, 3 = merged, 4 = locked
	state := ch.Int16("state")
	actor := n.cache.ResolveActor(ch.Int64("user_id"))
	ts := n.txTime(tc, ch.Time("created_at"))

	if mrID := ch.Int64("merge_request_id"); mrID > 0 {
		mr, _ := n.cache.MergeRequests.Get(mrID)
		var verb, fromState, toState string
		switch state {
		case 3:
			verb, fromState, toState = "merged", mrStateName(mr.StateID, "opened"), "merged"
		case 2:
			verb, fromState, toState = "closed", mrStateName(mr.StateID, "opened"), "closed"
		case 1:
			verb, fromState, toState = "reopened", "closed", "opened"
		default:
			n.drop("resource_state_events", "unsupported_mr_state")
			return event.Envelope{}, false
		}
		mr.StateID = state
		n.cache.MergeRequests.Set(mrID, mr)

		projPath := n.cache.ResolveProjectPath(mr.ProjectID)
		ceSubject := fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID)
		fields := map[string]any{
			"title":         mr.Title,
			"source_branch": mr.SourceBranch,
			"target_branch": mr.TargetBranch,
		}
		if verb == "merged" {
			if mr.MergeCommitSHA != "" {
				fields["merge_commit_sha"] = mr.MergeCommitSHA
			}
			added, removed, commits := mr.AddedLines, mr.RemovedLines, mr.CommitsCount
			if metricsRow, ok := tc.mrMetricsByMR[mrID]; ok {
				if v := metricsRow.Int64("added_lines"); v > 0 {
					added = v
				}
				if v := metricsRow.Int64("removed_lines"); v > 0 {
					removed = v
				}
				if v := metricsRow.Int64("commits_count"); v > 0 {
					commits = v
				}
			}
			fields["added_lines"] = added
			fields["removed_lines"] = removed
			fields["commits_count"] = commits
			closing := append([]int64(nil), mr.ClosingIssues...)
			for _, cid := range tc.mrClosingIssues[mrID] {
				closing = appendUniqueInt64(closing, cid)
			}
			if len(closing) > 0 {
				fields["closes_issues"] = n.resolveIssueIIDs(closing)
			}
		} else if sc := ch.String("source_commit"); sc != "" {
			fields["source_commit"] = sc
		}

		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", verb),
			Type:        event.EventType(n.prefix, "mr", verb),
			CESubject:   ceSubject,
			Time:        ts,
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "mr",
			Verb:        verb,
			Actor:       actor,
			Entity:      n.projectEntity("merge_request", mrID, mr.IID, mr.ProjectID, fmt.Sprintf("-/merge_requests/%d", mr.IID)),
			Transition:  &event.Transition{From: fromState, To: toState},
			Fields:      fields,
		}), true
	}

	if issueID := ch.Int64("issue_id"); issueID > 0 {
		iss, _ := n.cache.Issues.Get(issueID)
		var verb, fromState, toState string
		switch state {
		case 2:
			verb, fromState, toState = "closed", "opened", "closed"
		case 1:
			verb, fromState, toState = "reopened", "closed", "opened"
		default:
			n.drop("resource_state_events", "unsupported_issue_state")
			return event.Envelope{}, false
		}
		iss.StateID = state
		n.cache.Issues.Set(issueID, iss)

		projPath := n.cache.ResolveProjectPath(iss.ProjectID)
		ceSubject := fmt.Sprintf("%s/issues/%d", projPath, iss.IID)
		fields := map[string]any{
			"title": iss.Title,
		}
		if sc := ch.String("source_commit"); sc != "" {
			fields["source_commit"] = sc
		}
		if smr := ch.Int64("source_merge_request_id"); smr > 0 {
			fields["source_merge_request_id"] = smr
		}

		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "issue", verb),
			Type:        event.EventType(n.prefix, "issue", verb),
			CESubject:   ceSubject,
			Time:        ts,
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "issue",
			Verb:        verb,
			Actor:       actor,
			Entity:      n.projectEntity("issue", issueID, iss.IID, iss.ProjectID, fmt.Sprintf("-/issues/%d", iss.IID)),
			Transition:  &event.Transition{From: fromState, To: toState},
			Fields:      fields,
		}), true
	}

	n.drop("resource_state_events", "unknown_target")
	return event.Envelope{}, false
}

func mrStateName(stateID int16, fallback string) string {
	switch stateID {
	case 1:
		return "opened"
	case 2:
		return "closed"
	case 3:
		return "merged"
	case 4:
		return "locked"
	default:
		return fallback
	}
}

func (n *Normalizer) resolveIssueIIDs(issueIDs []int64) []int64 {
	out := make([]int64, 0, len(issueIDs))
	for _, id := range issueIDs {
		if iss, ok := n.cache.Issues.Get(id); ok && iss.IID > 0 {
			out = append(out, iss.IID)
		} else {
			out = append(out, id)
		}
	}
	return out
}

// Domains 2 & 3: Append-only resource_label_events (.mr.labeled/.unlabeled, .issue.labeled/.unlabeled)
func (n *Normalizer) handleResourceLabelEvent(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("resource_label_events", "non_insert")
		return event.Envelope{}, false
	}
	action := ch.Int32("action") // 1 = add, 2 = remove
	var verb string
	switch action {
	case 1:
		verb = "labeled"
	case 2:
		verb = "unlabeled"
	default:
		n.drop("resource_label_events", "unknown_action")
		return event.Envelope{}, false
	}

	lbl, _ := n.cache.Labels.Get(ch.Int64("label_id"))
	labelObj := map[string]any{
		"id":    ch.Int64("label_id"),
		"title": lbl.Title,
		"color": lbl.Color,
	}
	actor := n.cache.ResolveActor(ch.Int64("user_id"))
	ts := n.txTime(tc, ch.Time("created_at"))

	if mrID := ch.Int64("merge_request_id"); mrID > 0 {
		mr, _ := n.cache.MergeRequests.Get(mrID)
		projPath := n.cache.ResolveProjectPath(mr.ProjectID)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "mr", verb),
			Type:        event.EventType(n.prefix, "mr", verb),
			CESubject:   fmt.Sprintf("%s/merge_requests/%d", projPath, mr.IID),
			Time:        ts,
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "mr",
			Verb:        verb,
			Actor:       actor,
			Entity:      n.projectEntity("merge_request", mrID, mr.IID, mr.ProjectID, fmt.Sprintf("-/merge_requests/%d", mr.IID)),
			Fields: map[string]any{
				"label": labelObj,
				"title": mr.Title,
			},
		}), true
	}

	if issueID := ch.Int64("issue_id"); issueID > 0 {
		iss, _ := n.cache.Issues.Get(issueID)
		projPath := n.cache.ResolveProjectPath(iss.ProjectID)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "issue", verb),
			Type:        event.EventType(n.prefix, "issue", verb),
			CESubject:   fmt.Sprintf("%s/issues/%d", projPath, iss.IID),
			Time:        ts,
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "issue",
			Verb:        verb,
			Actor:       actor,
			Entity:      n.projectEntity("issue", issueID, iss.IID, iss.ProjectID, fmt.Sprintf("-/issues/%d", iss.IID)),
			Fields: map[string]any{
				"label": labelObj,
				"title": iss.Title,
			},
		}), true
	}

	n.drop("resource_label_events", "unknown_target")
	return event.Envelope{}, false
}

// Domain 3: Notes (.note.created / .note.resolved)
func (n *Normalizer) handleNote(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.Notes.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed := n.cache.Notes.Get(id)
	cur := prev
	cur.ID = id
	if v := ch.Int64("project_id"); v > 0 {
		cur.ProjectID = v
	}
	if ch.HasNonNull("noteable_type") {
		cur.NoteableType = ch.String("noteable_type")
	}
	if v := ch.Int64("noteable_id"); v > 0 {
		cur.NoteableID = v
	}
	if ch.HasNonNull("discussion_id") {
		cur.DiscussionID = ch.String("discussion_id")
	}
	resolvedNow := ch.HasNonNull("resolved_at")
	cur.Resolved = resolvedNow
	n.cache.Notes.Set(id, cur)

	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	noteableIID := n.resolveNoteableIID(cur.NoteableType, cur.NoteableID)
	urlSuffix := n.noteURLSuffix(cur.NoteableType, noteableIID, id)
	ceSubject := fmt.Sprintf("%s/notes/%d", projPath, id)
	ent := n.projectEntity("note", id, noteableIID, cur.ProjectID, urlSuffix)

	if ch.Op == pgcdc.OpInsert {
		fields := map[string]any{
			"noteable_type": cur.NoteableType,
			"noteable_id":   cur.NoteableID,
			"noteable_iid":  noteableIID,
			"discussion_id": cur.DiscussionID,
			"system":        ch.Bool("system"),
			"confidential":  ch.Bool("confidential"),
			"internal":      ch.Bool("internal"),
			"body_preview":  event.TruncateUTF8(ch.String("note"), n.emit.MaxNoteBodyBytes),
		}
		if meta, ok := tc.sysNoteMeta[id]; ok {
			fields["system_action"] = meta.String("action")
		}
		if mentions := n.resolveNoteMentions(tc.noteMentions[id]); len(mentions) > 0 {
			fields["mentions"] = mentions
		}

		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "note", "created"),
			Type:        event.EventType(n.prefix, "note", "created"),
			CESubject:   ceSubject,
			Time:        n.txTime(tc, ch.Time("created_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "note",
			Verb:        "created",
			Actor:       n.cache.ResolveActor(ch.Int64("author_id")),
			Entity:      ent,
			Fields:      fields,
		}), true
	}

	// UPDATE: emit .note.resolved only when resolved_at transitions NULL -> non-NULL.
	if ch.Op == pgcdc.OpUpdate && resolvedNow && (!existed || !prev.Resolved) {
		resolvedBy := n.cache.ResolveActor(ch.Int64("resolved_by_id"))
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.ProjectSubject(n.prefix, projPath, "note", "resolved"),
			Type:        event.EventType(n.prefix, "note", "resolved"),
			CESubject:   ceSubject,
			Time:        n.txTime(tc, ch.Time("resolved_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "note",
			Verb:        "resolved",
			Actor:       resolvedBy,
			Entity:      ent,
			Transition:  &event.Transition{From: "unresolved", To: "resolved"},
			Fields: map[string]any{
				"discussion_id": cur.DiscussionID,
				"noteable_type": cur.NoteableType,
				"noteable_iid":  noteableIID,
				"resolved_by":   resolvedBy,
			},
		}), true
	}

	n.drop("notes", "unchanged_state")
	return event.Envelope{}, false
}

func (n *Normalizer) resolveNoteableIID(noteableType string, noteableID int64) int64 {
	switch noteableType {
	case "MergeRequest":
		if mr, ok := n.cache.MergeRequests.Get(noteableID); ok {
			return mr.IID
		}
	case "Issue":
		if iss, ok := n.cache.Issues.Get(noteableID); ok {
			return iss.IID
		}
	}
	return 0
}

func (n *Normalizer) noteURLSuffix(noteableType string, iid, noteID int64) string {
	switch noteableType {
	case "MergeRequest":
		if iid > 0 {
			return fmt.Sprintf("-/merge_requests/%d#note_%d", iid, noteID)
		}
	case "Issue":
		if iid > 0 {
			return fmt.Sprintf("-/issues/%d#note_%d", iid, noteID)
		}
	}
	return ""
}

func (n *Normalizer) resolveNoteMentions(rows []pgcdc.RowChange) []string {
	if len(rows) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	add := func(s string) {
		if s == "" {
			return
		}
		if _, exists := seen[s]; exists {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}

	for _, r := range rows {
		for _, uid := range r.Int64Array("mentioned_users_ids") {
			if u, ok := n.cache.Users.Get(uid); ok && u.Username != "" {
				add("@" + u.Username)
			} else {
				add(fmt.Sprintf("user:%d", uid))
			}
		}
		for _, gid := range r.Int64Array("mentioned_groups_ids") {
			if gp := n.cache.ResolveNamespacePath(gid); gp != "" {
				add("@" + strings.TrimLeft(gp, "/"))
			} else {
				add(fmt.Sprintf("group:%d", gid))
			}
		}
	}
	return out
}
