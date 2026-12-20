package normalize

import (
	"fmt"
	"strings"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
)

// Domain 4: CI/CD Pipelines (p_ci_pipelines)
func (n *Normalizer) handlePipeline(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.Pipelines.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.Pipelines.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	status := strings.ToLower(strings.TrimSpace(ch.String("status")))
	projectID := ch.Int64("project_id")
	if projectID <= 0 {
		projectID = prev.ProjectID
	}
	ref := ch.String("ref")
	if ref == "" {
		ref = prev.Ref
	}
	sha := ch.String("sha")
	if sha == "" {
		sha = prev.SHA
	}

	n.cache.Pipelines.Set(id, cache.PipelineState{
		ID:        id,
		ProjectID: projectID,
		Status:    status,
		Ref:       ref,
		SHA:       sha,
	})

	if existed && !futureBoot && prev.Status == status {
		n.drop("p_ci_pipelines", "unchanged_state")
		return event.Envelope{}, false
	}

	terminal := isTerminalPipelineStatus(status)
	if !terminal && !n.emit.IncludeNonTerminalPipelines {
		n.drop("p_ci_pipelines", "non_terminal_status")
		return event.Envelope{}, false
	}

	projPath := n.cache.ResolveProjectPath(projectID)
	fields := map[string]any{
		"ref":              ref,
		"sha":              sha,
		"before_sha":       ch.String("before_sha"),
		"tag":              ch.Bool("tag"),
		"source":           ch.Int16("source"),
		"duration":         ch.Int64("duration"),
		"protected":        ch.Bool("protected"),
		"failure_reason":   ch.Int32("failure_reason"),
		"merge_request_id": ch.Int64("merge_request_id"),
	}
	if ye := ch.String("yaml_errors"); ye != "" {
		fields["yaml_errors"] = event.TruncateUTF8(ye, n.emit.MaxYAMLErrorsBytes)
	}

	var tr *event.Transition
	if existed && !futureBoot && prev.Status != "" {
		tr = &event.Transition{From: prev.Status, To: status}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "pipeline", status),
		Type:        event.EventType(n.prefix, "pipeline", status),
		CESubject:   fmt.Sprintf("%s/pipelines/%d", projPath, id),
		Time:        n.txTime(tc, ch.Time("finished_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "pipeline",
		Verb:        status,
		Actor:       n.cache.ResolveActor(ch.Int64("user_id")),
		Entity:      n.projectEntity("pipeline", id, 0, projectID, fmt.Sprintf("-/pipelines/%d", id)),
		Transition:  tr,
		Fields:      fields,
	}), true
}

func isTerminalPipelineStatus(status string) bool {
	switch status {
	case "success", "failed", "canceled", "manual":
		return true
	default:
		return false
	}
}

// Domain 4: Ref Health (ci_refs -> .ref.broken / .ref.recovered)
func (n *Normalizer) handleCIRef(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.CIRefs.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.CIRefs.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.CIRefState{
		ID:        id,
		ProjectID: ch.Int64("project_id"),
		Status:    ch.Int16("status"),
		RefPath:   ch.String("ref_path"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.RefPath == "" {
		cur.RefPath = prev.RefPath
	}
	n.cache.CIRefs.Set(id, cur)

	if ch.Op != pgcdc.OpUpdate {
		n.drop("ci_refs", "unchanged_state")
		return event.Envelope{}, false
	}

	// GitLab Ci::Ref status enum:
	// 0 = unknown, 1 = success, 2 = failed, 3 = fixed, 4 = broken, 5 = still_failing
	var verb string
	var tr *event.Transition

	if futureBoot {
		// During crash-recovery WAL replay, GitLab's own transition states (`broken`, `failed`, `fixed`)
		// let us emit accurately without relying on the post-crash bootstrap snapshot.
		switch cur.Status {
		case 2, 4:
			verb = "broken"
			tr = &event.Transition{From: "passing", To: ciRefStatusName(cur.Status)}
		case 3:
			verb = "recovered"
			tr = &event.Transition{From: "failing", To: "fixed"}
		default:
			n.drop("ci_refs", "non_flip_transition")
			return event.Envelope{}, false
		}
	} else {
		if !existed || prev.Status == cur.Status {
			n.drop("ci_refs", "unchanged_state")
			return event.Envelope{}, false
		}
		prevFailing := ciRefIsFailing(prev.Status)
		curFailing := ciRefIsFailing(cur.Status)
		prevPassing := ciRefIsPassing(prev.Status)
		curPassing := ciRefIsPassing(cur.Status)

		switch {
		case !prevFailing && curFailing:
			verb = "broken"
		case prevFailing && curPassing:
			verb = "recovered"
		case !prevPassing && curPassing && cur.Status == 3: // fixed
			verb = "recovered"
		default:
			n.drop("ci_refs", "non_flip_transition")
			return event.Envelope{}, false
		}
		tr = &event.Transition{
			From: ciRefStatusName(prev.Status),
			To:   ciRefStatusName(cur.Status),
		}
	}

	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "ref", verb),
		Type:        event.EventType(n.prefix, "ref", verb),
		CESubject:   fmt.Sprintf("%s/%s", projPath, cur.RefPath),
		Time:        n.txTime(tc, tc.tx.CommitTime),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "ref",
		Verb:        verb,
		Entity:      n.projectEntity("ci_ref", cur.ID, 0, cur.ProjectID, ""),
		Transition:  tr,
		Fields: map[string]any{
			"ref_path": cur.RefPath,
		},
	}), true
}

func ciRefIsFailing(status int16) bool {
	return status == 2 || status == 4 || status == 5
}

func ciRefIsPassing(status int16) bool {
	return status == 1 || status == 3
}

func ciRefStatusName(status int16) string {
	switch status {
	case 0:
		return "unknown"
	case 1:
		return "success"
	case 2:
		return "failed"
	case 3:
		return "fixed"
	case 4:
		return "broken"
	case 5:
		return "still_failing"
	default:
		return fmt.Sprintf("status_%d", status)
	}
}

// Domain 4: CI Jobs (p_ci_builds -> .job.failed / .job.succeeded / .job.canceled)
func (n *Normalizer) handleCIBuild(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if !n.emit.JobsIncluded() {
		n.drop("p_ci_builds", "jobs_disabled")
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	status := strings.ToLower(strings.TrimSpace(ch.String("status")))
	prevStatus, existed, fromBoot := n.cache.Builds.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	if status != "" {
		n.cache.Builds.Set(id, status)
	}
	if existed && !futureBoot && prevStatus == status {
		n.drop("p_ci_builds", "unchanged_status")
		return event.Envelope{}, false
	}

	var verb string
	switch status {
	case "failed":
		verb = "failed"
	case "success":
		verb = "succeeded"
	case "canceled":
		verb = "canceled"
	default:
		n.drop("p_ci_builds", "non_terminal_status")
		return event.Envelope{}, false
	}

	var transition *event.Transition
	if existed && !futureBoot && prevStatus != "" {
		transition = &event.Transition{From: prevStatus, To: status}
	}

	projectID := ch.Int64("project_id")
	projPath := n.cache.ResolveProjectPath(projectID)

	queuedAt := ch.Time("queued_at")
	startedAt := ch.Time("started_at")
	finishedAt := ch.Time("finished_at")

	var queueWaitSec, durationSec float64
	if !queuedAt.IsZero() && !startedAt.IsZero() && startedAt.After(queuedAt) {
		queueWaitSec = startedAt.Sub(queuedAt).Seconds()
	}
	if !startedAt.IsZero() && !finishedAt.IsZero() && finishedAt.After(startedAt) {
		durationSec = finishedAt.Sub(startedAt).Seconds()
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "job", verb),
		Type:        event.EventType(n.prefix, "job", verb),
		CESubject:   fmt.Sprintf("%s/jobs/%d", projPath, id),
		Time:        n.txTime(tc, finishedAt),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "job",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("user_id")),
		Entity:      n.projectEntity("job", id, 0, projectID, fmt.Sprintf("-/jobs/%d", id)),
		Transition:  transition,
		Fields: map[string]any{
			"name":           ch.String("name"),
			"stage_idx":      ch.Int32("stage_idx"),
			"ref":            ch.String("ref"),
			"pipeline_id":    ch.Int64("commit_id"),
			"exit_code":      ch.Int16("exit_code"),
			"failure_reason": ch.Int32("failure_reason"),
			"allow_failure":  ch.Bool("allow_failure"),
			"retried":        ch.Bool("retried"),
			"runner_id":      ch.Int64("runner_id"),
			"queue_wait_sec": queueWaitSec,
			"duration_sec":   durationSec,
		},
	}), true
}

// Domain 4: JUnit Test Failures (ci_unit_test_failures + ci_unit_tests -> .test.failed)
func (n *Normalizer) handleUnitTestFailure(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("ci_unit_test_failures", "non_insert")
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	projectID := ch.Int64("project_id")
	utID := ch.Int64("unit_test_id")
	ut, _ := n.cache.CIUnitTests.Get(utID)
	if projectID <= 0 {
		projectID = ut.ProjectID
	}
	projPath := n.cache.ResolveProjectPath(projectID)
	buildID := ch.Int64("build_id")
	failedAt := ch.Time("failed_at")

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "test", "failed"),
		Type:        event.EventType(n.prefix, "test", "failed"),
		CESubject:   fmt.Sprintf("%s/jobs/%d/tests/%d", projPath, buildID, utID),
		Time:        n.txTime(tc, failedAt),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "test",
		Verb:        "failed",
		Entity:      n.projectEntity("unit_test_failure", id, 0, projectID, fmt.Sprintf("-/jobs/%d", buildID)),
		Fields: map[string]any{
			"suite_name": ut.SuiteName,
			"test_name":  ut.Name,
			"key_hash":   ut.KeyHash,
			"build_id":   buildID,
			"failed_at":  failedAt,
		},
	}), true
}

// Domain 4: Deployments (deployments + environments -> .deployment.<success|failed|canceled>)
func (n *Normalizer) handleDeployment(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.Deployments.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.Deployments.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.DeploymentState{
		ID:            id,
		ProjectID:     ch.Int64("project_id"),
		EnvironmentID: ch.Int64("environment_id"),
		Status:        ch.Int16("status"),
		Ref:           ch.String("ref"),
		SHA:           ch.String("sha"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.EnvironmentID == 0 {
		cur.EnvironmentID = prev.EnvironmentID
	}
	if cur.Ref == "" {
		cur.Ref = prev.Ref
	}
	if cur.SHA == "" {
		cur.SHA = prev.SHA
	}
	n.cache.Deployments.Set(id, cur)

	if existed && !futureBoot && prev.Status == cur.Status {
		n.drop("deployments", "unchanged_state")
		return event.Envelope{}, false
	}

	// GitLab Deployment status enum: 0=created, 1=running, 2=success, 3=failed, 4=canceled, 5=skipped, 6=blocked
	verb := deploymentTerminalVerb(cur.Status)
	if verb == "" {
		n.drop("deployments", "non_terminal_status")
		return event.Envelope{}, false
	}

	env, _ := n.cache.Environments.Get(cur.EnvironmentID)
	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	var tr *event.Transition
	if existed && !futureBoot {
		tr = &event.Transition{
			From: deploymentStatusName(prev.Status),
			To:   verb,
		}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "deployment", verb),
		Type:        event.EventType(n.prefix, "deployment", verb),
		CESubject:   fmt.Sprintf("%s/deployments/%d", projPath, ch.Int64("iid")),
		Time:        n.txTime(tc, ch.Time("finished_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "deployment",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("user_id")),
		Entity:      n.projectEntity("deployment", id, ch.Int64("iid"), cur.ProjectID, fmt.Sprintf("-/environments/%d", cur.EnvironmentID)),
		Transition:  tr,
		Fields: map[string]any{
			"environment":  env.Name,
			"tier":         environmentTierName(env.Tier),
			"ref":          cur.Ref,
			"sha":          cur.SHA,
			"tag":          ch.Bool("tag"),
			"external_url": env.ExternalURL,
		},
	}), true
}

func deploymentTerminalVerb(status int16) string {
	switch status {
	case 2:
		return "success"
	case 3:
		return "failed"
	case 4:
		return "canceled"
	default:
		return ""
	}
}

func deploymentStatusName(status int16) string {
	switch status {
	case 0:
		return "created"
	case 1:
		return "running"
	case 2:
		return "success"
	case 3:
		return "failed"
	case 4:
		return "canceled"
	case 5:
		return "skipped"
	case 6:
		return "blocked"
	default:
		return fmt.Sprintf("status_%d", status)
	}
}

func environmentTierName(tier int16) string {
	switch tier {
	case 0:
		return "production"
	case 1:
		return "staging"
	case 2:
		return "testing"
	case 3:
		return "development"
	case 4:
		return "other"
	default:
		return fmt.Sprintf("tier_%d", tier)
	}
}

// Domain 5: Terraform State Versions (.terraform.state_applied)
func (n *Normalizer) handleTerraformVersion(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("terraform_state_versions", "non_insert")
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	tfID := ch.Int64("terraform_state_id")
	tf, _ := n.cache.TerraformStates.Get(tfID)
	projectID := ch.Int64("project_id")
	if projectID <= 0 {
		projectID = tf.ProjectID
	}
	projPath := n.cache.ResolveProjectPath(projectID)

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "terraform", "state_applied"),
		Type:        event.EventType(n.prefix, "terraform", "state_applied"),
		CESubject:   fmt.Sprintf("%s/terraform/%s", projPath, tf.Name),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "terraform",
		Verb:        "state_applied",
		Actor:       n.cache.ResolveActor(ch.Int64("created_by_user_id")),
		Entity:      n.projectEntity("terraform_state", tfID, 0, projectID, "-/terraform"),
		Fields: map[string]any{
			"state_name":         tf.Name,
			"version":            ch.Int32("version"),
			"ci_build_id":        ch.Int64("ci_build_id"),
			"verification_state": ch.Int16("verification_state"),
			"is_encrypted":       ch.Bool("is_encrypted"),
			"version_id":         id,
		},
	}), true
}

// Domain 5: Terraform State Locks (.terraform.state_locked / .state_unlocked)
func (n *Normalizer) handleTerraformState(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.TerraformStates.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.TerraformStates.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.TerraformState{
		ID:        id,
		ProjectID: ch.Int64("project_id"),
		Name:      ch.String("name"),
		LockXID:   ch.String("lock_xid"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.Name == "" {
		cur.Name = prev.Name
	}
	n.cache.TerraformStates.Set(id, cur)

	if ch.Op != pgcdc.OpUpdate || (!futureBoot && (!existed || prev.LockXID == cur.LockXID)) {
		n.drop("terraform_states", "unchanged_state")
		return event.Envelope{}, false
	}

	var verb, fromState, toState string
	lockXID := cur.LockXID
	if futureBoot {
		if cur.LockXID != "" {
			verb, fromState, toState = "state_locked", "unlocked", "locked"
		} else {
			verb, fromState, toState = "state_unlocked", "locked", "unlocked"
		}
	} else if prev.LockXID == "" && cur.LockXID != "" {
		verb, fromState, toState = "state_locked", "unlocked", "locked"
	} else if prev.LockXID != "" && cur.LockXID == "" {
		verb, fromState, toState = "state_unlocked", "locked", "unlocked"
		lockXID = prev.LockXID
	} else {
		n.drop("terraform_states", "unchanged_lock_state")
		return event.Envelope{}, false
	}

	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	fields := map[string]any{
		"state_name": cur.Name,
		"lock_xid":   lockXID,
	}
	if lt := ch.Time("locked_at"); !lt.IsZero() {
		fields["locked_at"] = lt
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "terraform", verb),
		Type:        event.EventType(n.prefix, "terraform", verb),
		CESubject:   fmt.Sprintf("%s/terraform/%s", projPath, cur.Name),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "terraform",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("locked_by_user_id")),
		Entity:      n.projectEntity("terraform_state", id, 0, cur.ProjectID, "-/terraform"),
		Transition:  &event.Transition{From: fromState, To: toState},
		Fields:      fields,
	}), true
}

// Domain 5: Packages & Helm Charts (.package.published / .helm.published)
func (n *Normalizer) handlePackage(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.Packages.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.Packages.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.PackageState{
		ID:          id,
		ProjectID:   ch.Int64("project_id"),
		Name:        ch.String("name"),
		Version:     ch.String("version"),
		PackageType: ch.Int16("package_type"),
		Status:      ch.Int16("status"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.Name == "" {
		cur.Name = prev.Name
	}
	if cur.Version == "" {
		cur.Version = prev.Version
	}
	n.cache.Packages.Set(id, cur)

	// Emit on INSERT with default status (0), or on UPDATE transitioning into status 0 (default).
	emit := (ch.Op == pgcdc.OpInsert && cur.Status == 0) ||
		(ch.Op == pgcdc.OpUpdate && cur.Status == 0 && (futureBoot || (existed && prev.Status != 0)))
	if !emit {
		n.drop("packages_packages", "unchanged_or_non_default_status")
		return event.Envelope{}, false
	}

	domain := "package"
	if cur.PackageType == 11 { // GitLab Packages::Package package_type 11 = helm
		domain = "helm"
	}

	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	fields := map[string]any{
		"package_type": packageTypeName(cur.PackageType),
		"name":         cur.Name,
		"version":      cur.Version,
	}
	if files := tc.pkgFilesByPkg[id]; len(files) > 0 {
		f := files[0]
		fields["file_name"] = f.String("file_name")
		fields["size"] = f.Int64("size")
		fields["sha256"] = f.ByteaHex("file_sha256")
		if helm, ok := tc.helmByFile[f.Int64("id")]; ok {
			domain = "helm"
			fields["helm_channel"] = helm.String("channel")
			fields["helm_metadata"] = helm.String("metadata")
		}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, domain, "published"),
		Type:        event.EventType(n.prefix, domain, "published"),
		CESubject:   fmt.Sprintf("%s/packages/%d", projPath, id),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      domain,
		Verb:        "published",
		Actor:       n.cache.ResolveActor(ch.Int64("creator_id")),
		Entity:      n.projectEntity(domain, id, 0, cur.ProjectID, fmt.Sprintf("-/packages/%d", id)),
		Fields:      fields,
	}), true
}

func (n *Normalizer) handleHelmMetadata(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		return event.Envelope{}, false
	}
	// If packages_packages was inserted in the same tx, handlePackage already emitted .helm.published.
	fileID := ch.Int64("package_file_id")
	for _, files := range tc.pkgFilesByPkg {
		for _, f := range files {
			if f.Int64("id") == fileID {
				return event.Envelope{}, false
			}
		}
	}
	// Standalone Helm metadata insert (e.g. async worker after file upload) — emit .helm.published if resolvable.
	n.drop("packages_helm_file_metadata", "joined_or_deferred")
	return event.Envelope{}, false
}

func packageTypeName(t int16) string {
	switch t {
	case 1:
		return "maven"
	case 2:
		return "npm"
	case 3:
		return "conan"
	case 4:
		return "nuget"
	case 5:
		return "pypi"
	case 6:
		return "composer"
	case 7:
		return "generic"
	case 8:
		return "golang"
	case 9:
		return "debian"
	case 10:
		return "rubygems"
	case 11:
		return "helm"
	case 12:
		return "terraform_module"
	case 13:
		return "rpm"
	case 14:
		return "ml_model"
	case 15:
		return "cargo"
	default:
		return fmt.Sprintf("type_%d", t)
	}
}

// Domain 5: Releases (.release.created)
func (n *Normalizer) handleRelease(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("releases", "non_insert")
		return event.Envelope{}, false
	}
	id := ch.Int64("id")
	projectID := ch.Int64("project_id")
	projPath := n.cache.ResolveProjectPath(projectID)
	tag := ch.String("tag")

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "release", "created"),
		Type:        event.EventType(n.prefix, "release", "created"),
		CESubject:   fmt.Sprintf("%s/releases/%s", projPath, tag),
		Time:        n.txTime(tc, ch.Time("released_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "release",
		Verb:        "created",
		Actor:       n.cache.ResolveActor(ch.Int64("author_id")),
		Entity:      n.projectEntity("release", id, 0, projectID, "-/releases/"+tag),
		Fields: map[string]any{
			"tag":         tag,
			"name":        ch.String("name"),
			"sha":         ch.String("sha"),
			"released_at": ch.Time("released_at"),
		},
	}), true
}

// Domain 5: Remote Mirrors (.mirror.failed / .mirror.synced) — strictly zero credentials
func (n *Normalizer) handleRemoteMirror(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.RemoteMirrors.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.RemoteMirrors.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.RemoteMirrorState{
		ID:                    id,
		ProjectID:             ch.Int64("project_id"),
		RemoteName:            ch.String("remote_name"),
		UpdateStatus:          strings.ToLower(strings.TrimSpace(ch.String("update_status"))),
		OnlyProtectedBranches: ch.Bool("only_protected_branches"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.RemoteName == "" {
		cur.RemoteName = prev.RemoteName
	}
	n.cache.RemoteMirrors.Set(id, cur)

	if ch.Op != pgcdc.OpUpdate || (!futureBoot && (!existed || prev.UpdateStatus == cur.UpdateStatus)) {
		n.drop("remote_mirrors", "unchanged_state")
		return event.Envelope{}, false
	}

	var verb string
	switch cur.UpdateStatus {
	case "failed":
		verb = "failed"
	case "finished":
		verb = "synced"
	default:
		n.drop("remote_mirrors", "non_terminal_status")
		return event.Envelope{}, false
	}

	projPath := n.cache.ResolveProjectPath(cur.ProjectID)
	fields := map[string]any{
		"remote_name":             cur.RemoteName,
		"update_status":           cur.UpdateStatus,
		"only_protected_branches": cur.OnlyProtectedBranches,
	}
	if le := ch.String("last_error"); le != "" {
		fields["last_error"] = le
	}

	var tr *event.Transition
	if existed && !futureBoot {
		tr = &event.Transition{From: prev.UpdateStatus, To: cur.UpdateStatus}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "mirror", verb),
		Type:        event.EventType(n.prefix, "mirror", verb),
		CESubject:   fmt.Sprintf("%s/mirrors/%d", projPath, id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "mirror",
		Verb:        verb,
		Entity:      n.projectEntity("remote_mirror", id, 0, cur.ProjectID, "-/settings/repository"),
		Transition:  tr,
		Fields:      fields,
	}), true
}

// Domain 5: Kubernetes Agent Activity (agent_activity_events -> .kas.event)
func (n *Normalizer) handleAgentActivity(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("agent_activity_events", "non_insert")
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	projectID := ch.Int64("project_id")
	projPath := n.cache.ResolveProjectPath(projectID)
	agentID := ch.Int64("agent_id")

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.ProjectSubject(n.prefix, projPath, "kas", "event"),
		Type:        event.EventType(n.prefix, "kas", "event"),
		CESubject:   fmt.Sprintf("%s/agents/%d/events/%d", projPath, agentID, id),
		Time:        n.txTime(tc, ch.Time("recorded_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "kas",
		Verb:        "event",
		Actor:       n.cache.ResolveActor(ch.Int64("user_id")),
		Entity:      n.projectEntity("cluster_agent", agentID, 0, projectID, "-/clusters"),
		Fields: map[string]any{
			"agent_id": agentID,
			"kind":     ch.Int16("kind"),
			"level":    ch.Int16("level"),
			"detail":   ch.String("detail"),
		},
	}), true
}
