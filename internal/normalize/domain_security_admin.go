package normalize

import (
	"fmt"
	"strings"
	"time"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/cache"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/pgcdc"
)

// Domain 6: Personal Access Tokens (<prefix>.security.pat.created / .revoked)
func (n *Normalizer) handlePAT(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.PATs.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.PATs.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.PATState{
		ID:      id,
		UserID:  ch.Int64("user_id"),
		Name:    ch.String("name"),
		Revoked: ch.Bool("revoked"),
	}
	if cur.UserID == 0 {
		cur.UserID = prev.UserID
	}
	if cur.Name == "" {
		cur.Name = prev.Name
	}
	n.cache.PATs.Set(id, cur)

	var verb string
	var tr *event.Transition
	switch ch.Op {
	case pgcdc.OpInsert:
		verb = "created"
	case pgcdc.OpUpdate:
		if cur.Revoked && (futureBoot || !existed || !prev.Revoked) {
			verb = "revoked"
			tr = &event.Transition{From: "active", To: "revoked"}
		} else {
			// Drops frequent last_used_at churn!
			n.drop("personal_access_tokens", "unchanged_state")
			return event.Envelope{}, false
		}
	}

	scopes := ch.String("scopes")
	user := n.cache.ResolveActor(cur.UserID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "pat", verb),
		Type:        event.EventType(n.prefix, "security", "pat", verb),
		CESubject:   fmt.Sprintf("security/personal_access_tokens/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        verb,
		Actor:       user,
		Entity:      &event.Entity{Kind: "personal_access_token", ID: id},
		Transition:  tr,
		Fields: map[string]any{
			"name":          cur.Name,
			"scopes":        scopes,
			"expires_at":    ch.String("expires_at"),
			"impersonation": ch.Bool("impersonation"),
			"sudo":          strings.Contains(scopes, "sudo"),
			"user":          user,
		},
	}), true
}

// Domain 6: PAT used from a new IP (<prefix>.security.pat.new_ip)
func (n *Normalizer) handlePATNewIP(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("personal_access_token_last_used_ips", "non_insert")
		return event.Envelope{}, false
	}

	patID := ch.Int64("personal_access_token_id")
	pat, _ := n.cache.PATs.Get(patID)
	user := n.cache.ResolveActor(pat.UserID)

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "pat", "new_ip"),
		Type:        event.EventType(n.prefix, "security", "pat", "new_ip"),
		CESubject:   fmt.Sprintf("security/personal_access_tokens/%d", patID),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        "new_ip",
		Actor:       user,
		Entity:      &event.Entity{Kind: "personal_access_token", ID: patID},
		Fields: map[string]any{
			"pat_id":     patID,
			"pat_name":   pat.Name,
			"user":       user,
			"ip_address": ch.String("ip_address"),
		},
	}), true
}

// Domain 6: OAuth Access Tokens (<prefix>.security.oauth_token.created / .revoked)
func (n *Normalizer) handleOAuthToken(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.OAuthTokens.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.OAuthTokens.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	revoked := ch.HasNonNull("revoked_at")
	cur := cache.OAuthTokenState{
		ID:              id,
		ResourceOwnerID: ch.Int64("resource_owner_id"),
		ApplicationID:   ch.Int64("application_id"),
		Revoked:         revoked,
	}
	if cur.ResourceOwnerID == 0 {
		cur.ResourceOwnerID = prev.ResourceOwnerID
	}
	if cur.ApplicationID == 0 {
		cur.ApplicationID = prev.ApplicationID
	}
	n.cache.OAuthTokens.Set(id, cur)

	var verb string
	var tr *event.Transition
	switch ch.Op {
	case pgcdc.OpInsert:
		verb = "created"
	case pgcdc.OpUpdate:
		if cur.Revoked && (futureBoot || !existed || !prev.Revoked) {
			verb = "revoked"
			tr = &event.Transition{From: "active", To: "revoked"}
		} else {
			n.drop("oauth_access_tokens", "unchanged_state")
			return event.Envelope{}, false
		}
	}

	user := n.cache.ResolveActor(cur.ResourceOwnerID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "oauth_token", verb),
		Type:        event.EventType(n.prefix, "security", "oauth_token", verb),
		CESubject:   fmt.Sprintf("security/oauth_access_tokens/%d", id),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        verb,
		Actor:       user,
		Entity:      &event.Entity{Kind: "oauth_access_token", ID: id},
		Transition:  tr,
		Fields: map[string]any{
			"application_id": cur.ApplicationID,
			"scopes":         ch.String("scopes"),
			"user":           user,
		},
	}), true
}

// Domain 6: Authentication Events (<prefix>.security.auth.<success|failed>)
func (n *Normalizer) handleAuthEvent(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("authentication_events", "non_insert")
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	result := ch.Int16("result") // GitLab AuthenticationEvent: 0 = failed, 1 = success
	verb := "failed"
	resultName := "failed"
	if result == 1 {
		verb = "success"
		resultName = "success"
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "auth", verb),
		Type:        event.EventType(n.prefix, "security", "auth", verb),
		CESubject:   fmt.Sprintf("security/auth/%d", id),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("user_id")),
		Entity:      &event.Entity{Kind: "authentication_event", ID: id},
		Fields: map[string]any{
			"user_name":  ch.String("user_name"),
			"provider":   ch.String("provider"),
			"ip_address": ch.String("ip_address"),
			"result":     resultName,
		},
	}), true
}

// Domain 6: Cross-Project CI_JOB_TOKEN Authorization (<prefix>.security.job_token.cross_project)
func (n *Normalizer) handleJobTokenAuth(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op == pgcdc.OpDelete {
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	originID := ch.Int64("origin_project_id")
	accessedID := ch.Int64("accessed_project_id")
	originPath := n.cache.ResolveProjectPath(originID)
	accessedPath := n.cache.ResolveProjectPath(accessedID)

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "job_token", "cross_project"),
		Type:        event.EventType(n.prefix, "security", "job_token", "cross_project"),
		CESubject:   fmt.Sprintf("security/job_token/%d", id),
		Time:        n.txTime(tc, ch.Time("last_authorized_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        "cross_project",
		Entity:      n.projectEntity("ci_job_token_authorization", id, 0, accessedID, ""),
		Fields: map[string]any{
			"origin_project_id":   originID,
			"origin_project":      originPath,
			"accessed_project_id": accessedID,
			"accessed_project":    accessedPath,
			"job_token_policies":  ch.String("job_token_policies"),
		},
	}), true
}

// Domain 6: Commit GPG Signatures (<prefix>.security.commit.signature)
func (n *Normalizer) handleGPGSignature(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.GPGSignatures.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.GPGSignatures.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.GPGSignatureState{
		ID:                 id,
		ProjectID:          ch.Int64("project_id"),
		VerificationStatus: ch.Int16("verification_status"),
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	n.cache.GPGSignatures.Set(id, cur)

	if ch.Op == pgcdc.OpUpdate && existed && !futureBoot && prev.VerificationStatus == cur.VerificationStatus {
		n.drop("gpg_signatures", "unchanged_state")
		return event.Envelope{}, false
	}

	commitSHA := ch.ByteaHex("commit_sha")
	var tr *event.Transition
	if ch.Op == pgcdc.OpUpdate && existed && !futureBoot {
		tr = &event.Transition{
			From: gpgStatusName(prev.VerificationStatus),
			To:   gpgStatusName(cur.VerificationStatus),
		}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "commit", "signature"),
		Type:        event.EventType(n.prefix, "security", "commit", "signature"),
		CESubject:   fmt.Sprintf("security/commits/%s", commitSHA),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        "signature",
		Entity:      n.projectEntity("gpg_signature", id, 0, cur.ProjectID, "-/commit/"+commitSHA),
		Transition:  tr,
		Fields: map[string]any{
			"commit_sha":            commitSHA,
			"verification_status":   gpgStatusName(cur.VerificationStatus),
			"committer_email":       ch.String("committer_email"),
			"gpg_key_primary_keyid": ch.ByteaHex("gpg_key_primary_keyid"),
		},
	}), true
}

func gpgStatusName(s int16) string {
	switch s {
	case 0:
		return "unverified"
	case 1:
		return "verified"
	case 2:
		return "same_user_different_email"
	case 3:
		return "other_user"
	case 4:
		return "unverified_key"
	case 5:
		return "unknown_key"
	case 6:
		return "multiple_signatures"
	case 7:
		return "revoked_key"
	default:
		return fmt.Sprintf("status_%d", s)
	}
}

// Domain 6: SSH / Deploy Keys (<prefix>.security.key.created / .deleted) — never key material
func (n *Normalizer) handleKey(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	switch ch.Op {
	case pgcdc.OpInsert:
		k := cache.KeyState{
			ID:                id,
			UserID:            ch.Int64("user_id"),
			Title:             ch.String("title"),
			Type:              ch.String("type"),
			UsageType:         ch.Int16("usage_type"),
			FingerprintSHA256: ch.ByteaHex("fingerprint_sha256"),
		}
		n.cache.Keys.Set(id, k)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.SecuritySubject(n.prefix, "key", "created"),
			Type:        event.EventType(n.prefix, "security", "key", "created"),
			CESubject:   fmt.Sprintf("security/keys/%d", id),
			Time:        n.txTime(tc, ch.Time("created_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "security",
			Verb:        "created",
			Actor:       n.cache.ResolveActor(k.UserID),
			Entity:      &event.Entity{Kind: "ssh_key", ID: id},
			Fields: map[string]any{
				"title":              k.Title,
				"type":               k.Type,
				"usage_type":         k.UsageType,
				"fingerprint_sha256": k.FingerprintSHA256,
				"expires_at":         ch.String("expires_at"),
			},
		}), true

	case pgcdc.OpDelete:
		k, _ := n.cache.Keys.Delete(id)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.SecuritySubject(n.prefix, "key", "deleted"),
			Type:        event.EventType(n.prefix, "security", "key", "deleted"),
			CESubject:   fmt.Sprintf("security/keys/%d", id),
			Time:        n.txTime(tc, tc.tx.CommitTime),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "security",
			Verb:        "deleted",
			Actor:       n.cache.ResolveActor(k.UserID),
			Entity:      &event.Entity{Kind: "ssh_key", ID: id},
			Fields: map[string]any{
				"title":              k.Title,
				"type":               k.Type,
				"usage_type":         k.UsageType,
				"fingerprint_sha256": k.FingerprintSHA256,
			},
		}), true

	default:
		n.drop("keys", "update_ignored")
		return event.Envelope{}, false
	}
}

// Domain 6: Cluster Agent Tokens (<prefix>.security.kas_token.created / .revoked)
func (n *Normalizer) handleClusterAgentToken(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		n.cache.ClusterAgentTokens.Delete(id)
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.ClusterAgentTokens.GetWithOrigin(id)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.ClusterAgentTokenState{
		ID:        id,
		AgentID:   ch.Int64("agent_id"),
		ProjectID: ch.Int64("project_id"),
		Name:      ch.String("name"),
		Status:    ch.Int16("status"), // 0 = active, 1 = revoked
	}
	if cur.AgentID == 0 {
		cur.AgentID = prev.AgentID
	}
	if cur.ProjectID == 0 {
		cur.ProjectID = prev.ProjectID
	}
	if cur.Name == "" {
		cur.Name = prev.Name
	}
	n.cache.ClusterAgentTokens.Set(id, cur)

	var verb string
	var tr *event.Transition
	switch ch.Op {
	case pgcdc.OpInsert:
		verb = "created"
	case pgcdc.OpUpdate:
		if futureBoot {
			if cur.Status == 1 {
				verb = "revoked"
				tr = &event.Transition{From: "active", To: "revoked"}
			} else {
				n.drop("cluster_agent_tokens", "unchanged_state")
				return event.Envelope{}, false
			}
		} else if existed && prev.Status == cur.Status {
			n.drop("cluster_agent_tokens", "unchanged_state")
			return event.Envelope{}, false
		} else {
			if cur.Status == 1 {
				verb = "revoked"
			} else {
				verb = "created"
			}
			tr = &event.Transition{
				From: kasTokenStatusName(prev.Status),
				To:   kasTokenStatusName(cur.Status),
			}
		}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.SecuritySubject(n.prefix, "kas_token", verb),
		Type:        event.EventType(n.prefix, "security", "kas_token", verb),
		CESubject:   fmt.Sprintf("security/kas_tokens/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "security",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("created_by_user_id")),
		Entity:      n.projectEntity("cluster_agent_token", id, 0, cur.ProjectID, ""),
		Transition:  tr,
		Fields: map[string]any{
			"agent_id": cur.AgentID,
			"name":     cur.Name,
			"status":   kasTokenStatusName(cur.Status),
		},
	}), true
}

func kasTokenStatusName(status int16) string {
	switch status {
	case 0:
		return "active"
	case 1:
		return "revoked"
	default:
		return fmt.Sprintf("status_%d", status)
	}
}

// Domain 6: Members (<prefix>.admin.member.<added|updated|removed>)
func (n *Normalizer) handleMember(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	var cur cache.MemberState
	var verb string
	var tr *event.Transition

	switch ch.Op {
	case pgcdc.OpInsert:
		cur = cache.MemberState{
			ID:          id,
			SourceType:  ch.String("source_type"),
			SourceID:    ch.Int64("source_id"),
			UserID:      ch.Int64("user_id"),
			AccessLevel: ch.Int32("access_level"),
		}
		n.cache.Members.Set(id, cur)
		verb = "added"

	case pgcdc.OpUpdate:
		prev, existed, fromBoot := n.cache.Members.GetWithOrigin(id)
		futureBoot := tc.isFutureBootstrap(fromBoot)
		cur = cache.MemberState{
			ID:          id,
			SourceType:  ch.String("source_type"),
			SourceID:    ch.Int64("source_id"),
			UserID:      ch.Int64("user_id"),
			AccessLevel: ch.Int32("access_level"),
		}
		if cur.SourceType == "" {
			cur.SourceType = prev.SourceType
		}
		if cur.SourceID == 0 {
			cur.SourceID = prev.SourceID
		}
		if cur.UserID == 0 {
			cur.UserID = prev.UserID
		}
		n.cache.Members.Set(id, cur)
		if existed && !futureBoot && prev.AccessLevel == cur.AccessLevel {
			n.drop("members", "unchanged_state")
			return event.Envelope{}, false
		}
		verb = "updated"
		if existed && !futureBoot {
			tr = &event.Transition{
				From: accessLevelName(prev.AccessLevel),
				To:   accessLevelName(cur.AccessLevel),
			}
		}

	case pgcdc.OpDelete:
		cur, _ = n.cache.Members.Delete(id)
		verb = "removed"
	}

	sourcePath := ""
	switch cur.SourceType {
	case "Project":
		sourcePath = n.cache.ResolveProjectPath(cur.SourceID)
	case "Namespace":
		sourcePath = n.cache.ResolveNamespacePath(cur.SourceID)
	}

	targetUser := n.cache.ResolveActor(cur.UserID)
	actor := n.cache.ResolveActor(ch.Int64("created_by_id"))

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "member", verb),
		Type:        event.EventType(n.prefix, "admin", "member", verb),
		CESubject:   fmt.Sprintf("admin/members/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Actor:       actor,
		Entity:      &event.Entity{Kind: "member", ID: id},
		Transition:  tr,
		Fields: map[string]any{
			"source_type":  cur.SourceType,
			"source_path":  sourcePath,
			"target_user":  targetUser,
			"access_level": cur.AccessLevel,
			"role_name":    accessLevelName(cur.AccessLevel),
			"expires_at":   ch.String("expires_at"),
		},
	}), true
}

func accessLevelName(level int32) string {
	switch level {
	case 0:
		return "no_access"
	case 5:
		return "minimal_access"
	case 10:
		return "guest"
	case 15:
		return "planner"
	case 20:
		return "reporter"
	case 30:
		return "developer"
	case 40:
		return "maintainer"
	case 50:
		return "owner"
	case 60:
		return "admin"
	default:
		return fmt.Sprintf("level_%d", level)
	}
}

// Domain 6: Protected Branches (<prefix>.admin.protection.<created|updated|deleted>)
func (n *Normalizer) handleProtectedBranch(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	var cur cache.ProtectedBranchState
	var verb string
	switch ch.Op {
	case pgcdc.OpInsert:
		cur = cache.ProtectedBranchState{
			ID:                        id,
			ProjectID:                 ch.Int64("project_id"),
			Name:                      ch.String("name"),
			AllowForcePush:            ch.Bool("allow_force_push"),
			CodeOwnerApprovalRequired: ch.Bool("code_owner_approval_required"),
		}
		n.cache.ProtectedBranches.Set(id, cur)
		verb = "created"

	case pgcdc.OpUpdate:
		prev, _ := n.cache.ProtectedBranches.Get(id)
		cur = cache.ProtectedBranchState{
			ID:                        id,
			ProjectID:                 ch.Int64("project_id"),
			Name:                      ch.String("name"),
			AllowForcePush:            ch.Bool("allow_force_push"),
			CodeOwnerApprovalRequired: ch.Bool("code_owner_approval_required"),
		}
		if cur.ProjectID == 0 {
			cur.ProjectID = prev.ProjectID
		}
		if cur.Name == "" {
			cur.Name = prev.Name
		}
		n.cache.ProtectedBranches.Set(id, cur)
		verb = "updated"

	case pgcdc.OpDelete:
		cur, _ = n.cache.ProtectedBranches.Delete(id)
		verb = "deleted"
	}

	fields := map[string]any{
		"branch_pattern":               cur.Name,
		"allow_force_push":             cur.AllowForcePush,
		"code_owner_approval_required": cur.CodeOwnerApprovalRequired,
	}
	if pushLevels := tc.protPushLevels[id]; len(pushLevels) > 0 {
		fields["access_level"] = accessLevelName(pushLevels[0].Int32("access_level"))
	} else if mergeLevels := tc.protMergeLevels[id]; len(mergeLevels) > 0 {
		fields["access_level"] = accessLevelName(mergeLevels[0].Int32("access_level"))
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "protection", verb),
		Type:        event.EventType(n.prefix, "admin", "protection", verb),
		CESubject:   fmt.Sprintf("admin/protected_branches/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Entity:      n.projectEntity("protected_branch", id, 0, cur.ProjectID, "-/settings/repository"),
		Fields:      fields,
	}), true
}

func (n *Normalizer) handleProtectedBranchAccessLevel(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	pbID := ch.Int64("protected_branch_id")
	// If protected_branches itself changed in the same tx, handleProtectedBranch already covers it.
	for _, other := range tc.tx.Changes {
		if other.Table == "protected_branches" && other.Int64("id") == pbID {
			return event.Envelope{}, false
		}
	}
	pb, _ := n.cache.ProtectedBranches.Get(pbID)
	verb := "updated"
	kind := "push"
	if ch.Table == "protected_branch_merge_access_levels" {
		kind = "merge"
	}
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "protection", verb),
		Type:        event.EventType(n.prefix, "admin", "protection", verb),
		CESubject:   fmt.Sprintf("admin/protected_branches/%d", pbID),
		Time:        n.txTime(tc, tc.tx.CommitTime),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Entity:      n.projectEntity("protected_branch", pbID, 0, pb.ProjectID, "-/settings/repository"),
		Fields: map[string]any{
			"branch_pattern":               pb.Name,
			"allow_force_push":             pb.AllowForcePush,
			"code_owner_approval_required": pb.CodeOwnerApprovalRequired,
			"access_level_kind":            kind,
			"access_level":                 accessLevelName(ch.Int32("access_level")),
		},
	}), true
}

// Domain 6: CI Variables & Group Variables (<prefix>.admin.ci_variable.<created|updated|deleted>) — NO value
func (n *Normalizer) handleCIVariable(tc *txContext, ch pgcdc.RowChange, isGroup bool) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	store := n.cache.CIVariables
	ownerCol := "project_id"
	scopeKind := "project"
	if isGroup {
		store = n.cache.CIGroupVariables
		ownerCol = "group_id"
		scopeKind = "group"
	}

	var cur cache.CIVarState
	var verb string
	switch ch.Op {
	case pgcdc.OpInsert:
		cur = cache.CIVarState{
			ID:               id,
			OwnerID:          ch.Int64(ownerCol),
			Key:              ch.String("key"),
			EnvironmentScope: ch.String("environment_scope"),
			Protected:        ch.Bool("protected"),
			Masked:           ch.Bool("masked"),
			Hidden:           ch.Bool("hidden"),
		}
		store.Set(id, cur)
		verb = "created"

	case pgcdc.OpUpdate:
		prev, _ := store.Get(id)
		cur = cache.CIVarState{
			ID:               id,
			OwnerID:          ch.Int64(ownerCol),
			Key:              ch.String("key"),
			EnvironmentScope: ch.String("environment_scope"),
			Protected:        ch.Bool("protected"),
			Masked:           ch.Bool("masked"),
			Hidden:           ch.Bool("hidden"),
		}
		if cur.OwnerID == 0 {
			cur.OwnerID = prev.OwnerID
		}
		if cur.Key == "" {
			cur.Key = prev.Key
		}
		store.Set(id, cur)
		verb = "updated"

	case pgcdc.OpDelete:
		cur, _ = store.Delete(id)
		verb = "deleted"
	}

	var ent *event.Entity
	if isGroup {
		ent = &event.Entity{
			Kind:  "ci_group_variable",
			ID:    id,
			Group: n.cache.ResolveNamespacePath(cur.OwnerID),
		}
	} else {
		ent = n.projectEntity("ci_variable", id, 0, cur.OwnerID, "-/settings/ci_cd")
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "ci_variable", verb),
		Type:        event.EventType(n.prefix, "admin", "ci_variable", verb),
		CESubject:   fmt.Sprintf("admin/ci_variables/%s/%d", scopeKind, id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Entity:      ent,
		Fields: map[string]any{
			"scope":             scopeKind,
			"key":               cur.Key,
			"environment_scope": cur.EnvironmentScope,
			"protected":         cur.Protected,
			"masked":            cur.Masked,
			"hidden":            cur.Hidden,
		},
	}), true
}

// Domain 6: Webhooks (<prefix>.admin.web_hook.<created|updated|deleted>) — NO URL or token
func (n *Normalizer) handleWebHook(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	var cur cache.WebHookState
	var verb string
	switch ch.Op {
	case pgcdc.OpInsert:
		cur = cache.WebHookState{
			ID:        id,
			ProjectID: ch.Int64("project_id"),
			GroupID:   ch.Int64("group_id"),
			Type:      ch.String("type"),
			Name:      ch.String("name"),
		}
		n.cache.WebHooks.Set(id, cur)
		verb = "created"
	case pgcdc.OpUpdate:
		prev, _ := n.cache.WebHooks.Get(id)
		cur = cache.WebHookState{
			ID:        id,
			ProjectID: ch.Int64("project_id"),
			GroupID:   ch.Int64("group_id"),
			Type:      ch.String("type"),
			Name:      ch.String("name"),
		}
		if cur.ProjectID == 0 {
			cur.ProjectID = prev.ProjectID
		}
		if cur.GroupID == 0 {
			cur.GroupID = prev.GroupID
		}
		if cur.Type == "" {
			cur.Type = prev.Type
		}
		if cur.Name == "" {
			cur.Name = prev.Name
		}
		n.cache.WebHooks.Set(id, cur)
		verb = "updated"
	case pgcdc.OpDelete:
		cur, _ = n.cache.WebHooks.Delete(id)
		verb = "deleted"
	}

	var enabledEvents []string
	eventFlagCols := []string{
		"push_events", "issues_events", "merge_requests_events", "tag_push_events",
		"note_events", "pipeline_events", "job_events", "deployment_events",
		"releases_events", "member_events", "project_events",
	}
	for _, col := range eventFlagCols {
		if ch.Bool(col) {
			enabledEvents = append(enabledEvents, col)
		}
	}

	var ent *event.Entity
	if cur.ProjectID > 0 {
		ent = n.projectEntity("web_hook", id, 0, cur.ProjectID, "-/hooks")
	} else {
		ent = &event.Entity{
			Kind:  "web_hook",
			ID:    id,
			Group: n.cache.ResolveNamespacePath(cur.GroupID),
		}
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "web_hook", verb),
		Type:        event.EventType(n.prefix, "admin", "web_hook", verb),
		CESubject:   fmt.Sprintf("admin/web_hooks/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Entity:      ent,
		Fields: map[string]any{
			"type":           cur.Type,
			"name":           cur.Name,
			"enabled_events": enabledEvents,
		},
	}), true
}

// Domain 6: CI/Security Project Settings (<prefix>.admin.ci_settings.updated)
func (n *Normalizer) handleProjectSettings(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	projectID := ch.Int64("project_id")
	if projectID <= 0 || ch.Op == pgcdc.OpDelete {
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.ProjectSettings.GetWithOrigin(projectID)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.ProjectSettingsState{
		ProjectID:                 projectID,
		AllowMergeWithoutPipeline: ch.Bool("allow_merge_without_pipeline"),
		RunnerRegistrationEnabled: ch.Bool("runner_registration_enabled"),
	}
	n.cache.ProjectSettings.Set(projectID, cur)

	if ch.Op != pgcdc.OpUpdate || (!futureBoot && (!existed || prev == cur)) {
		n.drop("project_settings", "unchanged_state")
		return event.Envelope{}, false
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "ci_settings", "updated"),
		Type:        event.EventType(n.prefix, "admin", "ci_settings", "updated"),
		CESubject:   fmt.Sprintf("admin/projects/%d/ci_settings", projectID),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        "updated",
		Entity:      n.projectEntity("project_settings", projectID, 0, projectID, "-/settings/ci_cd"),
		Fields: map[string]any{
			"allow_merge_without_pipeline": cur.AllowMergeWithoutPipeline,
			"runner_registration_enabled":  cur.RunnerRegistrationEnabled,
		},
	}), true
}

func (n *Normalizer) handleProjectCICDSettings(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	projectID := ch.Int64("project_id")
	if projectID <= 0 || ch.Op == pgcdc.OpDelete {
		return event.Envelope{}, false
	}

	prev, existed, fromBoot := n.cache.ProjectCICDSettings.GetWithOrigin(projectID)
	futureBoot := tc.isFutureBootstrap(fromBoot)
	cur := cache.ProjectCICDSettingsState{
		ProjectID:                              projectID,
		JobTokenScopeEnabled:                   ch.Bool("job_token_scope_enabled"),
		InboundJobTokenScopeEnabled:            ch.Bool("inbound_job_token_scope_enabled"),
		MergeTrainsEnabled:                     ch.Bool("merge_trains_enabled"),
		MergePipelinesEnabled:                  ch.Bool("merge_pipelines_enabled"),
		AllowForkPipelinesToRunInParentProject: ch.Bool("allow_fork_pipelines_to_run_in_parent_project"),
	}
	n.cache.ProjectCICDSettings.Set(projectID, cur)

	if ch.Op != pgcdc.OpUpdate || (!futureBoot && (!existed || prev == cur)) {
		n.drop("project_ci_cd_settings", "unchanged_state")
		return event.Envelope{}, false
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "ci_settings", "updated"),
		Type:        event.EventType(n.prefix, "admin", "ci_settings", "updated"),
		CESubject:   fmt.Sprintf("admin/projects/%d/ci_settings", projectID),
		Time:        n.txTime(tc, tc.tx.CommitTime),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        "updated",
		Entity:      n.projectEntity("project_ci_cd_settings", projectID, 0, projectID, "-/settings/ci_cd"),
		Fields: map[string]any{
			"job_token_scope_enabled":                       cur.JobTokenScopeEnabled,
			"inbound_job_token_scope_enabled":               cur.InboundJobTokenScopeEnabled,
			"merge_trains_enabled":                          cur.MergeTrainsEnabled,
			"merge_pipelines_enabled":                       cur.MergePipelinesEnabled,
			"allow_fork_pipelines_to_run_in_parent_project": cur.AllowForkPipelinesToRunInParentProject,
		},
	}), true
}

// Domain 6: Projects (<prefix>.admin.project.<created|updated|deleted>)
func (n *Normalizer) handleProject(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	var cur cache.Project
	var verb string
	switch ch.Op {
	case pgcdc.OpInsert:
		existing, _ := n.cache.Projects.Get(id)
		cur = existing
		cur.ID = id
		cur.Name = ch.String("name")
		cur.Path = ch.String("path")
		cur.NamespaceID = ch.Int64("namespace_id")
		cur.VisibilityLevel = ch.Int32("visibility_level")
		cur.Archived = ch.Bool("archived")
		cur.PendingDelete = ch.Bool("pending_delete")
		n.cache.Projects.Set(id, cur)
		verb = "created"

	case pgcdc.OpUpdate:
		prev, existed := n.cache.Projects.Get(id)
		cur = prev
		cur.ID = id
		if ch.HasNonNull("name") {
			cur.Name = ch.String("name")
		}
		if ch.HasNonNull("path") {
			cur.Path = ch.String("path")
		}
		if v := ch.Int64("namespace_id"); v > 0 {
			cur.NamespaceID = v
		}
		if ch.HasNonNull("visibility_level") {
			cur.VisibilityLevel = ch.Int32("visibility_level")
		}
		if ch.HasNonNull("archived") {
			cur.Archived = ch.Bool("archived")
		}
		if ch.HasNonNull("pending_delete") {
			cur.PendingDelete = ch.Bool("pending_delete")
		}
		n.cache.Projects.Set(id, cur)

		changed := existed && (prev.Archived != cur.Archived ||
			prev.VisibilityLevel != cur.VisibilityLevel ||
			prev.PendingDelete != cur.PendingDelete)
		if !changed {
			n.drop("projects", "unchanged_state")
			return event.Envelope{}, false
		}
		verb = "updated"

	case pgcdc.OpDelete:
		cur, _ = n.cache.Projects.Delete(id)
		verb = "deleted"
	}

	return n.projectEvent(tc, cur, verb, n.txTime(tc, ch.Time("updated_at")), n.cache.ResolveActor(ch.Int64("creator_id"))), true
}

// A project's path changes when it is renamed or transferred, or when that happens to a
// group above it. GitLab then rewrites the project's row in `routes` in every case, while
// its row in `projects` may not change at all.
func (n *Normalizer) handleProjectRoute(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("source_id")
	previous, moved := tc.movedFrom[id]
	if ch.String("source_type") != "Project" || !moved {
		n.drop("routes", "unchanged_state")
		return event.Envelope{}, false
	}
	delete(tc.movedFrom, id)
	cur, _ := n.cache.Projects.Get(id)
	ev := n.projectEvent(tc, cur, "updated", n.txTime(tc, ch.Time("updated_at")), nil)
	ev.Data["previous_path"] = previous
	return ev, true
}

func (n *Normalizer) projectEvent(tc *txContext, cur cache.Project, verb string, at time.Time, actor *event.Actor) event.Envelope {
	id := cur.ID
	fullPath := cur.FullPath
	if fullPath == "" {
		fullPath = n.cache.ResolveProjectPath(id)
	}
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "project", verb),
		Type:        event.EventType(n.prefix, "admin", "project", verb),
		CESubject:   fmt.Sprintf("admin/projects/%d", id),
		Time:        at,
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Actor:       actor,
		Entity:      &event.Entity{Kind: "project", ID: id, ProjectID: id, Project: fullPath, Group: event.GroupFromProjectPath(fullPath)},
		Fields: map[string]any{
			"path":             fullPath,
			"visibility_level": visibilityName(cur.VisibilityLevel),
			"archived":         cur.Archived,
			"pending_delete":   cur.PendingDelete,
		},
	})
}

func visibilityName(v int32) string {
	switch v {
	case 0:
		return "private"
	case 10:
		return "internal"
	case 20:
		return "public"
	default:
		return fmt.Sprintf("visibility_%d", v)
	}
}

// Domain 6: Groups (<prefix>.admin.group.<created|deleted>)
func (n *Normalizer) handleNamespace(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	switch ch.Op {
	case pgcdc.OpInsert:
		existing, _ := n.cache.Namespaces.Get(id)
		cur := existing
		cur.ID = id
		cur.Name = ch.String("name")
		cur.Path = ch.String("path")
		cur.Type = ch.String("type")
		cur.ParentID = ch.Int64("parent_id")
		cur.VisibilityLevel = ch.Int32("visibility_level")
		n.cache.Namespaces.Set(id, cur)
		if cur.Type != "Group" {
			n.drop("namespaces", "non_group_namespace")
			return event.Envelope{}, false
		}
		fullPath := n.cache.ResolveNamespacePath(id)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.AdminSubject(n.prefix, "group", "created"),
			Type:        event.EventType(n.prefix, "admin", "group", "created"),
			CESubject:   fmt.Sprintf("admin/groups/%d", id),
			Time:        n.txTime(tc, ch.Time("created_at")),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "admin",
			Verb:        "created",
			Actor:       n.cache.ResolveActor(ch.Int64("owner_id")),
			Entity:      &event.Entity{Kind: "group", ID: id, Group: fullPath},
			Fields: map[string]any{
				"path":             fullPath,
				"visibility_level": visibilityName(cur.VisibilityLevel),
				"parent_id":        cur.ParentID,
			},
		}), true

	case pgcdc.OpUpdate:
		prev, _ := n.cache.Namespaces.Get(id)
		cur := prev
		cur.ID = id
		if ch.HasNonNull("name") {
			cur.Name = ch.String("name")
		}
		if ch.HasNonNull("path") {
			cur.Path = ch.String("path")
		}
		if ch.HasNonNull("type") {
			cur.Type = ch.String("type")
		}
		if ch.HasNonNull("parent_id") {
			cur.ParentID = ch.Int64("parent_id")
		}
		if ch.HasNonNull("visibility_level") {
			cur.VisibilityLevel = ch.Int32("visibility_level")
		}
		n.cache.Namespaces.Set(id, cur)
		n.drop("namespaces", "update_cached_only")
		return event.Envelope{}, false

	case pgcdc.OpDelete:
		cur, _ := n.cache.Namespaces.Delete(id)
		if cur.Type != "" && cur.Type != "Group" {
			n.drop("namespaces", "non_group_namespace")
			return event.Envelope{}, false
		}
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.AdminSubject(n.prefix, "group", "deleted"),
			Type:        event.EventType(n.prefix, "admin", "group", "deleted"),
			CESubject:   fmt.Sprintf("admin/groups/%d", id),
			Time:        n.txTime(tc, tc.tx.CommitTime),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "admin",
			Verb:        "deleted",
			Entity:      &event.Entity{Kind: "group", ID: id, Group: cur.FullPath},
			Fields: map[string]any{
				"path":             cur.FullPath,
				"visibility_level": visibilityName(cur.VisibilityLevel),
				"parent_id":        cur.ParentID,
			},
		}), true
	}

	return event.Envelope{}, false
}

// Domain 6: Runners (<prefix>.admin.runner.<registered|updated|deleted>) — NO token_encrypted
func (n *Normalizer) handleRunner(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}

	var cur cache.RunnerState
	var verb string
	switch ch.Op {
	case pgcdc.OpInsert:
		cur = cache.RunnerState{
			ID:     id,
			Name:   ch.String("name"),
			Active: ch.Bool("active"),
			Locked: ch.Bool("locked"),
		}
		n.cache.Runners.Set(id, cur)
		verb = "registered"

	case pgcdc.OpUpdate:
		prev, existed, fromBoot := n.cache.Runners.GetWithOrigin(id)
		futureBoot := tc.isFutureBootstrap(fromBoot)
		cur = cache.RunnerState{
			ID:     id,
			Name:   ch.String("name"),
			Active: ch.Bool("active"),
			Locked: ch.Bool("locked"),
		}
		if cur.Name == "" {
			cur.Name = prev.Name
		}
		n.cache.Runners.Set(id, cur)
		if !futureBoot && (!existed || (prev.Active == cur.Active && prev.Locked == cur.Locked)) {
			n.drop("instance_type_ci_runners", "unchanged_state")
			return event.Envelope{}, false
		}
		verb = "updated"

	case pgcdc.OpDelete:
		cur, _ = n.cache.Runners.Delete(id)
		verb = "deleted"
	}

	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "runner", verb),
		Type:        event.EventType(n.prefix, "admin", "runner", verb),
		CESubject:   fmt.Sprintf("admin/runners/%d", id),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Actor:       n.cache.ResolveActor(ch.Int64("creator_id")),
		Entity:      &event.Entity{Kind: "runner", ID: id},
		Fields: map[string]any{
			"runner_id": id,
			"name":      cur.Name,
			"active":    cur.Active,
			"locked":    cur.Locked,
		},
	}), true
}

func (n *Normalizer) handleRunnerMachine(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	id := ch.Int64("id")
	if id <= 0 {
		return event.Envelope{}, false
	}
	if ch.Op == pgcdc.OpDelete {
		cur, _ := n.cache.RunnerMachines.Delete(id)
		r, _ := n.cache.Runners.Get(cur.RunnerID)
		return event.New(event.BuildParams{
			ID:          n.nextID(tc),
			SourceURL:   n.externalURL,
			SourceKind:  "pg",
			NATSSubject: event.AdminSubject(n.prefix, "runner", "deleted"),
			Type:        event.EventType(n.prefix, "admin", "runner", "deleted"),
			CESubject:   fmt.Sprintf("admin/runners/%d", cur.RunnerID),
			Time:        n.txTime(tc, tc.tx.CommitTime),
			Sequence:    int64(tc.tx.FinalLSN),
			Domain:      "admin",
			Verb:        "deleted",
			Entity:      &event.Entity{Kind: "runner", ID: cur.RunnerID},
			Fields: map[string]any{
				"runner_id":     cur.RunnerID,
				"name":          r.Name,
				"version":       cur.Version,
				"platform":      cur.Platform,
				"architecture":  cur.Architecture,
				"executor_type": cur.ExecutorType,
			},
		}), true
	}

	prev, existed := n.cache.RunnerMachines.Get(id)
	cur := cache.RunnerMachineState{
		ID:           id,
		RunnerID:     ch.Int64("runner_id"),
		Version:      ch.String("version"),
		Platform:     ch.String("platform"),
		Architecture: ch.String("architecture"),
		ExecutorType: ch.Int16("executor_type"),
	}
	if cur.RunnerID == 0 {
		cur.RunnerID = prev.RunnerID
	}
	n.cache.RunnerMachines.Set(id, cur)

	// Drops frequent contacted_at heartbeat updates! Emit only on INSERT or version change.
	var verb string
	if ch.Op == pgcdc.OpInsert {
		verb = "registered"
	} else if existed && prev.Version != cur.Version {
		verb = "updated"
	} else {
		n.drop("instance_type_ci_runner_machines", "unchanged_state")
		return event.Envelope{}, false
	}

	r, _ := n.cache.Runners.Get(cur.RunnerID)
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "runner", verb),
		Type:        event.EventType(n.prefix, "admin", "runner", verb),
		CESubject:   fmt.Sprintf("admin/runners/%d", cur.RunnerID),
		Time:        n.txTime(tc, ch.Time("updated_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        verb,
		Entity:      &event.Entity{Kind: "runner", ID: cur.RunnerID},
		Fields: map[string]any{
			"runner_id":     cur.RunnerID,
			"name":          r.Name,
			"active":        r.Active,
			"locked":        r.Locked,
			"version":       cur.Version,
			"platform":      cur.Platform,
			"architecture":  cur.Architecture,
			"executor_type": cur.ExecutorType,
		},
	}), true
}

// Domain 6: Audit Events (<prefix>.admin.audit.recorded)
func (n *Normalizer) handleAuditEvent(tc *txContext, ch pgcdc.RowChange) (event.Envelope, bool) {
	if ch.Op != pgcdc.OpInsert {
		n.drop("audit_events", "non_insert")
		return event.Envelope{}, false
	}

	id := ch.Int64("id")
	authorID := ch.Int64("author_id")
	return event.New(event.BuildParams{
		ID:          n.nextID(tc),
		SourceURL:   n.externalURL,
		SourceKind:  "pg",
		NATSSubject: event.AdminSubject(n.prefix, "audit", "recorded"),
		Type:        event.EventType(n.prefix, "admin", "audit", "recorded"),
		CESubject:   fmt.Sprintf("admin/audit_events/%d", id),
		Time:        n.txTime(tc, ch.Time("created_at")),
		Sequence:    int64(tc.tx.FinalLSN),
		Domain:      "admin",
		Verb:        "recorded",
		Actor:       n.cache.ResolveActor(authorID),
		Entity:      &event.Entity{Kind: "audit_event", ID: id},
		Fields: map[string]any{
			"author_id":   authorID,
			"entity_id":   ch.Int64("entity_id"),
			"entity_type": ch.String("entity_type"),
			"details":     ch.String("details"),
		},
	}), true
}
