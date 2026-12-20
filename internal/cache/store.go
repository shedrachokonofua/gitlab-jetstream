package cache

import (
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/shedrachokonofua/gitlab-jetstream/internal/event"
	"github.com/shedrachokonofua/gitlab-jetstream/internal/metrics"
)

// User holds non-sensitive identity metadata from GitLab's `users` table.
type User struct {
	ID       int64
	Username string
	Name     string
	UserType int16
}

// ToActor converts a cached User to a CloudEvents Actor.
func (u User) ToActor() *event.Actor {
	return event.NewActor(u.ID, u.Username, u.Name, u.UserType)
}

// Namespace holds cached group/user namespace metadata.
type Namespace struct {
	ID              int64
	Name            string
	Path            string
	Type            string
	ParentID        int64
	FullPath        string
	VisibilityLevel int32
}

// Project holds cached project metadata and transition fields.
type Project struct {
	ID              int64
	NamespaceID     int64
	Name            string
	Path            string
	FullPath        string
	VisibilityLevel int32
	Archived        bool
	PendingDelete   bool
}

// Label holds cached label metadata.
type Label struct {
	ID    int64
	Title string
	Color string
}

// Environment holds cached deployment environment metadata.
type Environment struct {
	ID          int64
	ProjectID   int64
	Name        string
	ExternalURL string
	Tier        int16
}

// MRState tracks merge request metadata and state for transition detection & enrichment.
type MRState struct {
	ID             int64
	IID            int64
	ProjectID      int64
	Title          string
	SourceBranch   string
	TargetBranch   string
	Draft          bool
	Squash         bool
	StateID        int16
	MergeCommitSHA string
	AuthorID       int64
	DiffCount      int
	AddedLines     int64
	RemovedLines   int64
	CommitsCount   int64
	ClosingIssues  []int64
}

// IssueState tracks issue metadata and state.
type IssueState struct {
	ID             int64
	IID            int64
	ProjectID      int64
	Title          string
	StateID        int16
	Confidential   bool
	WorkItemTypeID int64
	AuthorID       int64
}

// NoteState tracks discussion note state for resolution transitions.
type NoteState struct {
	ID           int64
	ProjectID    int64
	NoteableType string
	NoteableID   int64
	DiscussionID string
	Resolved     bool
}

// PipelineState tracks last observed pipeline status to suppress unchanged churn.
type PipelineState struct {
	ID        int64
	ProjectID int64
	Status    string
	Ref       string
	SHA       string
}

// CIRefState tracks branch/tag health status in ci_refs.
type CIRefState struct {
	ID        int64
	ProjectID int64
	Status    int16
	RefPath   string
}

// CIUnitTest holds cached unit test metadata for ci_unit_test_failures enrichment.
type CIUnitTest struct {
	ID        int64
	ProjectID int64
	SuiteName string
	Name      string
	KeyHash   string
}

// DeploymentState tracks deployment status transitions.
type DeploymentState struct {
	ID            int64
	ProjectID     int64
	EnvironmentID int64
	Status        int16
	Ref           string
	SHA           string
}

// TerraformState tracks Terraform state name and lock state.
type TerraformState struct {
	ID        int64
	ProjectID int64
	Name      string
	LockXID   string
}

// PackageState tracks package metadata and status.
type PackageState struct {
	ID          int64
	ProjectID   int64
	Name        string
	Version     string
	PackageType int16
	Status      int16
}

// RemoteMirrorState tracks remote mirror update_status transitions.
type RemoteMirrorState struct {
	ID                    int64
	ProjectID             int64
	RemoteName            string
	UpdateStatus          string
	OnlyProtectedBranches bool
}

// PATState tracks personal access token metadata (never token_digest).
type PATState struct {
	ID      int64
	UserID  int64
	Name    string
	Revoked bool
}

// OAuthTokenState tracks OAuth access token metadata (never token/refresh_token).
type OAuthTokenState struct {
	ID              int64
	ResourceOwnerID int64
	ApplicationID   int64
	Revoked         bool
}

// ClusterAgentTokenState tracks KAS agent token status (never token_encrypted).
type ClusterAgentTokenState struct {
	ID        int64
	AgentID   int64
	ProjectID int64
	Name      string
	Status    int16
}

// MemberState tracks membership metadata for updates and deletes.
type MemberState struct {
	ID          int64
	SourceType  string
	SourceID    int64
	UserID      int64
	AccessLevel int32
}

// ProtectedBranchState tracks protected branch rules for updates and deletes.
type ProtectedBranchState struct {
	ID                        int64
	ProjectID                 int64
	Name                      string
	AllowForcePush            bool
	CodeOwnerApprovalRequired bool
}

// MRReviewerState tracks reviewer review-state transitions.
type MRReviewerState struct {
	ID             int64
	MergeRequestID int64
	UserID         int64
	State          int16
}

// ProjectSettingsState tracks security-relevant toggles on project_settings.
type ProjectSettingsState struct {
	ProjectID                 int64
	AllowMergeWithoutPipeline bool
	RunnerRegistrationEnabled bool
}

// ProjectCICDSettingsState tracks security-relevant toggles on project_ci_cd_settings.
type ProjectCICDSettingsState struct {
	ProjectID                              int64
	JobTokenScopeEnabled                   bool
	InboundJobTokenScopeEnabled            bool
	MergeTrainsEnabled                     bool
	MergePipelinesEnabled                  bool
	AllowForkPipelinesToRunInParentProject bool
}

// RunnerState tracks runner active/locked metadata (never token_encrypted).
type RunnerState struct {
	ID     int64
	Name   string
	Active bool
	Locked bool
}

// RunnerMachineState tracks runner machine version/executor metadata.
type RunnerMachineState struct {
	ID           int64
	RunnerID     int64
	Version      string
	Platform     string
	Architecture string
	ExecutorType int16
}

// GPGSignatureState tracks commit signature verification status.
type GPGSignatureState struct {
	ID                 int64
	ProjectID          int64
	VerificationStatus int16
}

// ApprovalState tracks MR approval records so DELETE events retain MR/user/project context.
type ApprovalState struct {
	ID             int64
	MergeRequestID int64
	UserID         int64
	ProjectID      int64
	PatchIDSHA     string
}

// KeyState tracks SSH/deploy key metadata (never public key material) for DELETE enrichment.
type KeyState struct {
	ID                int64
	UserID            int64
	Title             string
	Type              string
	UsageType         int16
	FingerprintSHA256 string
}

// CIVarState tracks CI variable metadata (never encrypted_value*) for DELETE enrichment.
type CIVarState struct {
	ID               int64
	OwnerID          int64
	Key              string
	EnvironmentScope string
	Protected        bool
	Masked           bool
	Hidden           bool
}

// WebHookState tracks webhook metadata (never URL/token) for DELETE enrichment.
type WebHookState struct {
	ID        int64
	ProjectID int64
	GroupID   int64
	Type      string
	Name      string
}

// Store holds all bounded metadata and transition caches for gitlab-stream.
type Store struct {
	bootstrapLSN        atomic.Uint64
	Users               *BoundedMap[int64, User]
	Namespaces          *BoundedMap[int64, Namespace]
	Projects            *BoundedMap[int64, Project]
	Labels              *BoundedMap[int64, Label]
	Environments        *BoundedMap[int64, Environment]
	MergeRequests       *BoundedMap[int64, MRState]
	Issues              *BoundedMap[int64, IssueState]
	Notes               *BoundedMap[int64, NoteState]
	Pipelines           *BoundedMap[int64, PipelineState]
	Builds              *BoundedMap[int64, string]
	CIRefs              *BoundedMap[int64, CIRefState]
	CIUnitTests         *BoundedMap[int64, CIUnitTest]
	Deployments         *BoundedMap[int64, DeploymentState]
	TerraformStates     *BoundedMap[int64, TerraformState]
	Packages            *BoundedMap[int64, PackageState]
	RemoteMirrors       *BoundedMap[int64, RemoteMirrorState]
	PATs                *BoundedMap[int64, PATState]
	OAuthTokens         *BoundedMap[int64, OAuthTokenState]
	ClusterAgentTokens  *BoundedMap[int64, ClusterAgentTokenState]
	Members             *BoundedMap[int64, MemberState]
	ProtectedBranches   *BoundedMap[int64, ProtectedBranchState]
	MRReviewers         *BoundedMap[int64, MRReviewerState]
	ProjectSettings     *BoundedMap[int64, ProjectSettingsState]
	ProjectCICDSettings *BoundedMap[int64, ProjectCICDSettingsState]
	Runners             *BoundedMap[int64, RunnerState]
	RunnerMachines      *BoundedMap[int64, RunnerMachineState]
	GPGSignatures       *BoundedMap[int64, GPGSignatureState]
	Approvals           *BoundedMap[int64, ApprovalState]
	Keys                *BoundedMap[int64, KeyState]
	CIVariables         *BoundedMap[int64, CIVarState]
	CIGroupVariables    *BoundedMap[int64, CIVarState]
	WebHooks            *BoundedMap[int64, WebHookState]
}

// NewStore creates a Store where every kind is bounded to maxPerKind entries.
func NewStore(maxPerKind int, m *metrics.Metrics) *Store {
	gauge := func(kind string) func(int) {
		if m == nil {
			return nil
		}
		return func(n int) {
			m.CacheEntities.WithLabelValues(kind).Set(float64(n))
		}
	}

	return &Store{
		Users:               NewBoundedMap[int64, User](maxPerKind, gauge("users")),
		Namespaces:          NewBoundedMap[int64, Namespace](maxPerKind, gauge("namespaces")),
		Projects:            NewBoundedMap[int64, Project](maxPerKind, gauge("projects")),
		Labels:              NewBoundedMap[int64, Label](maxPerKind, gauge("labels")),
		Environments:        NewBoundedMap[int64, Environment](maxPerKind, gauge("environments")),
		MergeRequests:       NewBoundedMap[int64, MRState](maxPerKind, gauge("merge_requests")),
		Issues:              NewBoundedMap[int64, IssueState](maxPerKind, gauge("issues")),
		Notes:               NewBoundedMap[int64, NoteState](maxPerKind, gauge("notes")),
		Pipelines:           NewBoundedMap[int64, PipelineState](maxPerKind, gauge("pipelines")),
		Builds:              NewBoundedMap[int64, string](maxPerKind, gauge("builds")),
		CIRefs:              NewBoundedMap[int64, CIRefState](maxPerKind, gauge("ci_refs")),
		CIUnitTests:         NewBoundedMap[int64, CIUnitTest](maxPerKind, gauge("ci_unit_tests")),
		Deployments:         NewBoundedMap[int64, DeploymentState](maxPerKind, gauge("deployments")),
		TerraformStates:     NewBoundedMap[int64, TerraformState](maxPerKind, gauge("terraform_states")),
		Packages:            NewBoundedMap[int64, PackageState](maxPerKind, gauge("packages")),
		RemoteMirrors:       NewBoundedMap[int64, RemoteMirrorState](maxPerKind, gauge("remote_mirrors")),
		PATs:                NewBoundedMap[int64, PATState](maxPerKind, gauge("personal_access_tokens")),
		OAuthTokens:         NewBoundedMap[int64, OAuthTokenState](maxPerKind, gauge("oauth_access_tokens")),
		ClusterAgentTokens:  NewBoundedMap[int64, ClusterAgentTokenState](maxPerKind, gauge("cluster_agent_tokens")),
		Members:             NewBoundedMap[int64, MemberState](maxPerKind, gauge("members")),
		ProtectedBranches:   NewBoundedMap[int64, ProtectedBranchState](maxPerKind, gauge("protected_branches")),
		MRReviewers:         NewBoundedMap[int64, MRReviewerState](maxPerKind, gauge("mr_reviewers")),
		ProjectSettings:     NewBoundedMap[int64, ProjectSettingsState](maxPerKind, gauge("project_settings")),
		ProjectCICDSettings: NewBoundedMap[int64, ProjectCICDSettingsState](maxPerKind, gauge("project_ci_cd_settings")),
		Runners:             NewBoundedMap[int64, RunnerState](maxPerKind, gauge("runners")),
		RunnerMachines:      NewBoundedMap[int64, RunnerMachineState](maxPerKind, gauge("runner_machines")),
		GPGSignatures:       NewBoundedMap[int64, GPGSignatureState](maxPerKind, gauge("gpg_signatures")),
		Approvals:           NewBoundedMap[int64, ApprovalState](maxPerKind, gauge("approvals")),
		Keys:                NewBoundedMap[int64, KeyState](maxPerKind, gauge("keys")),
		CIVariables:         NewBoundedMap[int64, CIVarState](maxPerKind, gauge("ci_variables")),
		CIGroupVariables:    NewBoundedMap[int64, CIVarState](maxPerKind, gauge("ci_group_variables")),
		WebHooks:            NewBoundedMap[int64, WebHookState](maxPerKind, gauge("web_hooks")),
	}
}

// SetBootstrapLSN records the PostgreSQL WAL LSN upper bound of the most recent
// REPEATABLE READ bootstrap snapshot. Any WAL transaction with FinalLSN <= BootstrapLSN
// is replaying history that may already be reflected in bootstrapped cache entries.
func (s *Store) SetBootstrapLSN(lsn uint64) {
	s.bootstrapLSN.Store(lsn)
}

// BootstrapLSN returns the WAL LSN recorded when the cache was last bootstrapped.
func (s *Store) BootstrapLSN() uint64 {
	return s.bootstrapLSN.Load()
}

// ResolveActor looks up userID in the user cache. If unknown but non-zero, returns a minimal Actor.
func (s *Store) ResolveActor(userID int64) *event.Actor {
	if userID <= 0 {
		return nil
	}
	if u, ok := s.Users.Get(userID); ok {
		return u.ToActor()
	}
	return &event.Actor{ID: userID}
}

// ResolveProjectPath resolves the full slash path (e.g. "acme/platform/api") for a project ID.
func (s *Store) ResolveProjectPath(projectID int64) string {
	if projectID <= 0 {
		return "unknown"
	}
	p, ok := s.Projects.Get(projectID)
	if !ok {
		return fmt.Sprintf("project-%d", projectID)
	}
	if p.FullPath != "" {
		return p.FullPath
	}
	if nsPath := s.ResolveNamespacePath(p.NamespaceID); nsPath != "" && p.Path != "" {
		return nsPath + "/" + p.Path
	}
	if p.Path != "" {
		return p.Path
	}
	return fmt.Sprintf("project-%d", projectID)
}

// ResolveNamespacePath resolves the full slash path (e.g. "acme/platform") for a namespace ID.
func (s *Store) ResolveNamespacePath(namespaceID int64) string {
	if namespaceID <= 0 {
		return ""
	}
	ns, ok := s.Namespaces.Get(namespaceID)
	if !ok {
		return ""
	}
	if ns.FullPath != "" {
		return ns.FullPath
	}
	var parts []string
	seen := make(map[int64]struct{}, 8)
	curr := ns
	for {
		if _, loop := seen[curr.ID]; loop {
			break
		}
		seen[curr.ID] = struct{}{}
		if curr.FullPath != "" {
			parts = append(parts, curr.FullPath)
			break
		}
		if curr.Path != "" {
			parts = append(parts, curr.Path)
		}
		if curr.ParentID <= 0 {
			break
		}
		parent, ok := s.Namespaces.Get(curr.ParentID)
		if !ok {
			break
		}
		curr = parent
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "/")
}

// ApplyRoute updates the cached FullPath of a Project or Namespace from a `routes` row,
// preserving whether the underlying entity originated from a bootstrap snapshot.
func (s *Store) ApplyRoute(sourceType string, sourceID int64, fullPath string) {
	if sourceID <= 0 || fullPath == "" {
		return
	}
	switch sourceType {
	case "Project":
		p, ok, fromBoot := s.Projects.GetWithOrigin(sourceID)
		if !ok {
			p = Project{ID: sourceID}
		}
		p.FullPath = fullPath
		if ok && fromBoot {
			s.Projects.SetBootstrapped(sourceID, p)
		} else {
			s.Projects.Set(sourceID, p)
		}
	case "Namespace":
		ns, ok, fromBoot := s.Namespaces.GetWithOrigin(sourceID)
		if !ok {
			ns = Namespace{ID: sourceID}
		}
		ns.FullPath = fullPath
		if ok && fromBoot {
			s.Namespaces.SetBootstrapped(sourceID, ns)
		} else {
			s.Namespaces.Set(sourceID, ns)
		}
	}
}
