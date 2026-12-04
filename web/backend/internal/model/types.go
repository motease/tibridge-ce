// Copyright 2026 TenSafe, Inc.

package model

type Health struct {
	Status    string `json:"status"`
	Version   string `json:"version"`
	BuildTime string `json:"buildTime"`
}

type RoleRef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type User struct {
	ID                 string    `json:"id"`
	Username           string    `json:"username"`
	DisplayName        string    `json:"displayName"`
	Email              string    `json:"email"`
	Status             string    `json:"status"`
	MustChangePassword bool      `json:"mustChangePassword"`
	PasswordChangedAt  string    `json:"passwordChangedAt,omitempty"`
	MFAEnabled         bool      `json:"mfaEnabled"`
	MFAEnrolledAt      string    `json:"mfaEnrolledAt,omitempty"`
	LastLoginAt        string    `json:"lastLoginAt,omitempty"`
	LockedUntil        string    `json:"lockedUntil,omitempty"`
	FailedLogins       int       `json:"failedLogins"`
	Roles              []RoleRef `json:"roles"`
	Permissions        []string  `json:"permissions"`
}

type UserAccount struct {
	User         User   `json:"user"`
	PasswordHash string `json:"passwordHash"`
	MFASecret    string `json:"-"`
}

type PasswordHistory struct {
	UserID       string `json:"userId"`
	PasswordHash string `json:"passwordHash"`
	ChangedAt    string `json:"changedAt"`
	ChangedBy    string `json:"changedBy"`
	Reason       string `json:"reason"`
}

type Role struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Description string   `json:"description"`
	Permissions []string `json:"permissions"`
}

type AuthProvider struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Type        string `json:"type"`
	Status      string `json:"status"`
	Description string `json:"description"`
}

type PermissionItem struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Description      string `json:"description"`
	Permission       string `json:"permission"`
	Layer            string `json:"layer,omitempty"`
	Plane            string `json:"plane,omitempty"`
	Risk             string `json:"risk,omitempty"`
	ApprovalRequired bool   `json:"approvalRequired,omitempty"`
}

type PasswordPolicy struct {
	MinLength     int  `json:"minLength"`
	RequireUpper  bool `json:"requireUpper"`
	RequireLower  bool `json:"requireLower"`
	RequireNumber bool `json:"requireNumber"`
	RequireSymbol bool `json:"requireSymbol"`
	RejectWeak    bool `json:"rejectWeak"`
	History       int  `json:"history"`
	ExpiresDays   int  `json:"expiresDays"`
}

type SessionPolicy struct {
	TTLMinutes         int    `json:"ttlMinutes"`
	IdleTimeoutMinutes int    `json:"idleTimeoutMinutes"`
	MaxFailures        int    `json:"maxFailures"`
	LockMinutes        int    `json:"lockMinutes"`
	CaptchaTTLMinutes  int    `json:"captchaTtlMinutes"`
	CaptchaEnabled     bool   `json:"captchaEnabled"`
	MFAEnabled         bool   `json:"mfaEnabled"`
	MFAIssuer          string `json:"mfaIssuer"`
	MFADriftSteps      int    `json:"mfaDriftSteps"`
}

// LoginSettings are the login settings an administrator changes in the
// console. CaptchaForcedOff tells that the server was started with
// -disable-captcha (or DBNGINX_WEB_DISABLE_CAPTCHA), which wins over
// CaptchaEnabled.
type LoginSettings struct {
	CaptchaEnabled   bool   `json:"captchaEnabled"`
	CaptchaForcedOff bool   `json:"captchaForcedOff"`
	UpdatedAt        string `json:"updatedAt,omitempty"`
	UpdatedBy        string `json:"updatedBy,omitempty"`
}

type LoginSettingsUpdateRequest struct {
	CaptchaEnabled bool `json:"captchaEnabled"`
}

type AuditPolicy struct {
	RetentionDays      int      `json:"retentionDays"`
	QueryKeys          []string `json:"queryKeys"`
	ManagedEventTypes  []string `json:"managedEventTypes"`
	SecurityEventTypes []string `json:"securityEventTypes"`
}

type AuthPolicy struct {
	Providers         []AuthProvider   `json:"providers"`
	Roles             []Role           `json:"roles"`
	Pages             []PermissionItem `json:"pages"`
	Actions           []PermissionItem `json:"actions"`
	PermissionCatalog []PermissionItem `json:"permissionCatalog"`
	PasswordPolicy    PasswordPolicy   `json:"passwordPolicy"`
	SessionPolicy     SessionPolicy    `json:"sessionPolicy"`
	AuditPolicy       AuditPolicy      `json:"auditPolicy"`
}

type CaptchaChallenge struct {
	ID        string `json:"id"`
	Image     string `json:"image"`
	ExpiresAt string `json:"expiresAt"`
	Enabled   bool   `json:"enabled"`
}

type LoginRequest struct {
	Username      string `json:"username"`
	Password      string `json:"password"`
	CaptchaID     string `json:"captchaId"`
	CaptchaAnswer string `json:"captchaAnswer"`
	TOTPCode      string `json:"totpCode"`
}

type ChangePasswordRequest struct {
	CurrentPassword string `json:"currentPassword"`
	NewPassword     string `json:"newPassword"`
}

type MFASetupResponse struct {
	Secret     string `json:"secret"`
	OTPAuthURL string `json:"otpAuthUrl"`
	Issuer     string `json:"issuer"`
	Account    string `json:"account"`
	ExpiresAt  string `json:"expiresAt"`
}

type MFAEnableRequest struct {
	Code string `json:"code"`
}

type MFADisableRequest struct {
	Code string `json:"code"`
}

type UserCreateRequest struct {
	Username    string   `json:"username"`
	DisplayName string   `json:"displayName"`
	Email       string   `json:"email"`
	Password    string   `json:"password"`
	RoleIDs     []string `json:"roleIds"`
}

type UserUpdateRequest struct {
	DisplayName string   `json:"displayName"`
	Email       string   `json:"email"`
	RoleIDs     []string `json:"roleIds"`
}

type PasswordResetRequest struct {
	Password string `json:"password"`
}

type LoginResponse struct {
	Token     string         `json:"token"`
	ExpiresAt string         `json:"expiresAt"`
	User      User           `json:"user"`
	Providers []AuthProvider `json:"providers"`
}

type StorageInfo struct {
	Driver    string   `json:"driver"`
	Status    string   `json:"status"`
	DSN       string   `json:"dsn"`
	Error     string   `json:"error,omitempty"`
	Supported []string `json:"supported"`
}

type GovernancePlane struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Kind        string   `json:"kind"`
	OwnerRole   string   `json:"ownerRole"`
	Description string   `json:"description"`
	Boundary    string   `json:"boundary"`
	Status      string   `json:"status"`
	Permissions []string `json:"permissions"`
	Controls    []string `json:"controls"`
}

type DutyBoundary struct {
	ID          string `json:"id"`
	From        string `json:"from"`
	To          string `json:"to"`
	Rule        string `json:"rule"`
	Enforcement string `json:"enforcement"`
	Status      string `json:"status"`
}

type ApprovalItem struct {
	ID            string `json:"id"`
	RuleID        string `json:"ruleId"`
	Change        string `json:"change"`
	Requester     string `json:"requester"`
	RequiredRole  string `json:"requiredRole"`
	DesiredStatus string `json:"desiredStatus"`
	Status        string `json:"status"`
	Age           string `json:"age"`
	CreatedAt     string `json:"createdAt"`
	ResolvedAt    string `json:"resolvedAt,omitempty"`
	Reviewer      string `json:"reviewer,omitempty"`
}

type PermissionRequest struct {
	ID          string `json:"id"`
	Requester   string `json:"requester"`
	TargetUser  string `json:"targetUser"`
	Permission  string `json:"permission"`
	Scope       string `json:"scope"`
	Reason      string `json:"reason"`
	Risk        string `json:"risk"`
	Status      string `json:"status"`
	RequestedAt string `json:"requestedAt"`
	ExpiresAt   string `json:"expiresAt"`
	Reviewer    string `json:"reviewer,omitempty"`
	ResolvedAt  string `json:"resolvedAt,omitempty"`
}

type PermissionRequestCreate struct {
	TargetUser string `json:"targetUser"`
	Permission string `json:"permission"`
	Scope      string `json:"scope"`
	Reason     string `json:"reason"`
	ExpiresAt  string `json:"expiresAt"`
}

type AccessReviewFinding struct {
	ID         string `json:"id"`
	User       string `json:"user"`
	Permission string `json:"permission"`
	Risk       string `json:"risk"`
	Decision   string `json:"decision"`
	Evidence   string `json:"evidence"`
}

type AccessReview struct {
	ID          string                `json:"id"`
	Name        string                `json:"name"`
	Scope       string                `json:"scope"`
	OwnerRole   string                `json:"ownerRole"`
	Status      string                `json:"status"`
	DueAt       string                `json:"dueAt"`
	CompletedAt string                `json:"completedAt,omitempty"`
	Findings    []AccessReviewFinding `json:"findings"`
}

type AccessReviewCompleteRequest struct {
	Evidence string `json:"evidence"`
}

type GovernanceSummary struct {
	Planes             []GovernancePlane   `json:"planes"`
	Boundaries         []DutyBoundary      `json:"boundaries"`
	PendingApprovals   []ApprovalItem      `json:"pendingApprovals"`
	PermissionRequests []PermissionRequest `json:"permissionRequests"`
	AccessReviews      []AccessReview      `json:"accessReviews"`
}

type ConfigDraft struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Source    string   `json:"source"`
	Owner     string   `json:"owner"`
	Status    string   `json:"status"`
	Risk      string   `json:"risk"`
	UpdatedAt string   `json:"updatedAt"`
	Summary   string   `json:"summary"`
	Checksum  string   `json:"checksum"`
	RawText   string   `json:"rawText,omitempty"`
	Blocks    []string `json:"blocks"`
}

type ConfigDirective struct {
	Name  string   `json:"name"`
	Args  []string `json:"args"`
	Value string   `json:"value"`
	Line  int      `json:"line"`
}

type ConfigBlock struct {
	Type       string            `json:"type"`
	Name       string            `json:"name"`
	Path       string            `json:"path"`
	StartLine  int               `json:"startLine"`
	EndLine    int               `json:"endLine"`
	Directives []ConfigDirective `json:"directives"`
	Children   []ConfigBlock     `json:"children"`
}

type ConfigDiagnostic struct {
	Severity string `json:"severity"`
	Message  string `json:"message"`
	Path     string `json:"path,omitempty"`
	Line     int    `json:"line,omitempty"`
}

type ConfigValidationSummary struct {
	Status          string `json:"status"`
	Message         string `json:"message"`
	Blocks          int    `json:"blocks"`
	Directives      int    `json:"directives"`
	ProtocolServers int    `json:"protocolServers"`
	Upstreams       int    `json:"upstreams"`
	Audits          int    `json:"audits"`
	Includes        int    `json:"includes"`
	Diagnostics     int    `json:"diagnostics"`
}

type ConfigImportRequest struct {
	Name    string `json:"name"`
	Source  string `json:"source"`
	RawText string `json:"rawText"`
}

type ConfigImportResult struct {
	Draft       ConfigDraft             `json:"draft"`
	Tree        []ConfigBlock           `json:"tree"`
	Diagnostics []ConfigDiagnostic      `json:"diagnostics"`
	Summary     ConfigValidationSummary `json:"summary"`
}

type ConfigRawResponse struct {
	DraftID   string `json:"draftId"`
	Name      string `json:"name"`
	Checksum  string `json:"checksum"`
	UpdatedAt string `json:"updatedAt"`
	RawText   string `json:"rawText"`
}

type ConfigItem struct {
	ID             string `json:"id"`
	DraftID        string `json:"draftId"`
	Kind           string `json:"kind"`
	Type           string `json:"type"`
	Name           string `json:"name"`
	Path           string `json:"path"`
	ParentPath     string `json:"parentPath,omitempty"`
	StartLine      int    `json:"startLine"`
	EndLine        int    `json:"endLine"`
	DirectiveCount int    `json:"directiveCount"`
	Risk           string `json:"risk"`
	Summary        string `json:"summary"`
}

type ConfigItemsResponse struct {
	Draft   ConfigDraft             `json:"draft"`
	Items   []ConfigItem            `json:"items"`
	Summary ConfigValidationSummary `json:"summary"`
}

type ConfigDiffLine struct {
	Kind    string `json:"kind"`
	OldLine int    `json:"oldLine,omitempty"`
	NewLine int    `json:"newLine,omitempty"`
	Text    string `json:"text"`
}

type ConfigDiffResponse struct {
	Draft      ConfigDraft      `json:"draft"`
	BaseDraft  ConfigDraft      `json:"baseDraft"`
	Lines      []ConfigDiffLine `json:"lines"`
	Additions  int              `json:"additions"`
	Removals   int              `json:"removals"`
	Truncated  bool             `json:"truncated"`
	CompareKey string           `json:"compareKey"`
}

type ConfigVersion struct {
	ID        string `json:"id"`
	Version   string `json:"version"`
	DraftID   string `json:"draftId"`
	GitRef    string `json:"gitRef"`
	Checksum  string `json:"checksum"`
	Author    string `json:"author"`
	CreatedAt string `json:"createdAt"`
	Status    string `json:"status"`
}

type ReleaseCheck struct {
	Name     string `json:"name"`
	Status   string `json:"status"`
	Evidence string `json:"evidence"`
}

type ReleaseArtifact struct {
	ManifestID         string `json:"manifestId"`
	PackageName        string `json:"packageName"`
	FormatVersion      string `json:"formatVersion"`
	GitRef             string `json:"gitRef"`
	ConfigChecksum     string `json:"configChecksum"`
	ManifestChecksum   string `json:"manifestChecksum"`
	ApprovalRef        string `json:"approvalRef"`
	SignatureStatus    string `json:"signatureStatus"`
	SignatureAlgorithm string `json:"signatureAlgorithm"`
	VerificationStatus string `json:"verificationStatus"`
	GeneratedAt        string `json:"generatedAt"`
	Retention          string `json:"retention"`
}

type ReleasePlan struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	VersionID       string          `json:"versionId"`
	Target          string          `json:"target"`
	Stage           string          `json:"stage"`
	Status          string          `json:"status"`
	Requester       string          `json:"requester"`
	Approver        string          `json:"approver"`
	CreatedAt       string          `json:"createdAt"`
	Window          string          `json:"window"`
	RollbackVersion string          `json:"rollbackVersion"`
	Checks          []ReleaseCheck  `json:"checks"`
	Artifact        ReleaseArtifact `json:"artifact"`
}

type ControlPlaneOverview struct {
	LastPublishedVersion string          `json:"lastPublishedVersion"`
	LastPublishedAt      string          `json:"lastPublishedAt"`
	ValidationStatus     string          `json:"validationStatus"`
	Drafts               []ConfigDraft   `json:"drafts"`
	Versions             []ConfigVersion `json:"versions"`
	Releases             []ReleasePlan   `json:"releases"`
}

type Metric struct {
	Label string `json:"label"`
	Value string `json:"value"`
	Delta string `json:"delta"`
	Tone  string `json:"tone"`
}

type ComplianceEvidence struct {
	Kind   string `json:"kind"`
	Source string `json:"source"`
	Status string `json:"status"`
}

type ComplianceControl struct {
	ID          string               `json:"id"`
	Domain      string               `json:"domain"`
	Requirement string               `json:"requirement"`
	Standard    string               `json:"standard"`
	Status      string               `json:"status"`
	Risk        string               `json:"risk"`
	OwnerRole   string               `json:"ownerRole"`
	Evidence    []ComplianceEvidence `json:"evidence"`
	Remediation string               `json:"remediation"`
}

type ComplianceAssessmentItem struct {
	ID          string               `json:"id"`
	Standard    string               `json:"standard"`
	Clause      string               `json:"clause"`
	Domain      string               `json:"domain"`
	Object      string               `json:"object"`
	Plane       string               `json:"plane"`
	Requirement string               `json:"requirement"`
	Status      string               `json:"status"`
	Risk        string               `json:"risk"`
	OwnerRole   string               `json:"ownerRole"`
	ControlIDs  []string             `json:"controlIds"`
	Evidence    []ComplianceEvidence `json:"evidence"`
	Gap         string               `json:"gap"`
	NextAction  string               `json:"nextAction"`
}

type ComplianceBaseline struct {
	UpdatedAt       string                     `json:"updatedAt"`
	Summary         []Metric                   `json:"summary"`
	Controls        []ComplianceControl        `json:"controls"`
	AssessmentItems []ComplianceAssessmentItem `json:"assessmentItems"`
}

type SeriesPoint struct {
	Label string `json:"label"`
	Value int    `json:"value"`
}

type RegionStat struct {
	Name  string `json:"name"`
	Value int    `json:"value"`
}

type RiskEvent struct {
	Name     string `json:"name"`
	Count    int    `json:"count"`
	Severity string `json:"severity"`
}

type Overview struct {
	GeneratedAt string        `json:"generatedAt"`
	Metrics     []Metric      `json:"metrics"`
	Traffic     []SeriesPoint `json:"traffic"`
	Blocks      []SeriesPoint `json:"blocks"`
	Regions     []RegionStat  `json:"regions"`
	Risks       []RiskEvent   `json:"risks"`
}

type PrometheusMetric struct {
	Name        string        `json:"name"`
	Query       string        `json:"query"`
	Unit        string        `json:"unit"`
	Value       string        `json:"value"`
	Trend       string        `json:"trend"`
	Severity    string        `json:"severity"`
	Description string        `json:"description"`
	Series      []SeriesPoint `json:"series"`
}

type PrometheusOverview struct {
	ScrapeEndpoint string             `json:"scrapeEndpoint"`
	JobName        string             `json:"jobName"`
	LastScrape     string             `json:"lastScrape"`
	Status         string             `json:"status"`
	Source         string             `json:"source"`
	Metrics        []PrometheusMetric `json:"metrics"`
}

type PrometheusQuerySample struct {
	Metric    map[string]string `json:"metric"`
	Value     string            `json:"value"`
	Timestamp string            `json:"timestamp"`
}

type PrometheusQueryResult struct {
	Query   string                  `json:"query"`
	Source  string                  `json:"source"`
	Status  string                  `json:"status"`
	Samples []PrometheusQuerySample `json:"samples"`
}

type AdminEndpoint struct {
	Path        string `json:"path"`
	Method      string `json:"method"`
	Group       string `json:"group"`
	Description string `json:"description"`
	Risk        string `json:"risk"`
}

type ServiceInstance struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Kind        string   `json:"kind"`
	Address     string   `json:"address"`
	Status      string   `json:"status"`
	Version     string   `json:"version"`
	Uptime      string   `json:"uptime"`
	QPS         int      `json:"qps"`
	Connections int      `json:"connections"`
	LastCheck   string   `json:"lastCheck"`
	Tags        []string `json:"tags"`
}

type Route struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Listener   string `json:"listener"`
	Upstream   string `json:"upstream"`
	Driver     string `json:"driver"`
	Status     string `json:"status"`
	QPS        int    `json:"qps"`
	LatencyP95 int    `json:"latencyP95"`
	Policy     string `json:"policy"`
}

type Policy struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Scope     string `json:"scope"`
	Mode      string `json:"mode"`
	Rules     int    `json:"rules"`
	Status    string `json:"status"`
	UpdatedAt string `json:"updatedAt"`
}

type PolicyRule struct {
	ID        string `json:"id"`
	PolicyID  string `json:"policyId"`
	Name      string `json:"name"`
	Category  string `json:"category"`
	Match     string `json:"match"`
	Action    string `json:"action"`
	Effect    string `json:"effect"`
	Priority  int    `json:"priority"`
	Status    string `json:"status"`
	Owner     string `json:"owner"`
	Risk      string `json:"risk"`
	UpdatedAt string `json:"updatedAt"`
}

type PolicyRuleRequest struct {
	PolicyID string `json:"policyId"`
	Name     string `json:"name"`
	Category string `json:"category"`
	Match    string `json:"match"`
	Action   string `json:"action"`
	Effect   string `json:"effect"`
	Priority int    `json:"priority"`
	Status   string `json:"status"`
	Risk     string `json:"risk"`
}

type ProtectionMetricRef struct {
	Name        string `json:"name"`
	Query       string `json:"query"`
	Unit        string `json:"unit"`
	Severity    string `json:"severity"`
	Description string `json:"description"`
}

type ProtectionControl struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Plane       string `json:"plane"`
	Status      string `json:"status"`
	Description string `json:"description"`
}

type ProtectionEvidence struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Source string `json:"source"`
	Status string `json:"status"`
}

type ProtectionTemplate struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Category         string `json:"category"`
	Match            string `json:"match"`
	Action           string `json:"action"`
	Risk             string `json:"risk"`
	RequiresApproval bool   `json:"requiresApproval"`
}

type JSHardeningCommand struct {
	Name    string `json:"name"`
	Command string `json:"command"`
}

type JSHardeningCheck struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Plane       string `json:"plane"`
	Status      string `json:"status"`
	Gate        string `json:"gate"`
	Evidence    string `json:"evidence"`
	Remediation string `json:"remediation"`
}

type JSHardeningProfile struct {
	Status          string               `json:"status"`
	Mode            string               `json:"mode"`
	Preset          string               `json:"preset"`
	RuntimeMode     string               `json:"runtimeMode"`
	InputDir        string               `json:"inputDir"`
	OutputDir       string               `json:"outputDir"`
	BaseURL         string               `json:"baseUrl"`
	SeedRef         string               `json:"seedRef"`
	SummaryArtifact string               `json:"summaryArtifact"`
	SourceMapPolicy string               `json:"sourceMapPolicy"`
	CSPPolicy       string               `json:"cspPolicy"`
	SRIHandling     string               `json:"sriHandling"`
	ReleaseGate     string               `json:"releaseGate"`
	LastBuildAt     string               `json:"lastBuildAt"`
	Rollback        string               `json:"rollback"`
	Commands        []JSHardeningCommand `json:"commands"`
	Checks          []JSHardeningCheck   `json:"checks"`
}

type ProtectionEntryPoint struct {
	Kind     string `json:"kind"`
	Name     string `json:"name"`
	Address  string `json:"address"`
	Protocol string `json:"protocol"`
}

type ProtectionBinding struct {
	CapabilityID  string `json:"capabilityId"`
	Name          string `json:"name"`
	Surface       string `json:"surface"`
	Mode          string `json:"mode"`
	Status        string `json:"status"`
	Coverage      string `json:"coverage"`
	Evidence      string `json:"evidence"`
	LastCheckedAt string `json:"lastCheckedAt"`
}

type BusinessSystemProtection struct {
	ID          string                 `json:"id"`
	Name        string                 `json:"name"`
	Owner       string                 `json:"owner"`
	Environment string                 `json:"environment"`
	Status      string                 `json:"status"`
	Risk        string                 `json:"risk"`
	Description string                 `json:"description"`
	EntryPoints []ProtectionEntryPoint `json:"entryPoints"`
	Bindings    []ProtectionBinding    `json:"bindings"`
}

type ProtectionCapability struct {
	ID             string                `json:"id"`
	Name           string                `json:"name"`
	Category       string                `json:"category"`
	Provider       string                `json:"provider"`
	Deployment     string                `json:"deployment"`
	Status         string                `json:"status"`
	Mode           string                `json:"mode"`
	Risk           string                `json:"risk"`
	Scope          string                `json:"scope"`
	OwnerRole      string                `json:"ownerRole"`
	Description    string                `json:"description"`
	ControlSurface string                `json:"controlSurface"`
	Metrics        []ProtectionMetricRef `json:"metrics"`
	Controls       []ProtectionControl   `json:"controls"`
	Evidence       []ProtectionEvidence  `json:"evidence"`
	Templates      []ProtectionTemplate  `json:"templates"`
}

type ProtectionRuntimeCounter struct {
	Name        string `json:"name"`
	Label       string `json:"label"`
	Value       int    `json:"value"`
	Unit        string `json:"unit"`
	Severity    string `json:"severity"`
	Description string `json:"description"`
}

type APIWAFRuntime struct {
	Status       string   `json:"status"`
	Mode         string   `json:"mode"`
	Engine       string   `json:"engine"`
	ServiceURL   string   `json:"serviceUrl"`
	TimeoutMS    int      `json:"timeoutMs"`
	FailOpen     bool     `json:"failOpen"`
	MaxBodyBytes int      `json:"maxBodyBytes"`
	SkipPaths    []string `json:"skipPaths"`
	Deployment   string   `json:"deployment"`
	Evidence     string   `json:"evidence"`
}

type ProtectionRuntimeEvidence struct {
	Status             string                     `json:"status"`
	Mode               string                     `json:"mode"`
	UpdatedAt          string                     `json:"updatedAt"`
	PrometheusEndpoint string                     `json:"prometheusEndpoint"`
	APIWAF             APIWAFRuntime              `json:"apiWaf"`
	Counters           []ProtectionRuntimeCounter `json:"counters"`
	RecentEvents       []AuditEntry               `json:"recentEvents"`
}

type ProtectionFlowStep struct {
	ID          string `json:"id"`
	Stage       string `json:"stage"`
	Component   string `json:"component"`
	Status      string `json:"status"`
	Description string `json:"description"`
	Evidence    string `json:"evidence"`
}

type ProtectionTelemetryLink struct {
	ID       string `json:"id"`
	Source   string `json:"source"`
	Path     string `json:"path"`
	Query    string `json:"query"`
	Status   string `json:"status"`
	Evidence string `json:"evidence"`
}

type ProtectionTopology struct {
	Model     string                    `json:"model"`
	Summary   string                    `json:"summary"`
	Flow      []ProtectionFlowStep      `json:"flow"`
	Telemetry []ProtectionTelemetryLink `json:"telemetry"`
}

type ProtectionOnboardingCheck struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Plane       string `json:"plane"`
	Status      string `json:"status"`
	Gate        string `json:"gate"`
	Evidence    string `json:"evidence"`
	Remediation string `json:"remediation"`
}

type ProtectionOnboardingPlan struct {
	ID            string                      `json:"id"`
	SystemID      string                      `json:"systemId"`
	Name          string                      `json:"name"`
	OwnerRole     string                      `json:"ownerRole"`
	Stage         string                      `json:"stage"`
	Status        string                      `json:"status"`
	Risk          string                      `json:"risk"`
	Target        string                      `json:"target"`
	DesiredMode   string                      `json:"desiredMode"`
	GitRef        string                      `json:"gitRef"`
	ConfigDraftID string                      `json:"configDraftId"`
	ApprovalID    string                      `json:"approvalId"`
	PrometheusJob string                      `json:"prometheusJob"`
	UpdatedAt     string                      `json:"updatedAt"`
	Checks        []ProtectionOnboardingCheck `json:"checks"`
}

type ProtectionOverview struct {
	UpdatedAt    string                     `json:"updatedAt"`
	Summary      []Metric                   `json:"summary"`
	Runtime      ProtectionRuntimeEvidence  `json:"runtime"`
	Topology     ProtectionTopology         `json:"topology"`
	Onboarding   []ProtectionOnboardingPlan `json:"onboarding"`
	Systems      []BusinessSystemProtection `json:"systems"`
	JSHardening  JSHardeningProfile         `json:"jsHardening"`
	Capabilities []ProtectionCapability     `json:"capabilities"`
}

type AuditEntry struct {
	ID           string `json:"id"`
	At           string `json:"at"`
	Actor        string `json:"actor"`
	Action       string `json:"action"`
	Target       string `json:"target"`
	Result       string `json:"result"`
	Severity     string `json:"severity"`
	Plane        string `json:"plane"`
	SourceIP     string `json:"sourceIp"`
	PreviousHash string `json:"previousHash"`
	Hash         string `json:"hash"`
}

type AuditQuery struct {
	Actor    string `json:"actor"`
	Action   string `json:"action"`
	Target   string `json:"target"`
	Result   string `json:"result"`
	Severity string `json:"severity"`
	Plane    string `json:"plane"`
	SourceIP string `json:"sourceIp"`
	From     string `json:"from"`
	To       string `json:"to"`
}

type LicenseClaims struct {
	LicenseID    string `json:"licenseId"`
	Customer     string `json:"customer"`
	IssuedAt     string `json:"issuedAt"`
	NotBefore    string `json:"notBefore,omitempty"`
	ExpiresAt    string `json:"expiresAt"`
	MaxPipelines int    `json:"maxPipelines,omitempty"`
	// MaxDatabases accepts authorization files issued by the earlier
	// dbnginx-admin implementation. New files use MaxPipelines.
	MaxDatabases int `json:"maxDatabases,omitempty"`
}

type LicenseDocument struct {
	Claims    LicenseClaims `json:"claims"`
	Signature string        `json:"signature"`
}

type LicenseImportRequest struct {
	Content string `json:"content"`
}

type LicenseStatus struct {
	State              string `json:"state"`
	Source             string `json:"source"`
	LicenseID          string `json:"licenseId"`
	Customer           string `json:"customer"`
	IssuedAt           string `json:"issuedAt"`
	ExpiresAt          string `json:"expiresAt"`
	DaysRemaining      int    `json:"daysRemaining"`
	MaxPipelines       int    `json:"maxPipelines"`
	ManagedPipelines   int    `json:"managedPipelines"`
	RemainingPipelines int    `json:"remainingPipelines"`
	Valid              bool   `json:"valid"`
	CanAddPipeline     bool   `json:"canAddPipeline"`
	Message            string `json:"message"`
}

type AuditIntegrity struct {
	Mode            string `json:"mode"`
	Algorithm       string `json:"algorithm"`
	Status          string `json:"status"`
	HeadHash        string `json:"headHash"`
	TailHash        string `json:"tailHash"`
	VerifiedEntries int    `json:"verifiedEntries"`
	BrokenAt        string `json:"brokenAt"`
	LastSealedAt    string `json:"lastSealedAt"`
}

type AuditRetention struct {
	RetentionDays     int      `json:"retentionDays"`
	HotDays           int      `json:"hotDays"`
	ArchiveTarget     string   `json:"archiveTarget"`
	LastArchiveAt     string   `json:"lastArchiveAt"`
	CapacityThreshold int      `json:"capacityThreshold"`
	IntegrityMode     string   `json:"integrityMode"`
	Status            string   `json:"status"`
	QueryKeys         []string `json:"queryKeys"`
	ExportFormats     []string `json:"exportFormats"`
}

type AuditBackupPolicy struct {
	Enabled           bool   `json:"enabled"`
	Schedule          string `json:"schedule"`
	Target            string `json:"target"`
	LastBackupAt      string `json:"lastBackupAt"`
	LastRestoreTestAt string `json:"lastRestoreTestAt"`
	RPOHours          int    `json:"rpoHours"`
	Encryption        string `json:"encryption"`
	IntegrityMode     string `json:"integrityMode"`
	Status            string `json:"status"`
}

type APIError struct {
	Error string `json:"error"`
}
