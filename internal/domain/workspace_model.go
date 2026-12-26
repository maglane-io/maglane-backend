package domain

import (
	"errors"
	"strings"
	"time"

	"maglane/internal/api/dto"
)

const (
	FailureActionPause  = "pause"
	FailureActionDelete = "delete"

	WorkspaceRoleOwner    = "owner"
	WorkspaceRoleAdmin    = "admin"
	WorkspaceRoleOperator = "operator"
	WorkspaceRoleViewer   = "viewer"

	WorkspaceSubscriptionStatusActive   = "active"
	WorkspaceSubscriptionStatusTrialing = "trialing"
	WorkspaceSubscriptionStatusPastDue  = "past_due"
	WorkspaceSubscriptionStatusCanceled = "canceled"

	WorkspaceOverageDisabled  = "disabled"
	WorkspaceOverageAllowed   = "allowed"
	WorkspaceOverageUnlimited = "unlimited"

	WorkspaceInvitationNotificationNotConfigured = "not_configured"
	WorkspaceInvitationNotificationQueued        = "queued"
	WorkspaceInvitationNotificationFailed        = "failed"
)

var (
	ErrInvalidFailureAction        = errors.New("failure_action must be pause or delete")
	ErrInvalidWorkspaceRole        = errors.New("invalid workspace role")
	ErrInvalidWorkspaceOverageMode = errors.New("invalid workspace overage mode")
)

// Workspace is the ownership boundary for operational resources and settings.
// Global administrator privileges remain on User and do not imply workspace membership.
type Workspace struct {
	ID       uint   `gorm:"primaryKey;autoIncrement"`
	Name     string `gorm:"not null;size:120"`
	Personal bool   `gorm:"not null;default:false;index"`

	HTTPProtocol               bool   `gorm:"not null;default:false"`
	HTTPSProtocol              bool   `gorm:"not null;default:true"`
	SOCKS4Protocol             bool   `gorm:"not null;default:false"`
	SOCKS5Protocol             bool   `gorm:"not null;default:false"`
	Timeout                    uint16 `gorm:"not null;default:7500"`
	Retries                    uint8  `gorm:"not null;default:2"`
	UseHttpsForSocks           bool   `gorm:"not null;default:true"`
	TransportProtocol          string `gorm:"not null;default:'tcp'"`
	AutoRemoveFailingProxies   bool   `gorm:"not null;default:false"`
	AutoRemoveFailureThreshold uint8  `gorm:"not null;default:3"`
	FailureAction              string `gorm:"not null;size:16;default:'pause'"`
	// Requested cadence in seconds; zero spreads the monthly allowance
	// automatically. A fixed interval stops when the allowance is used up.
	CheckIntervalSeconds     uint32               `gorm:"not null;default:0"`
	ScrapeIntervalSeconds    uint32               `gorm:"not null;default:0"`
	CheckerConfig            *dto.CheckerSettings `gorm:"serializer:json;type:jsonb" json:"-"`
	CheckerDirty             bool                 `gorm:"not null;default:false" json:"-"`
	CheckerRevision          uint64               `gorm:"not null;default:0" json:"-"`
	CheckerFullRevision      uint64               `gorm:"not null;default:0" json:"-"`
	CheckerProjectedRevision uint64               `gorm:"not null;default:0" json:"-"`
	CheckerGeneration        uint64               `gorm:"not null;default:0" json:"-"`
	CheckerHTTPKey           string               `gorm:"column:checker_http_key;size:64;not null;default:''" json:"-"`
	CheckerHTTPSKey          string               `gorm:"column:checker_https_key;size:64;not null;default:''" json:"-"`
	CheckerSOCKS4Key         string               `gorm:"column:checker_socks4_key;size:64;not null;default:''" json:"-"`
	CheckerSOCKS5Key         string               `gorm:"column:checker_socks5_key;size:64;not null;default:''" json:"-"`
	CheckerHTTPConfigID      int32                `gorm:"column:checker_http_config_id;type:integer;not null;default:0" json:"-"`
	CheckerHTTPSConfigID     int32                `gorm:"column:checker_https_config_id;type:integer;not null;default:0" json:"-"`
	CheckerSOCKS4ConfigID    int32                `gorm:"column:checker_socks4_config_id;type:integer;not null;default:0" json:"-"`
	CheckerSOCKS5ConfigID    int32                `gorm:"column:checker_socks5_config_id;type:integer;not null;default:0" json:"-"`

	Memberships  []WorkspaceMembership `gorm:"foreignKey:WorkspaceID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`
	Subscription WorkspaceSubscription `gorm:"foreignKey:WorkspaceID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`
	Proxies      []Proxy               `gorm:"many2many:user_proxies;joinForeignKey:WorkspaceID;joinReferences:ProxyID;" json:"-"`
	Judges       []Judge               `gorm:"many2many:user_judges;joinForeignKey:WorkspaceID;joinReferences:JudgeID;" json:"-"`
	ScrapeSites  []ScrapeSite          `gorm:"many2many:user_scrape_site;joinForeignKey:WorkspaceID;joinReferences:ScrapeSiteID;" json:"-"`

	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

func (workspace Workspace) GetProtocolMap() map[string]int {
	protocols := make(map[string]int)
	if workspace.HTTPProtocol {
		protocols["http"] = 1
	}
	if workspace.HTTPSProtocol {
		protocols["https"] = 2
	}
	if workspace.SOCKS4Protocol {
		protocols["socks4"] = 3
	}
	if workspace.SOCKS5Protocol {
		protocols["socks5"] = 4
	}
	return protocols
}

func (workspace Workspace) ToUserSettings(judges []dto.SimpleWorkspaceJudge, sources []string, preference WorkspaceMemberPreference) dto.UserSettings {
	checker := workspace.DefaultCheckerSettings()
	return dto.UserSettings{
		CheckerSettings:            checker,
		HTTPProtocol:               checker.Defaults.Enabled("http"),
		HTTPSProtocol:              checker.Defaults.Enabled("https"),
		SOCKS4Protocol:             checker.Defaults.Enabled("socks4"),
		SOCKS5Protocol:             checker.Defaults.Enabled("socks5"),
		Timeout:                    checker.Defaults.Timeout,
		Retries:                    checker.Defaults.Retries,
		UseHttpsForSocks:           workspace.UseHttpsForSocks,
		TransportProtocol:          checker.Defaults.Transport,
		AutoRemoveFailingProxies:   workspace.AutoRemoveFailingProxies,
		AutoRemoveFailureThreshold: workspace.AutoRemoveFailureThreshold,
		FailureAction:              workspace.EffectiveFailureAction(),
		SimpleUserJudges:           judges,
		ScrapingSources:            sources,
		ProxyListColumns:           NormalizeProxyListColumns(preference.ProxyListColumns.Clone()),
		ScrapeSourceProxyColumns:   NormalizeScrapeSourceProxyColumns(preference.ScrapeSourceProxyColumns.Clone()),
		ScrapeSourceListColumns:    NormalizeScrapeSourceListColumns(preference.ScrapeSourceListColumns.Clone()),
	}
}

// EffectiveFailureAction keeps legacy or unset settings on the pause behavior.
func (workspace Workspace) EffectiveFailureAction() string {
	if workspace.FailureAction == FailureActionDelete {
		return FailureActionDelete
	}
	return FailureActionPause
}

type WorkspaceMembership struct {
	WorkspaceID  uint   `gorm:"primaryKey;index:idx_workspace_memberships_user_default,priority:2"`
	UserID       uint   `gorm:"primaryKey;index;index:idx_workspace_memberships_user_default,priority:1"`
	Role         string `gorm:"not null;size:16;check:role IN ('owner','admin','operator','viewer')"`
	BillingAdmin bool   `gorm:"not null;default:false"`
	IsDefault    bool   `gorm:"not null;default:false;index:idx_workspace_memberships_user_default,priority:3"`

	Workspace Workspace `gorm:"constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`
	User      User      `gorm:"constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`

	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

// WorkspaceInvitation is a pending, account-bound offer of membership. Rows
// exist only while the invitation can still be accepted.
type WorkspaceInvitation struct {
	ID            uint   `gorm:"primaryKey;autoIncrement"`
	WorkspaceID   uint   `gorm:"not null;index;uniqueIndex:idx_workspace_invitation_pending,priority:1"`
	InviteeUserID uint   `gorm:"not null;index;uniqueIndex:idx_workspace_invitation_pending,priority:2"`
	InviterUserID *uint  `gorm:"index"`
	InviterEmail  string `gorm:"not null;size:255"`
	Role          string `gorm:"not null;size:16;check:workspace_invitation_role,role IN ('admin','operator','viewer')"`
	BillingAdmin  bool   `gorm:"not null;default:false"`
	Notification  string `gorm:"not null;size:24;default:'not_configured';check:workspace_invitation_notification,notification IN ('not_configured','queued','failed')"`

	Workspace Workspace `gorm:"constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`
	Invitee   User      `gorm:"foreignKey:InviteeUserID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;" json:"-"`
	Inviter   *User     `gorm:"foreignKey:InviterUserID;constraint:OnUpdate:CASCADE,OnDelete:SET NULL;" json:"-"`

	ExpiresAt time.Time `gorm:"not null;index"`
	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

func (invitation *WorkspaceInvitation) Normalize() error {
	invitation.Role = strings.ToLower(strings.TrimSpace(invitation.Role))
	if invitation.Role != WorkspaceRoleAdmin && invitation.Role != WorkspaceRoleOperator && invitation.Role != WorkspaceRoleViewer {
		return ErrInvalidWorkspaceRole
	}
	invitation.InviterEmail = strings.ToLower(strings.TrimSpace(invitation.InviterEmail))
	switch invitation.Notification {
	case "":
		invitation.Notification = WorkspaceInvitationNotificationNotConfigured
	case WorkspaceInvitationNotificationNotConfigured, WorkspaceInvitationNotificationQueued, WorkspaceInvitationNotificationFailed:
	default:
		invitation.Notification = WorkspaceInvitationNotificationNotConfigured
	}
	return nil
}

func (membership *WorkspaceMembership) Normalize() error {
	membership.Role = strings.ToLower(strings.TrimSpace(membership.Role))
	if !IsWorkspaceRole(membership.Role) {
		return ErrInvalidWorkspaceRole
	}
	if membership.Role == WorkspaceRoleOwner {
		membership.BillingAdmin = true
	}
	return nil
}

func IsWorkspaceRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case WorkspaceRoleOwner, WorkspaceRoleAdmin, WorkspaceRoleOperator, WorkspaceRoleViewer:
		return true
	default:
		return false
	}
}

func WorkspaceRoleRank(role string) int {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case WorkspaceRoleOwner:
		return 4
	case WorkspaceRoleAdmin:
		return 3
	case WorkspaceRoleOperator:
		return 2
	case WorkspaceRoleViewer:
		return 1
	default:
		return 0
	}
}

type WorkspaceMemberPreference struct {
	WorkspaceID uint `gorm:"primaryKey"`
	UserID      uint `gorm:"primaryKey;index"`

	ProxyListColumns         StringList `gorm:"type:jsonb;default:'[]'"`
	ScrapeSourceProxyColumns StringList `gorm:"type:jsonb;default:'[]'"`
	ScrapeSourceListColumns  StringList `gorm:"type:jsonb;default:'[]'"`

	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

// WorkspaceSubscription stores an entitlement snapshot. A future billing
// provider can update it without changing resource ownership or membership.
type WorkspaceSubscription struct {
	WorkspaceID uint `gorm:"primaryKey"`

	PlanCode string `gorm:"not null;size:64;default:'self-hosted'"`
	Status   string `gorm:"not null;size:24;default:'active';index"`

	IncludedActiveRoutes        uint64 `gorm:"not null;default:0"`
	AdditionalActiveRoutes      uint64 `gorm:"not null;default:0"`
	OverageMode                 string `gorm:"not null;size:16;default:'unlimited'"`
	OverageActiveRoutes         uint64 `gorm:"not null;default:0"`
	IncludedOperators           uint32 `gorm:"not null;default:0"`
	StatisticsRetentionDays     uint32 `gorm:"not null;default:0"`
	MinimumCheckIntervalSeconds uint32 `gorm:"not null;default:0"`
	// Monthly allowances; zero inherits the instance default. Check and scrape
	// cadence derive from these unless the workspace chose a fixed interval.
	MonthlyChecks  uint64 `gorm:"not null;default:0"`
	MonthlyScrapes uint64 `gorm:"not null;default:0"`
	// Unlimited removes the monthly limit. Such a workspace must choose a
	// fixed interval, because there is no allowance to spread.
	UnlimitedChecks  bool `gorm:"not null;default:false"`
	UnlimitedScrapes bool `gorm:"not null;default:false"`

	BillingProvider        string `gorm:"size:32;default:''" json:"-"`
	ProviderCustomerID     string `gorm:"size:191;default:''" json:"-"`
	ProviderSubscriptionID string `gorm:"size:191;default:''" json:"-"`
	CurrentPeriodStart     *time.Time
	CurrentPeriodEnd       *time.Time
	CancelAtPeriodEnd      bool `gorm:"not null;default:false"`

	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

func (subscription *WorkspaceSubscription) Normalize() error {
	subscription.PlanCode = strings.TrimSpace(subscription.PlanCode)
	if subscription.PlanCode == "" {
		subscription.PlanCode = "self-hosted"
	}
	subscription.Status = strings.ToLower(strings.TrimSpace(subscription.Status))
	if subscription.Status == "" {
		subscription.Status = WorkspaceSubscriptionStatusActive
	}
	subscription.OverageMode = strings.ToLower(strings.TrimSpace(subscription.OverageMode))
	switch subscription.OverageMode {
	case WorkspaceOverageDisabled, WorkspaceOverageAllowed, WorkspaceOverageUnlimited:
		return nil
	default:
		return ErrInvalidWorkspaceOverageMode
	}
}

// EffectiveMonthlyChecks applies the instance default to an unset allowance.
func (subscription WorkspaceSubscription) EffectiveMonthlyChecks(instanceDefault uint64) uint64 {
	if subscription.MonthlyChecks > 0 {
		return subscription.MonthlyChecks
	}
	return instanceDefault
}

// EffectiveMonthlyScrapes applies the instance default to an unset allowance.
func (subscription WorkspaceSubscription) EffectiveMonthlyScrapes(instanceDefault uint64) uint64 {
	if subscription.MonthlyScrapes > 0 {
		return subscription.MonthlyScrapes
	}
	return instanceDefault
}

// ChecksUnlimited reports whether the workspace has no monthly check limit,
// either set on its subscription or inherited from an unlimited instance
// default. An explicit monthly allowance overrides an unlimited default.
func (subscription WorkspaceSubscription) ChecksUnlimited(instanceUnlimited bool) bool {
	return subscription.UnlimitedChecks || (subscription.MonthlyChecks == 0 && instanceUnlimited)
}

// ScrapesUnlimited is ChecksUnlimited for scrapes.
func (subscription WorkspaceSubscription) ScrapesUnlimited(instanceUnlimited bool) bool {
	return subscription.UnlimitedScrapes || (subscription.MonthlyScrapes == 0 && instanceUnlimited)
}

func (subscription WorkspaceSubscription) IncludedCapacity() uint64 {
	return subscription.IncludedActiveRoutes + subscription.AdditionalActiveRoutes
}

func (subscription WorkspaceSubscription) ActivationLimit() (uint64, bool) {
	switch subscription.OverageMode {
	case WorkspaceOverageUnlimited:
		return 0, true
	case WorkspaceOverageAllowed:
		return subscription.IncludedCapacity() + subscription.OverageActiveRoutes, false
	default:
		return subscription.IncludedCapacity(), false
	}
}

type WorkspaceUsagePeriod struct {
	WorkspaceID uint      `gorm:"primaryKey"`
	PeriodStart time.Time `gorm:"primaryKey"`
	PeriodEnd   time.Time `gorm:"not null;index"`

	ActiveRoutes     uint64 `gorm:"not null;default:0"`
	PeakActiveRoutes uint64 `gorm:"not null;default:0"`
	CheckAttempts    uint64 `gorm:"not null;default:0"`
	// Checks is what monthly check allowances charge: one outbound check
	// request for one workspace, retries included. The checker meters it in
	// memory and flushes it every few seconds, independently of the
	// statistics pipeline that maintains CheckAttempts and may drop results.
	Checks uint64 `gorm:"not null;default:0"`
	// ProtocolChecks counts protocol checks, each of which may make several
	// requests. Checks ÷ ProtocolChecks estimates requests per check.
	ProtocolChecks uint64 `gorm:"not null;default:0"`
	// Scrapes counts one fetch of one subscribed source for one workspace.
	Scrapes         uint64 `gorm:"not null;default:0"`
	ManagedRequests uint64 `gorm:"not null;default:0"`
	ManagedBytes    uint64 `gorm:"not null;default:0"`

	CreatedAt time.Time `gorm:"autoCreateTime"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
}

// WorkspaceUsageFlush is the last check usage batch a checker process added
// to WorkspaceUsagePeriod. A batch is retried unchanged when its commit was not
// acknowledged, and a sequence at or below the recorded one is skipped, so a
// retry never charges the same requests twice.
type WorkspaceUsageFlush struct {
	Instance  string    `gorm:"primaryKey;size:64"`
	Sequence  uint64    `gorm:"not null"`
	UpdatedAt time.Time `gorm:"not null;index"`
}
