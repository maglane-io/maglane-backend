package searxng

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"maglane/internal/domain"
)

const singletonStateID uint = 1

var (
	ErrTargetWorkspaceRequired  = errors.New("SearXNG requires a target workspace")
	ErrTargetWorkspaceNotFound  = errors.New("SearXNG target workspace was not found")
	ErrTargetWorkspaceNotAdmin  = errors.New("SearXNG target workspace must contain only instance administrators")
	ErrTargetWorkspaceTagAbsent = errors.New("one or more SearXNG automatic tags do not belong to the target workspace")
)

type EligibleWorkspace struct {
	ID       uint          `json:"id"`
	Name     string        `json:"name"`
	Personal bool          `json:"personal"`
	Tags     []EligibleTag `json:"tags" gorm:"-"`
}

// EligibleTag is a proxy tag the plugin can apply to sources it adds to the
// workspace. The settings page lists them because the admin editing the plugin
// need not be a member of the target workspace.
type EligibleTag struct {
	ID          uint64 `json:"id"`
	WorkspaceID uint   `json:"-"`
	Name        string `json:"name"`
	Color       string `json:"color"`
}

type summaryCounts struct {
	ActiveSources     int64
	PrunedSources     int64
	InCooldownSources int64
}

type activeTrackedSource struct {
	ID                      uint64
	WorkspaceID             uint
	URL                     string
	ScrapeSiteID            *uint64
	ConsecutiveEmptyScrapes uint32
	LastObservedScrapeAt    *time.Time
	FirstDiscoveredAt       time.Time
	Subscribed              bool
	LastScrapedAt           *time.Time
	LastScrapeStatus        string
	LastScrapeProxyCount    int
	HasStats                bool
	ProxyCount              int64
	AliveCount              int64
	DeadCount               int64
	UnknownCount            int64
	CheckerDirty            bool
}

type sourceObservationUpdate struct {
	ID                      uint64
	ConsecutiveEmptyScrapes uint32
	LastObservedScrapeAt    *time.Time
}

type discoveredSourceRecord struct {
	URL          string
	ScrapeSiteID uint64
	Query        string
}

type rejectedSourceRecord struct {
	URL           string
	Query         string
	Reason        string
	CooldownUntil time.Time
}

type Store struct {
	db *gorm.DB
}

func NewStore(db *gorm.DB) *Store {
	return &Store{db: db}
}

func (s *Store) dbOrErr() (*gorm.DB, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("searxng: database is not initialized")
	}
	return s.db, nil
}

// ValidateTargetWorkspace enforces that workspaceID exists, has at least one
// member, has only instance-administrator members, has no unexpired pending
// invitations to non-admin accounts, and owns every requested automatic tag.
func (s *Store) ValidateTargetWorkspace(ctx context.Context, workspaceID uint, autoTagIDs []uint64) error {
	db, err := s.dbOrErr()
	if err != nil {
		return err
	}
	if workspaceID == 0 {
		return ErrTargetWorkspaceRequired
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return validateTargetWorkspace(db.WithContext(ctx), workspaceID, autoTagIDs)
}

// validateTargetWorkspace runs ValidateTargetWorkspace's checks on db, which
// may be a transaction that holds the workspace row lock.
func validateTargetWorkspace(db *gorm.DB, workspaceID uint, autoTagIDs []uint64) error {
	var workspaceCount int64
	if err := db.Model(&domain.Workspace{}).Where("id = ?", workspaceID).Count(&workspaceCount).Error; err != nil {
		return fmt.Errorf("searxng: check target workspace: %w", err)
	}
	if workspaceCount == 0 {
		return ErrTargetWorkspaceNotFound
	}

	var memberCount int64
	if err := db.
		Table("workspace_memberships wm").
		Joins("JOIN users u ON u.id = wm.user_id").
		Where("wm.workspace_id = ?", workspaceID).
		Count(&memberCount).Error; err != nil {
		return fmt.Errorf("searxng: count workspace members: %w", err)
	}
	if memberCount == 0 {
		return ErrTargetWorkspaceNotAdmin
	}

	var nonAdminMembers int64
	if err := db.
		Table("workspace_memberships wm").
		Joins("JOIN users u ON u.id = wm.user_id").
		Where("wm.workspace_id = ? AND LOWER(TRIM(u.role)) <> ?", workspaceID, "admin").
		Count(&nonAdminMembers).Error; err != nil {
		return fmt.Errorf("searxng: verify admin-only workspace members: %w", err)
	}
	if nonAdminMembers > 0 {
		return ErrTargetWorkspaceNotAdmin
	}

	if db.Migrator().HasTable(&domain.WorkspaceInvitation{}) {
		var nonAdminInvitations int64
		if err := db.
			Table("workspace_invitations wi").
			Joins("JOIN users u ON u.id = wi.invitee_user_id").
			Where("wi.workspace_id = ? AND wi.expires_at > ? AND LOWER(TRIM(u.role)) <> ?", workspaceID, time.Now().UTC(), "admin").
			Count(&nonAdminInvitations).Error; err != nil {
			return fmt.Errorf("searxng: verify admin-only workspace invitations: %w", err)
		}
		if nonAdminInvitations > 0 {
			return ErrTargetWorkspaceNotAdmin
		}
	}

	if len(autoTagIDs) > 0 {
		unique := dedupeUint64(autoTagIDs)
		var tagCount int64
		if err := db.
			Model(&domain.ProxyTag{}).
			Where("workspace_id = ? AND id IN ?", workspaceID, unique).
			Count(&tagCount).Error; err != nil {
			return fmt.Errorf("searxng: verify target workspace tags: %w", err)
		}
		if tagCount != int64(len(unique)) {
			return ErrTargetWorkspaceTagAbsent
		}
	}

	return nil
}

// ListEligibleWorkspaces returns workspaces that currently satisfy the
// admin-only requirement (all members are instance administrators and no
// unexpired invitation targets a non-admin account).
func (s *Store) ListEligibleWorkspaces(ctx context.Context) ([]EligibleWorkspace, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	query := db.WithContext(ctx).
		Table("workspaces w").
		Select("w.id, w.name, w.personal").
		Where("EXISTS (SELECT 1 FROM workspace_memberships wm JOIN users u ON u.id = wm.user_id WHERE wm.workspace_id = w.id)").
		Where("NOT EXISTS (SELECT 1 FROM workspace_memberships wm JOIN users u ON u.id = wm.user_id WHERE wm.workspace_id = w.id AND LOWER(TRIM(u.role)) <> ?)", "admin")

	if db.Migrator().HasTable(&domain.WorkspaceInvitation{}) {
		query = query.Where(
			"NOT EXISTS (SELECT 1 FROM workspace_invitations wi JOIN users u ON u.id = wi.invitee_user_id WHERE wi.workspace_id = w.id AND wi.expires_at > ? AND LOWER(TRIM(u.role)) <> ?)",
			time.Now().UTC(), "admin",
		)
	}

	var rows []EligibleWorkspace
	if err := query.Order("w.id ASC").Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("searxng: list eligible workspaces: %w", err)
	}
	if len(rows) == 0 {
		return []EligibleWorkspace{}, nil
	}

	ids := make([]uint, len(rows))
	for i := range rows {
		ids[i] = rows[i].ID
		rows[i].Tags = []EligibleTag{}
	}
	var tags []EligibleTag
	if err := db.WithContext(ctx).
		Model(&domain.ProxyTag{}).
		Select("id, workspace_id, name, color").
		Where("workspace_id IN ?", ids).
		Order("name_key ASC, id ASC").
		Scan(&tags).Error; err != nil {
		return nil, fmt.Errorf("searxng: list eligible workspace tags: %w", err)
	}
	index := make(map[uint]int, len(rows))
	for i := range rows {
		index[rows[i].ID] = i
	}
	for _, tag := range tags {
		if i, ok := index[tag.WorkspaceID]; ok {
			rows[i].Tags = append(rows[i].Tags, tag)
		}
	}
	return rows, nil
}

func (s *Store) getState(ctx context.Context) (domain.SearXNGState, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return domain.SearXNGState{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var state domain.SearXNGState
	err = db.WithContext(ctx).Where("id = ?", singletonStateID).First(&state).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.SearXNGState{ID: singletonStateID, LastStatus: "idle"}, nil
	}
	if err != nil {
		return domain.SearXNGState{}, fmt.Errorf("searxng: load state: %w", err)
	}
	return state, nil
}

func (s *Store) saveState(ctx context.Context, state domain.SearXNGState) error {
	db, err := s.dbOrErr()
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	state.ID = singletonStateID
	state.LastError = truncateRunes(strings.TrimSpace(state.LastError), 512)
	return db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"last_run_at",
			"next_run_at",
			"last_status",
			"last_error",
			"last_queries_run",
			"last_candidates_found",
			"last_sources_added",
			"last_sources_pruned",
			"total_sources_added",
			"total_sources_pruned",
			"updated_at",
		}),
	}).Create(&state).Error
}

func (s *Store) getSummaryCounts(ctx context.Context, workspaceID uint, now time.Time) (summaryCounts, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return summaryCounts{}, err
	}
	if workspaceID == 0 {
		return summaryCounts{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var counts summaryCounts
	if err := db.WithContext(ctx).Model(&domain.SearXNGDiscoveredSource{}).
		Where("workspace_id = ? AND status = ?", workspaceID, domain.SearXNGSourceStatusActive).
		Count(&counts.ActiveSources).Error; err != nil {
		return summaryCounts{}, err
	}
	if err := db.WithContext(ctx).Model(&domain.SearXNGDiscoveredSource{}).
		Where("workspace_id = ? AND status = ?", workspaceID, domain.SearXNGSourceStatusPruned).
		Count(&counts.PrunedSources).Error; err != nil {
		return summaryCounts{}, err
	}
	if err := db.WithContext(ctx).Model(&domain.SearXNGDiscoveredSource{}).
		Where("workspace_id = ? AND cooldown_until IS NOT NULL AND cooldown_until > ?", workspaceID, now.UTC()).
		Count(&counts.InCooldownSources).Error; err != nil {
		return summaryCounts{}, err
	}
	return counts, nil
}

func (s *Store) loadActiveTrackedSources(ctx context.Context, workspaceID uint) ([]activeTrackedSource, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return nil, err
	}
	if workspaceID == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	type joinedRow struct {
		ID                      uint64     `gorm:"column:id"`
		WorkspaceID             uint       `gorm:"column:workspace_id"`
		URL                     string     `gorm:"column:url"`
		ScrapeSiteID            *uint64    `gorm:"column:scrape_site_id"`
		ConsecutiveEmptyScrapes uint32     `gorm:"column:consecutive_empty_scrapes"`
		LastObservedScrapeAt    *time.Time `gorm:"column:last_observed_scrape_at"`
		FirstDiscoveredAt       time.Time  `gorm:"column:first_discovered_at"`
		SubSiteID               *uint64    `gorm:"column:sub_site_id"`
		LastScrapedAt           *time.Time `gorm:"column:last_scraped_at"`
		LastScrapeStatus        string     `gorm:"column:last_scrape_status"`
		LastScrapeProxyCount    int        `gorm:"column:last_scrape_proxy_count"`
		StatsSiteID             *uint64    `gorm:"column:stats_site_id"`
		ProxyCount              int64      `gorm:"column:proxy_count"`
		AliveCount              int64      `gorm:"column:alive_count"`
		DeadCount               int64      `gorm:"column:dead_count"`
		UnknownCount            int64      `gorm:"column:unknown_count"`
		CheckerDirty            bool       `gorm:"column:checker_dirty"`
	}

	var rows []joinedRow
	err = db.WithContext(ctx).
		Table("searxng_discovered_sources sds").
		Select(
			"sds.id, sds.workspace_id, sds.url, sds.scrape_site_id, "+
				"sds.consecutive_empty_scrapes, sds.last_observed_scrape_at, sds.first_discovered_at, "+
				"uss.scrape_site_id AS sub_site_id, uss.last_scraped_at, "+
				"COALESCE(uss.last_scrape_status, '') AS last_scrape_status, "+
				"COALESCE(uss.last_scrape_proxy_count, 0) AS last_scrape_proxy_count, "+
				"usss.scrape_site_id AS stats_site_id, "+
				"COALESCE(usss.proxy_count, 0) AS proxy_count, "+
				"COALESCE(usss.alive_count, 0) AS alive_count, "+
				"COALESCE(usss.dead_count, 0) AS dead_count, "+
				"COALESCE(usss.unknown_count, 0) AS unknown_count, "+
				"COALESCE(w.checker_dirty, false) AS checker_dirty",
		).
		Joins("LEFT JOIN workspaces w ON w.id = sds.workspace_id").
		// Only the plugin's own subscription counts. A manual subscription to
		// the same URL leaves the tracked source unsubscribed, so it is never
		// pruned.
		Joins("LEFT JOIN user_scrape_site uss ON uss.workspace_id = sds.workspace_id AND uss.scrape_site_id = sds.scrape_site_id AND uss.managed_by = ?", domain.ScrapeSourceManagedBySearXNG).
		Joins("LEFT JOIN user_scrape_source_stats usss ON usss.workspace_id = sds.workspace_id AND usss.scrape_site_id = sds.scrape_site_id").
		Where("sds.workspace_id = ? AND sds.status = ?", workspaceID, domain.SearXNGSourceStatusActive).
		Order("sds.id ASC").
		Scan(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("searxng: load active tracked sources: %w", err)
	}

	out := make([]activeTrackedSource, 0, len(rows))
	for _, row := range rows {
		out = append(out, activeTrackedSource{
			ID:                      row.ID,
			WorkspaceID:             row.WorkspaceID,
			URL:                     row.URL,
			ScrapeSiteID:            row.ScrapeSiteID,
			ConsecutiveEmptyScrapes: row.ConsecutiveEmptyScrapes,
			LastObservedScrapeAt:    row.LastObservedScrapeAt,
			FirstDiscoveredAt:       row.FirstDiscoveredAt,
			Subscribed:              row.SubSiteID != nil,
			LastScrapedAt:           row.LastScrapedAt,
			LastScrapeStatus:        row.LastScrapeStatus,
			LastScrapeProxyCount:    row.LastScrapeProxyCount,
			HasStats:                row.StatsSiteID != nil,
			ProxyCount:              row.ProxyCount,
			AliveCount:              row.AliveCount,
			DeadCount:               row.DeadCount,
			UnknownCount:            row.UnknownCount,
			CheckerDirty:            row.CheckerDirty,
		})
	}
	return out, nil
}

func (s *Store) loadWorkspaceSubscribedURLs(ctx context.Context, workspaceID uint) (map[string]struct{}, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return nil, err
	}
	if workspaceID == 0 {
		return map[string]struct{}{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var urls []string
	err = db.WithContext(ctx).
		Table("scrape_sites ss").
		Select("ss.url").
		Joins("JOIN user_scrape_site uss ON uss.scrape_site_id = ss.id").
		Where("uss.workspace_id = ?", workspaceID).
		Scan(&urls).Error
	if err != nil {
		return nil, fmt.Errorf("searxng: load workspace scrape sources: %w", err)
	}

	set := make(map[string]struct{}, len(urls))
	for _, u := range urls {
		set[strings.TrimSpace(u)] = struct{}{}
	}
	return set, nil
}

// subscribedSites returns the current scrape sites with the URLs of sites that
// a workspace subscribes to. It matches by URL, like the queue, because a site
// can be deleted and recreated under a new ID.
func (s *Store) subscribedSites(ctx context.Context, sites []domain.ScrapeSite) ([]domain.ScrapeSite, error) {
	db, err := s.dbOrErr()
	if err != nil || len(sites) == 0 {
		return nil, err
	}
	urls := make([]string, 0, len(sites))
	for _, site := range sites {
		urls = append(urls, site.URL)
	}
	var subscribed []domain.ScrapeSite
	err = db.WithContext(ctx).
		Where("url IN ?", urls).
		Where("EXISTS (SELECT 1 FROM user_scrape_site uss WHERE uss.scrape_site_id = scrape_sites.id)").
		Find(&subscribed).Error
	if err != nil {
		return nil, fmt.Errorf("searxng: recheck orphan scrape sites: %w", err)
	}
	return subscribed, nil
}

func (s *Store) loadTrackedSourcesByURLs(ctx context.Context, workspaceID uint, urls []string) (map[string]domain.SearXNGDiscoveredSource, error) {
	db, err := s.dbOrErr()
	if err != nil {
		return nil, err
	}
	result := make(map[string]domain.SearXNGDiscoveredSource, len(urls))
	if workspaceID == 0 || len(urls) == 0 {
		return result, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	const batchSize = 500
	for start := 0; start < len(urls); start += batchSize {
		batch := urls[start:min(start+batchSize, len(urls))]
		var rows []domain.SearXNGDiscoveredSource
		if err := db.WithContext(ctx).
			Where("workspace_id = ? AND url IN ?", workspaceID, batch).
			Find(&rows).Error; err != nil {
			return nil, fmt.Errorf("searxng: load tracked sources: %w", err)
		}
		for _, row := range rows {
			result[row.URL] = row
		}
	}
	return result, nil
}

func (s *Store) updateSourceObservations(ctx context.Context, updates []sourceObservationUpdate, now time.Time) error {
	if len(updates) == 0 {
		return nil
	}
	db, err := s.dbOrErr()
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	return db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		for _, upd := range updates {
			if err := tx.Model(&domain.SearXNGDiscoveredSource{}).
				Where("id = ?", upd.ID).
				Updates(map[string]any{
					"consecutive_empty_scrapes": upd.ConsecutiveEmptyScrapes,
					"last_observed_scrape_at":   upd.LastObservedScrapeAt,
					"updated_at":                now.UTC(),
				}).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// markSourcesPruned records tracked sources as pruned with a re-discovery
// cooldown. db may be a transaction.
func markSourcesPruned(db *gorm.DB, ids []uint64, reason string, cooldownUntil time.Time, now time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	cooldown := cooldownUntil.UTC()
	return db.Model(&domain.SearXNGDiscoveredSource{}).
		Where("id IN ?", ids).
		Updates(map[string]any{
			"status":         domain.SearXNGSourceStatusPruned,
			"scrape_site_id": nil,
			"prune_reason":   truncateRunes(reason, 128),
			"cooldown_until": &cooldown,
			"updated_at":     now.UTC(),
		}).Error
}

// deleteTrackedSources removes provenance for subscriptions a failed run
// rolled back. db may be a transaction.
func deleteTrackedSources(db *gorm.DB, workspaceID uint, siteIDs []uint64) error {
	if workspaceID == 0 || len(siteIDs) == 0 {
		return nil
	}
	return db.Where("workspace_id = ? AND scrape_site_id IN ?", workspaceID, siteIDs).
		Delete(&domain.SearXNGDiscoveredSource{}).Error
}

func (s *Store) touchActiveSourcesLastSeen(ctx context.Context, workspaceID uint, urls []string, now time.Time) error {
	if workspaceID == 0 || len(urls) == 0 {
		return nil
	}
	db, err := s.dbOrErr()
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	const batchSize = 500
	for start := 0; start < len(urls); start += batchSize {
		batch := urls[start:min(start+batchSize, len(urls))]
		if err := db.WithContext(ctx).
			Model(&domain.SearXNGDiscoveredSource{}).
			Where("workspace_id = ? AND status = ? AND url IN ?", workspaceID, domain.SearXNGSourceStatusActive, batch).
			Updates(map[string]any{
				"last_seen_at": now.UTC(),
				"updated_at":   now.UTC(),
			}).Error; err != nil {
			return err
		}
	}
	return nil
}

// recordDiscoveredSources upserts provenance for newly subscribed sources. It
// runs inside the subscription transaction passed as db.
func recordDiscoveredSources(db *gorm.DB, workspaceID uint, records []discoveredSourceRecord, now time.Time) error {
	if workspaceID == 0 || len(records) == 0 {
		return nil
	}

	ts := now.UTC()
	rows := make([]domain.SearXNGDiscoveredSource, 0, len(records))
	for _, rec := range records {
		siteID := rec.ScrapeSiteID
		rows = append(rows, domain.SearXNGDiscoveredSource{
			WorkspaceID:             workspaceID,
			URL:                     rec.URL,
			ScrapeSiteID:            &siteID,
			Query:                   truncateRunes(strings.TrimSpace(rec.Query), 256),
			Status:                  domain.SearXNGSourceStatusActive,
			PruneReason:             "",
			ConsecutiveEmptyScrapes: 0,
			LastObservedScrapeAt:    nil,
			FirstDiscoveredAt:       ts,
			LastSeenAt:              ts,
			CooldownUntil:           nil,
			UpdatedAt:               ts,
		})
	}

	return db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "workspace_id"}, {Name: "url"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"scrape_site_id",
			"query",
			"status",
			"prune_reason",
			"consecutive_empty_scrapes",
			"last_observed_scrape_at",
			"first_discovered_at",
			"last_seen_at",
			"cooldown_until",
			"updated_at",
		}),
	}).CreateInBatches(&rows, 200).Error
}

// recordRejectedSources persists cooldown entries for candidates that failed
// pre-subscription probing or repository expansion, without subscribing them or
// counting them as pruned active sources.
func (s *Store) recordRejectedSources(ctx context.Context, workspaceID uint, records []rejectedSourceRecord, now time.Time) error {
	if workspaceID == 0 || len(records) == 0 {
		return nil
	}
	db, err := s.dbOrErr()
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	ts := now.UTC()
	seen := make(map[string]struct{}, len(records))
	rows := make([]domain.SearXNGDiscoveredSource, 0, len(records))
	for _, rec := range records {
		u := strings.TrimSpace(rec.URL)
		if u == "" {
			continue
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		cooldown := rec.CooldownUntil.UTC()
		rows = append(rows, domain.SearXNGDiscoveredSource{
			WorkspaceID:             workspaceID,
			URL:                     u,
			ScrapeSiteID:            nil,
			Query:                   truncateRunes(strings.TrimSpace(rec.Query), 256),
			Status:                  domain.SearXNGSourceStatusRejected,
			PruneReason:             truncateRunes(strings.TrimSpace(rec.Reason), 128),
			ConsecutiveEmptyScrapes: 0,
			LastObservedScrapeAt:    nil,
			FirstDiscoveredAt:       ts,
			LastSeenAt:              ts,
			CooldownUntil:           &cooldown,
			UpdatedAt:               ts,
		})
	}
	if len(rows) == 0 {
		return nil
	}

	return db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "workspace_id"}, {Name: "url"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"scrape_site_id",
			"query",
			"status",
			"prune_reason",
			"last_seen_at",
			"cooldown_until",
			"updated_at",
		}),
	}).CreateInBatches(&rows, 200).Error
}

func dedupeUint64(values []uint64) []uint64 {
	seen := make(map[uint64]struct{}, len(values))
	out := make([]uint64, 0, len(values))
	for _, v := range values {
		if v == 0 {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func truncateRunes(value string, limit int) string {
	if limit <= 0 || len(value) <= limit {
		return value
	}
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}
