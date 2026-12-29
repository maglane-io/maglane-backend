package searxng

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"

	"maglane/internal/config"
	"maglane/internal/domain"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/scrapestore"
	"maglane/internal/support"
)

const (
	searxngLeaderLockKey     = "maglane:leader:searxng"
	searxngRunLockKey        = "maglane:lock:searxng:run"
	stateWriteTimeout        = 5 * time.Second
	minScheduledRetryBackoff = time.Minute
	maxLeaderPollSlice       = 5 * time.Minute
	maxExpansionsPerRun      = 15
	probeConcurrency         = 4
	minProbesPerRun          = 40
	maxProbesPerRun          = 120
	maxTransientCooldown     = 6 * time.Hour
)

var (
	ErrNotEnabled     = errors.New("SearXNG plugin is not enabled and configured")
	ErrRunInProgress  = errors.New("a SearXNG discovery run is already in progress")
	ErrServiceStopped = errors.New("the SearXNG plugin service is not running")

	errConfigChangedDuringRun = errors.New("SearXNG was disabled or retargeted during the run; its results were discarded")
)

// SourceManager creates and removes the plugin's workspace subscriptions.
// SaveSources runs afterSave, and DeleteSources runs afterDelete, inside the
// transaction that changes the subscriptions, so provenance never drifts from
// them. DeleteSources only removes subscriptions the plugin created.
type SourceManager interface {
	SaveSources(ctx context.Context, workspaceID uint, urls []string, tagIDs []uint64, afterSave func(tx *gorm.DB, sites []domain.ScrapeSite) error) ([]domain.ScrapeSite, error)
	DeleteSources(ctx context.Context, workspaceID uint, siteIDs []uint64, afterDelete func(tx *gorm.DB, deleted []uint64) error) ([]domain.ScrapeSite, error)
	DeleteOrphans(ctx context.Context) (int64, error)
	EnqueueSources(sites []domain.ScrapeSite) error
	RemoveQueuedSources(sites []domain.ScrapeSite) error
}

type defaultSourceManager struct{}

func (defaultSourceManager) SaveSources(ctx context.Context, workspaceID uint, urls []string, tagIDs []uint64, afterSave func(tx *gorm.DB, sites []domain.ScrapeSite) error) ([]domain.ScrapeSite, error) {
	return scrapestore.SaveManagedScrapingSources(ctx, workspaceID, urls, domain.ScrapeFetchHTTP, tagIDs, domain.ScrapeSourceManagedBySearXNG, afterSave)
}

func (defaultSourceManager) DeleteSources(ctx context.Context, workspaceID uint, siteIDs []uint64, afterDelete func(tx *gorm.DB, deleted []uint64) error) ([]domain.ScrapeSite, error) {
	return scrapestore.DeleteManagedScrapeSiteRelations(ctx, workspaceID, siteIDs, domain.ScrapeSourceManagedBySearXNG, afterDelete)
}

func (defaultSourceManager) DeleteOrphans(ctx context.Context) (int64, error) {
	return scrapestore.DeleteOrphanScrapeSites(ctx)
}

func (defaultSourceManager) EnqueueSources(sites []domain.ScrapeSite) error {
	return sitequeue.PublicScrapeSiteQueue.AddToQueue(sites)
}

func (defaultSourceManager) RemoveQueuedSources(sites []domain.ScrapeSite) error {
	return sitequeue.PublicScrapeSiteQueue.RemoveFromQueue(sites)
}

type ServiceOptions struct {
	Client        SearchClient
	Expander      CandidateExpander
	Prober        CandidateProber
	Sources       SourceManager
	ConfigFunc    func() config.SearXNGPluginConfig
	Now           func() time.Time
	RunWithLeader func(ctx context.Context, key string, ttl time.Duration, run func(context.Context)) error
	RunWithLock   func(ctx context.Context, key string, ttl time.Duration, run func(context.Context) error) error
}

type RunSummary struct {
	Status          string     `json:"status"`
	Error           string     `json:"error,omitempty"`
	WorkspaceID     uint       `json:"workspace_id"`
	QueriesRun      int        `json:"queries_run"`
	CandidatesFound int        `json:"candidates_found"`
	SourcesAdded    int        `json:"sources_added"`
	SourcesPruned   int        `json:"sources_pruned"`
	ActiveSources   int64      `json:"active_sources"`
	RanAt           time.Time  `json:"ran_at"`
	NextRunAt       *time.Time `json:"next_run_at,omitempty"`
}

type StatusSnapshot struct {
	Enabled                 bool       `json:"enabled"`
	Active                  bool       `json:"active"`
	BaseURL                 string     `json:"base_url"`
	TargetWorkspaceID       uint       `json:"target_workspace_id"`
	IntervalMinutes         uint32     `json:"interval_minutes"`
	MaxActiveSources        uint32     `json:"max_active_sources"`
	ActiveDiscoveredSources int64      `json:"active_discovered_sources"`
	PrunedDiscoveredSources int64      `json:"pruned_discovered_sources"`
	InCooldownSources       int64      `json:"in_cooldown_sources"`
	LastStatus              string     `json:"last_status"`
	LastError               string     `json:"last_error"`
	LastRunAt               *time.Time `json:"last_run_at"`
	NextRunAt               *time.Time `json:"next_run_at"`
	LastQueriesRun          int        `json:"last_queries_run"`
	LastCandidatesFound     int        `json:"last_candidates_found"`
	LastSourcesAdded        int        `json:"last_sources_added"`
	LastSourcesPruned       int        `json:"last_sources_pruned"`
	TotalSourcesAdded       uint64     `json:"total_sources_added"`
	TotalSourcesPruned      uint64     `json:"total_sources_pruned"`
}

// Service manages the SearXNG auto-discovery lifecycle, status reads, and
// manual/scheduled discovery cycles. It holds no package-level state and stays
// completely parked when disabled.
type Service struct {
	store         *Store
	client        SearchClient
	expander      CandidateExpander
	prober        CandidateProber
	sources       SourceManager
	configFunc    func() config.SearXNGPluginConfig
	now           func() time.Time
	runWithLeader func(ctx context.Context, key string, ttl time.Duration, run func(context.Context)) error
	runWithLock   func(ctx context.Context, key string, ttl time.Duration, run func(context.Context) error) error

	wakeCh         chan struct{}
	configUpdateCh chan struct{}
	runMu          sync.Mutex

	// lifetime is Run's context while Run is active. Manual runs started by
	// TriggerRun use it, and Run waits for them before it returns.
	lifetimeMu sync.Mutex
	lifetime   context.Context
	manualRuns sync.WaitGroup
}

func NewService(db *gorm.DB, opts ...ServiceOptions) *Service {
	var opt ServiceOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.Client == nil {
		opt.Client = NewClient()
	}
	if opt.Now == nil {
		opt.Now = func() time.Time { return time.Now().UTC() }
	}
	if opt.Expander == nil {
		opt.Expander = NewRepoExpander(RepoExpanderOptions{Now: opt.Now})
	}
	if opt.Prober == nil {
		opt.Prober = NewHTTPProber()
	}
	if opt.Sources == nil {
		opt.Sources = defaultSourceManager{}
	}
	if opt.ConfigFunc == nil {
		opt.ConfigFunc = func() config.SearXNGPluginConfig {
			return config.GetConfig().Plugins.SearXNG
		}
	}
	if opt.RunWithLeader == nil {
		opt.RunWithLeader = support.RunWithLeader
	}
	if opt.RunWithLock == nil {
		opt.RunWithLock = support.RunLeaderTaskOnce
	}

	return &Service{
		store:          NewStore(db),
		client:         opt.Client,
		expander:       opt.Expander,
		prober:         opt.Prober,
		sources:        opt.Sources,
		configFunc:     opt.ConfigFunc,
		now:            opt.Now,
		runWithLeader:  opt.RunWithLeader,
		runWithLock:    opt.RunWithLock,
		wakeCh:         make(chan struct{}, 1),
		configUpdateCh: make(chan struct{}, 1),
	}
}

// NotifyConfigChanged wakes the background routine after a settings update.
// Safe to pass directly to config.OnConfigApplied because it never blocks.
func (s *Service) NotifyConfigChanged() {
	if s == nil {
		return
	}
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

func (s *Service) signalActiveConfigUpdate() {
	select {
	case s.configUpdateCh <- struct{}{}:
	default:
	}
}

func (s *Service) currentConfig() config.SearXNGPluginConfig {
	return s.configFunc()
}

// Run executes the background discovery loop until ctx is canceled. When the
// plugin is disabled or incomplete, Run parks on wakeCh without touching Redis,
// PostgreSQL, timers, or the network.
func (s *Service) Run(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.lifetimeMu.Lock()
	s.lifetime = ctx
	s.lifetimeMu.Unlock()
	defer func() {
		s.lifetimeMu.Lock()
		s.lifetime = nil
		s.lifetimeMu.Unlock()
		s.manualRuns.Wait()
	}()

	for ctx.Err() == nil {
		if !s.currentConfig().Active() {
			select {
			case <-ctx.Done():
				return
			case <-s.wakeCh:
				continue
			}
		}

		activeCtx, cancelActive := context.WithCancel(ctx)
		watcherDone := make(chan struct{})
		go func() {
			defer close(watcherDone)
			for {
				select {
				case <-activeCtx.Done():
					return
				case <-s.wakeCh:
					if !s.currentConfig().Active() {
						cancelActive()
						return
					}
					s.signalActiveConfigUpdate()
				}
			}
		}()

		err := s.runWithLeader(activeCtx, searxngLeaderLockKey, support.DefaultLeadershipTTL, func(leaderCtx context.Context) {
			s.runLeaderLoop(leaderCtx)
		})

		cancelActive()
		<-watcherDone

		if err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			log.Warn("SearXNG leader loop stopped; retrying", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-s.wakeCh:
			case <-time.After(time.Second):
			}
		}
	}
}

func (s *Service) runLeaderLoop(ctx context.Context) {
	for ctx.Err() == nil {
		cfg := s.currentConfig()
		if !cfg.Active() {
			return
		}

		wait := s.nextScheduledWait(ctx, cfg)
		if wait > 0 {
			slice := min(wait, maxLeaderPollSlice)
			timer := time.NewTimer(slice)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-s.configUpdateCh:
				timer.Stop()
				continue
			case <-timer.C:
				continue
			}
		}

		summary, err := s.executeCycle(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, ErrRunInProgress) {
				select {
				case <-ctx.Done():
					return
				case <-s.configUpdateCh:
				case <-time.After(15 * time.Second):
				}
				continue
			}
			if errors.Is(err, ErrNotEnabled) {
				return
			}
			log.Warn("SearXNG discovery cycle failed", "error", err)
			select {
			case <-ctx.Done():
				return
			case <-s.configUpdateCh:
			case <-time.After(minScheduledRetryBackoff):
			}
			continue
		}

		log.Info(
			"SearXNG discovery cycle finished",
			"status", summary.Status,
			"workspace_id", summary.WorkspaceID,
			"queries", summary.QueriesRun,
			"candidates", summary.CandidatesFound,
			"added", summary.SourcesAdded,
			"pruned", summary.SourcesPruned,
		)
	}
}

func (s *Service) nextScheduledWait(ctx context.Context, cfg config.SearXNGPluginConfig) time.Duration {
	state, err := s.store.getState(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Warn("SearXNG failed to read schedule state", "error", err)
		}
		return minScheduledRetryBackoff
	}
	if state.NextRunAt == nil {
		return 0
	}
	now := s.now().UTC()
	interval := intervalDuration(cfg)
	// If the admin shortened the interval after the previous run, honor the shorter interval.
	nextRun := state.NextRunAt.UTC()
	if state.LastRunAt != nil {
		recomputed := state.LastRunAt.UTC().Add(interval)
		if recomputed.Before(nextRun) {
			nextRun = recomputed
		}
	}
	if !nextRun.After(now) {
		return 0
	}
	return nextRun.Sub(now)
}

// TriggerRun starts a discovery and pruning cycle in the background and
// returns at once; the outcome lands in the persisted status. It rejects calls
// when the plugin is disabled, when Run is not active, or when this instance is
// already running a cycle. If another instance holds the run lock, the
// background cycle is skipped.
func (s *Service) TriggerRun() error {
	if s == nil {
		return errors.New("searxng: service is unavailable")
	}
	if !s.currentConfig().Active() {
		return ErrNotEnabled
	}
	s.lifetimeMu.Lock()
	defer s.lifetimeMu.Unlock()
	ctx := s.lifetime
	if ctx == nil || ctx.Err() != nil {
		return ErrServiceStopped
	}
	if !s.runMu.TryLock() {
		return ErrRunInProgress
	}
	s.manualRuns.Add(1)
	go func() {
		defer s.manualRuns.Done()
		defer s.runMu.Unlock()
		summary, err := s.executeCycleLocked(ctx)
		switch {
		case errors.Is(err, ErrRunInProgress):
			log.Info("SearXNG manual run skipped; another instance is running a cycle")
		case err != nil && ctx.Err() == nil:
			log.Warn("SearXNG manual discovery run failed", "error", err)
		case err == nil:
			log.Info("SearXNG manual discovery run finished", "status", summary.Status, "added", summary.SourcesAdded, "pruned", summary.SourcesPruned)
		}
	}()
	return nil
}

// RunNow runs a discovery and pruning cycle and waits for it. It rejects calls
// when the plugin is disabled or when another cycle is already running.
func (s *Service) RunNow(ctx context.Context) (RunSummary, error) {
	if s == nil {
		return RunSummary{}, errors.New("searxng: service is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !s.currentConfig().Active() {
		return RunSummary{}, ErrNotEnabled
	}
	return s.executeCycle(ctx)
}

// Status returns the combined configuration summary, persisted last-run state,
// and active/pruned/cooldown counts for the target workspace.
func (s *Service) Status(ctx context.Context) (StatusSnapshot, error) {
	if s == nil {
		return StatusSnapshot{}, errors.New("searxng: service is unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := s.currentConfig()
	state, err := s.store.getState(ctx)
	if err != nil {
		return StatusSnapshot{}, err
	}
	counts, err := s.store.getSummaryCounts(ctx, cfg.TargetWorkspaceID, s.now())
	if err != nil {
		return StatusSnapshot{}, err
	}
	status := state.LastStatus
	if status == "" {
		status = "idle"
	}
	return StatusSnapshot{
		Enabled:                 cfg.Enabled,
		Active:                  cfg.Active(),
		BaseURL:                 cfg.BaseURL,
		TargetWorkspaceID:       cfg.TargetWorkspaceID,
		IntervalMinutes:         cfg.IntervalMinutes,
		MaxActiveSources:        cfg.MaxActiveSources,
		ActiveDiscoveredSources: counts.ActiveSources,
		PrunedDiscoveredSources: counts.PrunedSources,
		InCooldownSources:       counts.InCooldownSources,
		LastStatus:              status,
		LastError:               state.LastError,
		LastRunAt:               state.LastRunAt,
		NextRunAt:               state.NextRunAt,
		LastQueriesRun:          state.LastQueriesRun,
		LastCandidatesFound:     state.LastCandidatesFound,
		LastSourcesAdded:        state.LastSourcesAdded,
		LastSourcesPruned:       state.LastSourcesPruned,
		TotalSourcesAdded:       state.TotalSourcesAdded,
		TotalSourcesPruned:      state.TotalSourcesPruned,
	}, nil
}

func (s *Service) ValidateTargetWorkspace(ctx context.Context, workspaceID uint, autoTagIDs []uint64) error {
	if s == nil {
		return errors.New("searxng: service is unavailable")
	}
	return s.store.ValidateTargetWorkspace(ctx, workspaceID, autoTagIDs)
}

func (s *Service) ListEligibleWorkspaces(ctx context.Context) ([]EligibleWorkspace, error) {
	if s == nil {
		return nil, errors.New("searxng: service is unavailable")
	}
	return s.store.ListEligibleWorkspaces(ctx)
}

func (s *Service) executeCycle(ctx context.Context) (RunSummary, error) {
	if !s.runMu.TryLock() {
		return RunSummary{}, ErrRunInProgress
	}
	defer s.runMu.Unlock()
	return s.executeCycleLocked(ctx)
}

// executeCycleLocked runs one cycle under the cluster-wide run lock. The caller
// holds runMu.
func (s *Service) executeCycleLocked(ctx context.Context) (RunSummary, error) {
	var summary RunSummary
	err := s.runWithLock(ctx, searxngRunLockKey, support.DefaultLeadershipTTL, func(runCtx context.Context) error {
		var runErr error
		summary, runErr = s.runCycleLocked(runCtx)
		return runErr
	})
	if errors.Is(err, support.ErrLeaderLockNotAcquired) {
		return RunSummary{}, ErrRunInProgress
	}
	return summary, err
}

func (s *Service) runCycleLocked(ctx context.Context) (RunSummary, error) {
	cfg := s.currentConfig()
	if !cfg.Active() {
		return RunSummary{}, ErrNotEnabled
	}
	if err := cfg.Validate(); err != nil {
		return RunSummary{}, err
	}

	now := s.now().UTC()
	nextRun := now.Add(intervalDuration(cfg))
	state, err := s.store.getState(ctx)
	if err != nil {
		return RunSummary{}, err
	}

	persistError := func(statusErr error, queriesRun, candidatesFound, pruned int) {
		state.LastRunAt = &now
		state.NextRunAt = &nextRun
		state.LastStatus = "error"
		state.LastError = statusErr.Error()
		state.LastQueriesRun = queriesRun
		state.LastCandidatesFound = candidatesFound
		state.LastSourcesAdded = 0
		state.LastSourcesPruned = pruned
		state.TotalSourcesPruned += uint64(max(0, pruned))
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateWriteTimeout)
		defer cancel()
		if saveErr := s.store.saveState(saveCtx, state); saveErr != nil {
			log.Warn("SearXNG failed to save error state", "error", saveErr)
		}
	}

	if err := s.store.ValidateTargetWorkspace(ctx, cfg.TargetWorkspaceID, cfg.AutoTagIDs); err != nil {
		persistError(err, 0, 0, 0)
		return RunSummary{
			Status:      "error",
			Error:       err.Error(),
			WorkspaceID: cfg.TargetWorkspaceID,
			RanAt:       now,
			NextRunAt:   &nextRun,
		}, err
	}

	prunedCount, activeCount, err := s.pruneTrackedSources(ctx, cfg, now)
	if err != nil {
		persistError(err, 0, 0, 0)
		return RunSummary{
			Status:      "error",
			Error:       err.Error(),
			WorkspaceID: cfg.TargetWorkspaceID,
			RanAt:       now,
			NextRunAt:   &nextRun,
		}, err
	}

	availableSlots := int(cfg.MaxActiveSources) - int(activeCount)
	if availableSlots <= 0 {
		state.LastRunAt = &now
		state.NextRunAt = &nextRun
		state.LastStatus = "capped"
		state.LastError = ""
		state.LastQueriesRun = 0
		state.LastCandidatesFound = 0
		state.LastSourcesAdded = 0
		state.LastSourcesPruned = prunedCount
		state.TotalSourcesPruned += uint64(max(0, prunedCount))
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateWriteTimeout)
		defer cancel()
		if err := s.store.saveState(saveCtx, state); err != nil {
			return RunSummary{}, err
		}
		return RunSummary{
			Status:        "capped",
			WorkspaceID:   cfg.TargetWorkspaceID,
			SourcesPruned: prunedCount,
			ActiveSources: activeCount,
			RanAt:         now,
			NextRunAt:     &nextRun,
		}, nil
	}

	type candidateEntry struct {
		url   string
		query string
	}

	rawHits := make([]candidateEntry, 0, 64)
	seenRaw := make(map[string]struct{}, 64)
	queriesAttempted := 0
	queriesSucceeded := 0
	var queryErrors []string
	var firstQueryErr error

	timeout := time.Duration(cfg.RequestTimeoutMS) * time.Millisecond
	pages := int(cfg.PagesPerQuery)
	if pages < 1 {
		pages = 1
	}

	for _, rawQuery := range cfg.Queries {
		query := strings.TrimSpace(rawQuery)
		if query == "" {
			continue
		}
		for page := 1; page <= pages; page++ {
			if ctx.Err() != nil {
				return RunSummary{}, ctx.Err()
			}
			queriesAttempted++
			resp, searchErr := s.client.Search(ctx, SearchRequest{
				BaseURL:   cfg.BaseURL,
				Query:     query,
				Engines:   cfg.Engines,
				TimeRange: cfg.TimeRange,
				Page:      page,
				Timeout:   timeout,
			})
			if searchErr != nil {
				if firstQueryErr == nil {
					firstQueryErr = searchErr
				}
				queryErrors = append(queryErrors, searchErr.Error())
				break
			}
			queriesSucceeded++
			for _, result := range resp.Results {
				rawURL := strings.TrimSpace(result.URL)
				if rawURL == "" {
					continue
				}
				if _, dup := seenRaw[rawURL]; dup {
					continue
				}
				seenRaw[rawURL] = struct{}{}
				rawHits = append(rawHits, candidateEntry{url: rawURL, query: query})
			}
			if len(resp.Results) == 0 {
				break
			}
		}
	}

	if queriesAttempted > 0 && queriesSucceeded == 0 {
		persistError(firstQueryErr, queriesAttempted, 0, prunedCount)
		return RunSummary{
			Status:        "error",
			Error:         firstQueryErr.Error(),
			WorkspaceID:   cfg.TargetWorkspaceID,
			QueriesRun:    queriesAttempted,
			SourcesPruned: prunedCount,
			ActiveSources: activeCount,
			RanAt:         now,
			NextRunAt:     &nextRun,
		}, firstQueryErr
	}

	// Searches can take minutes. Discard their results before expanding or
	// probing if an admin disabled or retargeted the plugin meanwhile.
	if len(rawHits) > 0 {
		if latest := s.currentConfig(); !latest.Active() || latest.TargetWorkspaceID != cfg.TargetWorkspaceID {
			persistError(errConfigChangedDuringRun, queriesAttempted, len(rawHits), prunedCount)
			return RunSummary{}, errConfigChangedDuringRun
		}
	}

	fullCooldown := time.Duration(cfg.CooldownHours) * time.Hour
	cooldownUntil := now.Add(fullCooldown)
	transientCooldownUntil := now.Add(min(fullCooldown, maxTransientCooldown))

	// Check cooldown state for expandable repo/folder/gist containers in one
	// batch before calling upstream code-host APIs.
	containerURLs := make([]string, 0, 16)
	seenContainerURLs := make(map[string]struct{}, 16)
	for _, hit := range rawHits {
		if target, ok := ParseExpandableURL(hit.url); ok {
			if _, dup := seenContainerURLs[target.CanonicalURL]; !dup {
				seenContainerURLs[target.CanonicalURL] = struct{}{}
				containerURLs = append(containerURLs, target.CanonicalURL)
			}
		}
	}
	trackedContainers, err := s.store.loadTrackedSourcesByURLs(ctx, cfg.TargetWorkspaceID, containerURLs)
	if err != nil {
		persistError(err, queriesAttempted, 0, prunedCount)
		return RunSummary{}, err
	}

	candidates := make([]candidateEntry, 0, len(rawHits))
	seenCandidates := make(map[string]struct{}, len(rawHits))
	rejectedRecords := make([]rejectedSourceRecord, 0, 16)
	expandedContainers := make(map[string]struct{}, len(containerURLs))
	expansionsUsed := 0

	appendCandidate := func(rawURL, query string) {
		normalized, ok := FilterCandidateURL(rawURL)
		if !ok {
			return
		}
		if _, dup := seenCandidates[normalized]; dup {
			return
		}
		seenCandidates[normalized] = struct{}{}
		candidates = append(candidates, candidateEntry{url: normalized, query: query})
	}

	for _, hit := range rawHits {
		if ctx.Err() != nil {
			return RunSummary{}, ctx.Err()
		}
		if target, ok := ParseExpandableURL(hit.url); ok {
			if _, done := expandedContainers[target.CanonicalURL]; done {
				continue
			}
			expandedContainers[target.CanonicalURL] = struct{}{}
			if tracked, exists := trackedContainers[target.CanonicalURL]; exists {
				if tracked.CooldownUntil != nil && tracked.CooldownUntil.After(now) {
					continue
				}
			}
			if s.expander != nil && expansionsUsed < maxExpansionsPerRun {
				expansionsUsed++
				target.GitHubToken = cfg.GitHubToken
				expRes, expErr := s.expander.Expand(ctx, target)
				if ctx.Err() != nil {
					return RunSummary{}, ctx.Err()
				}
				if expErr != nil {
					log.Debug("SearXNG container expansion failed", "url", target.CanonicalURL, "error", expErr)
				}
				for _, expandedURL := range expRes.URLs {
					appendCandidate(expandedURL, hit.query)
				}
				if len(expRes.URLs) == 0 {
					until := cooldownUntil
					reason := "expand_no_files"
					if expRes.Transient {
						until = transientCooldownUntil
						reason = "expand_transient_error"
					}
					rejectedRecords = append(rejectedRecords, rejectedSourceRecord{
						URL:           target.CanonicalURL,
						Query:         hit.query,
						Reason:        reason,
						CooldownUntil: until,
					})
				}
				continue
			}
			// If expansion budget is exhausted, single-file gists can still be
			// rewritten directly to their raw endpoint without an API call.
			if target.Kind == ExpandTargetGitHubGist {
				appendCandidate(hit.url, hit.query)
			}
			continue
		}
		appendCandidate(hit.url, hit.query)
	}

	candidateURLs := make([]string, 0, len(candidates))
	for _, c := range candidates {
		candidateURLs = append(candidateURLs, c.url)
	}

	subscribedURLs, err := s.store.loadWorkspaceSubscribedURLs(ctx, cfg.TargetWorkspaceID)
	if err != nil {
		persistError(err, queriesAttempted, len(candidates), prunedCount)
		return RunSummary{}, err
	}
	trackedByURL, err := s.store.loadTrackedSourcesByURLs(ctx, cfg.TargetWorkspaceID, candidateURLs)
	if err != nil {
		persistError(err, queriesAttempted, len(candidates), prunedCount)
		return RunSummary{}, err
	}

	addBudget := min(availableSlots, int(cfg.MaxNewSourcesPerRun))
	eligible := make([]candidateEntry, 0, len(candidates))
	touchActiveURLs := make([]string, 0, len(candidates))

	for _, cand := range candidates {
		if _, alreadySubscribed := subscribedURLs[cand.url]; alreadySubscribed {
			if tracked, ok := trackedByURL[cand.url]; ok && tracked.Status == domain.SearXNGSourceStatusActive {
				touchActiveURLs = append(touchActiveURLs, cand.url)
			}
			// Preserve manually added sources untouched.
			continue
		}
		if tracked, ok := trackedByURL[cand.url]; ok {
			if tracked.CooldownUntil != nil && tracked.CooldownUntil.After(now) {
				continue
			}
		}
		eligible = append(eligible, cand)
	}

	if len(touchActiveURLs) > 0 {
		if err := s.store.touchActiveSourcesLastSeen(ctx, cfg.TargetWorkspaceID, touchActiveURLs, now); err != nil {
			log.Warn("SearXNG failed to update last_seen_at for active sources", "error", err)
		}
	}

	toAdd := make([]candidateEntry, 0, min(addBudget, len(eligible)))
	if len(eligible) > 0 && addBudget > 0 {
		if latest := s.currentConfig(); !latest.Active() || latest.TargetWorkspaceID != cfg.TargetWorkspaceID {
			persistError(errConfigChangedDuringRun, queriesAttempted, len(candidates), prunedCount)
			return RunSummary{}, errConfigChangedDuringRun
		}

		if s.prober == nil {
			toAdd = append(toAdd, eligible[:min(addBudget, len(eligible))]...)
		} else {
			probeLimit := min(len(eligible), min(max(addBudget*4, minProbesPerRun), maxProbesPerRun))
			for idx := 0; idx < probeLimit && len(toAdd) < addBudget; {
				if ctx.Err() != nil {
					return RunSummary{}, ctx.Err()
				}
				remainingBudget := addBudget - len(toAdd)
				waveSize := min(probeConcurrency, remainingBudget, probeLimit-idx)
				wave := eligible[idx : idx+waveSize]
				results := make([]ProbeResult, waveSize)

				var wg sync.WaitGroup
				for i, cand := range wave {
					wg.Add(1)
					go func(pos int, targetURL string) {
						defer wg.Done()
						results[pos] = s.prober.Probe(ctx, ProbeRequest{
							URL:           targetURL,
							Timeout:       timeout,
							RespectRobots: cfg.RespectRobots,
						})
					}(i, cand.url)
				}
				wg.Wait()

				idx += waveSize

				for i, res := range results {
					cand := wave[i]
					if res.Accepted {
						if len(toAdd) < addBudget {
							toAdd = append(toAdd, cand)
						}
						continue
					}
					if ctx.Err() != nil || res.RejectReason == "probe_canceled" {
						continue
					}
					until := cooldownUntil
					if res.Transient {
						until = transientCooldownUntil
					}
					reason := res.RejectReason
					if reason == "" {
						reason = "probe_rejected"
					}
					rejectedRecords = append(rejectedRecords, rejectedSourceRecord{
						URL:           cand.url,
						Query:         cand.query,
						Reason:        reason,
						CooldownUntil: until,
					})
				}
			}
		}
	}

	if len(rejectedRecords) > 0 || len(toAdd) > 0 {
		// Accepted probes do not look at ctx, so a run canceled during its last
		// wave arrives here with results. Another leader may be running already.
		if ctx.Err() != nil {
			return RunSummary{}, ctx.Err()
		}
		// Searches and probes can take minutes. Discard their results if an
		// admin disabled or retargeted the plugin meanwhile.
		if latest := s.currentConfig(); !latest.Active() || latest.TargetWorkspaceID != cfg.TargetWorkspaceID {
			persistError(errConfigChangedDuringRun, queriesAttempted, len(candidates), prunedCount)
			return RunSummary{}, errConfigChangedDuringRun
		}
	}

	if len(rejectedRecords) > 0 {
		if err := s.store.recordRejectedSources(ctx, cfg.TargetWorkspaceID, rejectedRecords, now); err != nil {
			log.Warn("SearXNG failed to record rejected candidate cooldowns", "error", err)
		}
	}

	addedCount := 0
	if len(toAdd) > 0 {
		urlsToAdd := make([]string, 0, len(toAdd))
		queryByURL := make(map[string]string, len(toAdd))
		for _, cand := range toAdd {
			urlsToAdd = append(urlsToAdd, cand.url)
			queryByURL[cand.url] = cand.query
		}

		// Provenance commits in the subscription transaction, so every
		// plugin-managed subscription counts toward the cap and stays prunable.
		sites, saveErr := s.sources.SaveSources(ctx, cfg.TargetWorkspaceID, urlsToAdd, cfg.AutoTagIDs, func(tx *gorm.DB, saved []domain.ScrapeSite) error {
			// The workspace may have gained a non-admin member or invitation
			// since the check at the start of the run. Its row is locked now.
			if err := validateTargetWorkspace(tx, cfg.TargetWorkspaceID, cfg.AutoTagIDs); err != nil {
				return err
			}
			records := make([]discoveredSourceRecord, 0, len(saved))
			for _, site := range saved {
				records = append(records, discoveredSourceRecord{
					URL:          site.URL,
					ScrapeSiteID: site.ID,
					Query:        queryByURL[site.URL],
				})
			}
			return recordDiscoveredSources(tx, cfg.TargetWorkspaceID, records, now)
		})
		if saveErr != nil {
			if ctx.Err() != nil {
				return RunSummary{}, ctx.Err()
			}
			persistError(saveErr, queriesAttempted, len(candidates), prunedCount)
			return RunSummary{}, saveErr
		}

		if len(sites) > 0 {
			if ctx.Err() != nil {
				s.rollbackSavedSources(ctx, cfg.TargetWorkspaceID, sites)
				return RunSummary{}, ctx.Err()
			}
			if enqueueErr := s.sources.EnqueueSources(sites); enqueueErr != nil {
				s.rollbackSavedSources(ctx, cfg.TargetWorkspaceID, sites)
				persistError(enqueueErr, queriesAttempted, len(candidates), prunedCount)
				return RunSummary{}, enqueueErr
			}
			addedCount = len(sites)
		}
	}

	finalStatus := "success"
	finalError := ""
	if len(queryErrors) > 0 {
		finalStatus = "partial"
		finalError = fmt.Sprintf("%d of %d queries failed: %s", len(queryErrors), queriesAttempted, queryErrors[0])
	}

	state.LastRunAt = &now
	state.NextRunAt = &nextRun
	state.LastStatus = finalStatus
	state.LastError = finalError
	state.LastQueriesRun = queriesAttempted
	state.LastCandidatesFound = len(candidates)
	state.LastSourcesAdded = addedCount
	state.LastSourcesPruned = prunedCount
	state.TotalSourcesAdded += uint64(addedCount)
	state.TotalSourcesPruned += uint64(max(0, prunedCount))

	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateWriteTimeout)
	defer cancel()
	if err := s.store.saveState(saveCtx, state); err != nil {
		return RunSummary{}, err
	}

	return RunSummary{
		Status:          finalStatus,
		Error:           finalError,
		WorkspaceID:     cfg.TargetWorkspaceID,
		QueriesRun:      queriesAttempted,
		CandidatesFound: len(candidates),
		SourcesAdded:    addedCount,
		SourcesPruned:   prunedCount,
		ActiveSources:   activeCount + int64(addedCount),
		RanAt:           now,
		NextRunAt:       &nextRun,
	}, nil
}

func (s *Service) pruneTrackedSources(ctx context.Context, cfg config.SearXNGPluginConfig, now time.Time) (prunedCount int, remainingActive int64, err error) {
	active, err := s.store.loadActiveTrackedSources(ctx, cfg.TargetWorkspaceID)
	if err != nil {
		return 0, 0, err
	}
	if len(active) == 0 {
		return 0, 0, nil
	}

	cooldownUntil := now.Add(time.Duration(cfg.CooldownHours) * time.Hour)
	pruneAge := time.Duration(cfg.PruneAfterHours) * time.Hour

	var (
		observationUpdates []sourceObservationUpdate
		unsubscribedIDs    []uint64
		siteIDsToDelete    []uint64
		// pruneBySite maps a scrape site to the tracked source and reason
		// recorded if its subscription is deleted.
		pruneBySite = make(map[uint64]pendingPrune)
	)
	schedulePrune := func(src activeTrackedSource, reason string) {
		siteID := *src.ScrapeSiteID
		siteIDsToDelete = append(siteIDsToDelete, siteID)
		pruneBySite[siteID] = pendingPrune{sourceID: src.ID, reason: reason}
	}

	for _, src := range active {
		// A missing plugin-managed subscription means an admin removed it or
		// replaced it with a manual one. Record that without deleting anything.
		if !src.Subscribed || src.ScrapeSiteID == nil || *src.ScrapeSiteID == 0 {
			unsubscribedIDs = append(unsubscribedIDs, src.ID)
			continue
		}
		if config.IsWebsiteBlocked(src.URL) {
			schedulePrune(src, "website_blacklisted")
			continue
		}

		streak := src.ConsecutiveEmptyScrapes
		observedAt := src.LastObservedScrapeAt
		if src.LastScrapedAt != nil && (observedAt == nil || src.LastScrapedAt.After(*observedAt)) {
			ts := src.LastScrapedAt.UTC()
			observedAt = &ts
			if isEmptyOrFailedScrape(src.LastScrapeStatus, src.LastScrapeProxyCount) {
				streak++
			} else {
				streak = 0
			}
			observationUpdates = append(observationUpdates, sourceObservationUpdate{
				ID:                      src.ID,
				ConsecutiveEmptyScrapes: streak,
				LastObservedScrapeAt:    observedAt,
			})
		}

		if streak >= cfg.PruneEmptyFailures {
			schedulePrune(src, "empty_or_failed_scrapes")
			continue
		}

		// Prune for dead proxies only once the checker has found dead proxies,
		// has an answer for every proxy the source supplied, and none of them is
		// alive. Sources that supplied no proxies follow the failure streak.
		if src.HasStats &&
			!src.CheckerDirty &&
			src.LastScrapedAt != nil &&
			now.Sub(src.FirstDiscoveredAt) >= pruneAge &&
			src.DeadCount > 0 &&
			src.AliveCount == 0 &&
			src.UnknownCount == 0 {
			schedulePrune(src, "no_alive_proxies")
			continue
		}
	}

	if err := s.store.updateSourceObservations(ctx, observationUpdates, now); err != nil {
		return 0, 0, err
	}

	deletedCount := 0
	if len(siteIDsToDelete) > 0 {
		orphaned, delErr := s.sources.DeleteSources(ctx, cfg.TargetWorkspaceID, siteIDsToDelete, func(tx *gorm.DB, deleted []uint64) error {
			byReason := make(map[string][]uint64)
			for _, siteID := range deleted {
				if pending, ok := pruneBySite[siteID]; ok {
					byReason[pending.reason] = append(byReason[pending.reason], pending.sourceID)
				}
			}
			for reason, ids := range byReason {
				if err := markSourcesPruned(tx, ids, reason, cooldownUntil, now); err != nil {
					return err
				}
			}
			deletedCount = len(deleted)
			return nil
		})
		if delErr != nil {
			return 0, 0, fmt.Errorf("searxng: prune workspace sources: %w", delErr)
		}
		s.cleanupOrphans(ctx, orphaned, "prune")
	}

	if len(unsubscribedIDs) > 0 {
		if err := markSourcesPruned(s.store.db.WithContext(ctx), unsubscribedIDs, "unsubscribed", cooldownUntil, now); err != nil {
			return 0, 0, err
		}
	}

	pruned := len(unsubscribedIDs) + deletedCount
	return pruned, int64(max(0, len(active)-pruned)), nil
}

type pendingPrune struct {
	sourceID uint64
	reason   string
}

// rollbackSavedSources undoes a run's new subscriptions and their provenance
// when the run is canceled before it queues them or the scrape queue rejects
// them, matching the manual import path. It also runs after ctx is canceled.
func (s *Service) rollbackSavedSources(ctx context.Context, workspaceID uint, sites []domain.ScrapeSite) {
	siteIDs := make([]uint64, 0, len(sites))
	for _, site := range sites {
		if site.ID > 0 {
			siteIDs = append(siteIDs, site.ID)
		}
	}
	if len(siteIDs) == 0 {
		return
	}
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateWriteTimeout)
	defer cancel()
	orphaned, err := s.sources.DeleteSources(rollbackCtx, workspaceID, siteIDs, func(tx *gorm.DB, deleted []uint64) error {
		return deleteTrackedSources(tx, workspaceID, deleted)
	})
	if err != nil {
		log.Warn("SearXNG rollback failed to remove workspace sources", "workspace_id", workspaceID, "error", err)
		return
	}
	s.cleanupOrphans(ctx, orphaned, "rollback")
}

// cleanupOrphans removes scrape sites that no workspace subscribes to anymore
// from the queue and the database. A workspace may subscribe to one of them
// between the orphan check and the queue removal; those sites go back on the
// queue.
func (s *Service) cleanupOrphans(ctx context.Context, orphaned []domain.ScrapeSite, phase string) {
	if len(orphaned) == 0 {
		return
	}
	if err := s.sources.RemoveQueuedSources(orphaned); err != nil {
		log.Warn("SearXNG failed to remove orphan scrape sites from the queue", "phase", phase, "error", err, "count", len(orphaned))
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stateWriteTimeout)
	defer cancel()
	resubscribed, err := s.store.subscribedSites(cleanupCtx, orphaned)
	if err != nil {
		log.Warn("SearXNG failed to recheck orphan scrape sites", "phase", phase, "error", err)
	} else if len(resubscribed) > 0 {
		if err := s.sources.EnqueueSources(resubscribed); err != nil {
			log.Warn("SearXNG failed to requeue resubscribed scrape sites", "phase", phase, "error", err, "count", len(resubscribed))
		}
	}
	if _, err := s.sources.DeleteOrphans(cleanupCtx); err != nil {
		log.Warn("SearXNG failed to delete orphan scrape sites", "phase", phase, "error", err)
	}
}

func isEmptyOrFailedScrape(status string, proxyCount int) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "error", "empty", "blocked":
		return true
	case "success":
		return proxyCount <= 0
	default:
		return proxyCount <= 0
	}
}

func intervalDuration(cfg config.SearXNGPluginConfig) time.Duration {
	minutes := cfg.IntervalMinutes
	if minutes == 0 {
		minutes = config.DefaultSearXNGIntervalMinutes
	}
	return time.Duration(minutes) * time.Minute
}
