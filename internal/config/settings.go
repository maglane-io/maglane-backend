package config

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/charmbracelet/log"
)

type Config struct {
	Protocols struct {
		HTTP   bool `json:"http"`
		HTTPS  bool `json:"https"`
		Socks4 bool `json:"socks4"`
		Socks5 bool `json:"socks5"`
	} `json:"protocols"`

	Checker struct {
		DynamicThreads bool   `json:"dynamic_threads"`
		Threads        uint32 `json:"threads"`
		MaxThreads     uint32 `json:"max_threads"`
		SaveResponses  bool   `json:"save_responses"`
		Retries        uint32 `json:"retries"`
		Timeout        uint32 `json:"timeout"`
		// MonthlyChecksPerWorkspace is the check allowance of every workspace
		// whose subscription does not set its own. Cadence derives from it.
		MonthlyChecksPerWorkspace uint64 `json:"monthly_checks_per_workspace"`
		// UnlimitedMonthlyChecks removes the default limit. Workspaces that
		// inherit it must choose a fixed check interval.
		UnlimitedMonthlyChecks bool `json:"unlimited_monthly_checks"`

		JudgesThreads uint32  `json:"judges_threads"`
		JudgesTimeout uint32  `json:"judges_timeout"`
		Judges        []judge `json:"judges"`
		JudgeTimer    Timer   `json:"judge_timer"` // Only for production

		UseHttpsForSocks bool     `json:"use_https_for_socks"`
		IpLookup         string   `json:"ip_lookup"`
		StandardHeader   []string `json:"standard_header"`
		ProxyHeader      []string `json:"proxy_header"`
	} `json:"checker"`

	Scraper struct {
		DynamicThreads bool   `json:"dynamic_threads"`
		Threads        uint32 `json:"threads"`
		MaxThreads     uint32 `json:"max_threads"`
		Retries        uint32 `json:"retries"`
		Timeout        uint32 `json:"timeout"`
		RespectRobots  bool   `json:"respect_robots_txt"`

		// MonthlyScrapesPerWorkspace is the scrape allowance of every workspace
		// whose subscription does not set its own. One scrape is one fetch of
		// one subscribed source for one workspace.
		MonthlyScrapesPerWorkspace uint64 `json:"monthly_scrapes_per_workspace"`
		// UnlimitedMonthlyScrapes removes the default limit. Workspaces that
		// inherit it must choose a fixed scrape interval.
		UnlimitedMonthlyScrapes bool `json:"unlimited_monthly_scrapes"`

		ScrapeSites []string `json:"scrape_sites"`
	} `json:"scraper"`

	ProxyLimits ProxyLimitConfig `json:"proxy_limits"`

	Runtime struct {
		ProxyGeoRefreshTimer Timer `json:"proxy_geo_refresh_timer"`
	} `json:"runtime"`

	Plugins PluginConfig `json:"plugins"`

	BlacklistSources []string `json:"blacklist_sources"`
	BlacklistTimer   Timer    `json:"blacklist_timer"`

	WebsiteBlacklist []string `json:"website_blacklist"`

	// LegacyCadence is part of the configuration so that the timers follow it
	// through the settings file and Redis until their conversion commits.
	LegacyCadence *LegacyCadence `json:"legacy_cadence,omitempty"`
}

type judge struct {
	URL   string `json:"url"`
	Regex string `json:"regex"`
}

type Timer struct {
	Days    uint32 `json:"days"`
	Hours   uint32 `json:"hours"`
	Minutes uint32 `json:"minutes"`
	Seconds uint32 `json:"seconds"`
}

type ProxyLimitConfig struct {
	Enabled       bool   `json:"enabled"`
	MaxPerUser    uint32 `json:"max_per_user"`
	ExcludeAdmins bool   `json:"exclude_admins"`
}

type PluginConfig struct {
	GeoLite       GeoLitePluginConfig       `json:"geolite"`
	AbuseIPDB     AbuseIPDBPluginConfig     `json:"abuseipdb"`
	IPGeolocation IPGeolocationPluginConfig `json:"ipgeolocation"`
	SearXNG       SearXNGPluginConfig       `json:"searxng"`
}

type GeoLitePluginConfig struct {
	Enabled       bool   `json:"enabled"`
	APIKey        string `json:"api_key"`
	AutoUpdate    bool   `json:"auto_update"`
	UpdateTimer   Timer  `json:"update_timer"`
	LastUpdatedAt string `json:"last_updated_at,omitempty"`
}

type AbuseIPDBPluginConfig struct {
	Enabled        bool   `json:"enabled"`
	APIKey         string `json:"api_key"`
	MaxAgeInDays   uint32 `json:"max_age_in_days"`
	DailyLimit     int    `json:"daily_limit"`
	DailyRemaining int    `json:"daily_remaining"`
	DailyResetAt   string `json:"daily_reset_at,omitempty"`
	LastCheckedAt  string `json:"last_checked_at,omitempty"`
	LastError      string `json:"last_error,omitempty"`
}

const settingsFilePath = "data/settings.json"

const (
	DefaultMonthlyChecksPerWorkspace  uint64 = 1_500_000
	DefaultMonthlyScrapesPerWorkspace uint64 = 3_000
)

// LegacyCadence holds the checker and scraper timers of settings written before
// monthly allowances existed. Startup converts them once, after the database is
// available, so existing workspaces keep their cadence.
type LegacyCadence struct {
	CheckerTimer *Timer `json:"checker_timer,omitempty"`
	ScraperTimer *Timer `json:"scraper_timer,omitempty"`
}

// PendingLegacyCadence returns timers that still need conversion, or nil.
func PendingLegacyCadence() *LegacyCadence { return GetConfig().LegacyCadence }

// CommitLegacyCadence stores the converted settings and drops the pending
// timers in the same commit. convert follows the rules of UpdateGeoLiteConfig
// and is skipped when another instance has already committed the conversion.
func CommitLegacyCadence(convert func(cfg *Config)) error {
	return updateConfig(configUpdateOptions{source: "legacy cadence"}, func(cfg *Config) {
		if cfg.LegacyCadence == nil {
			return
		}
		convert(cfg)
		cfg.LegacyCadence = nil
	})
}

const (
	settingsDirectoryPath = "data"
	settingsDirectoryMode = 0o700
	settingsFileMode      = 0o600
	minThreadSettingLimit = 1
	defaultThreadFallback = 250
	maxThreadSettingLimit = 2000
)

var (
	//go:embed default_settings.json
	defaultConfig []byte

	configValue atomic.Value
	currentIp   atomic.Value
	configMu    sync.Mutex

	broadcastConfigUpdateFn          = broadcastConfigUpdate
	enforceSettingsFilePermissionsFn = enforceSettingsFilePermissions

	InProductionMode bool
)

func init() {
	// Initialize configValue with a default Config instance
	configValue.Store(Config{})
	currentIp.Store("")
}

func ReadSettings() error {

	data, err := os.ReadFile(settingsFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			log.Warn("Settings file not found, creating with default configuration")

			err = ensureSettingsStoragePermissions()
			if err != nil {
				return fmt.Errorf("config: ensure settings storage: %w", err)
			}

			err = os.WriteFile(settingsFilePath, defaultConfig, settingsFileMode)
			if err != nil {
				return fmt.Errorf("config: write default settings: %w", err)
			}

			data = defaultConfig
		} else {
			return fmt.Errorf("config: read settings file: %w", err)
		}
	}

	if err := enforceSettingsFilePermissionsFn(); err != nil {
		log.Warn("Error enforcing settings file permissions", "error", err)
	}

	newConfig, err := decodeConfig(data)
	if err != nil {
		return fmt.Errorf("config: parse settings file: %w", err)
	}

	if err := applyConfigUpdate(newConfig, configUpdateOptions{source: "file"}); err != nil {
		return fmt.Errorf("config: apply settings from file: %w", err)
	}

	log.Debug("Settings file loaded successfully")
	return nil
}

// decodeConfig parses a settings file or a shared configuration, including
// those written by older releases.
func decodeConfig(data []byte) (Config, error) {
	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return Config{}, err
	}
	applyLegacyDefaults(data, &cfg)
	return cfg, nil
}

func SetConfig(newConfig Config) error {
	err := updateConfig(configUpdateOptions{replaceUnreadable: true, source: "local"}, func(cfg *Config) {
		// Only CommitLegacyCadence ends a pending conversion.
		pending := cfg.LegacyCadence
		*cfg = newConfig
		cfg.LegacyCadence = pending
	})
	if err != nil {
		return fmt.Errorf("config: apply local settings update: %w", err)
	}

	log.Debug("Default Configuration updated and written to file successfully")
	return nil
}

// UpdateGeoLiteConfig changes the current configuration in one step, so it
// cannot undo a concurrent save. updater runs under the update lock and must
// not save settings itself. It runs again on the newer configuration when
// another instance saved in between, so repeating it must be harmless.
func UpdateGeoLiteConfig(updater func(cfg *Config)) error {
	if updater == nil {
		return errors.New("config: geolite updater cannot be nil")
	}

	return updateConfig(configUpdateOptions{source: "geolite"}, updater)
}

func MarkGeoLiteUpdated(ts time.Time) error {
	return UpdateGeoLiteConfig(func(cfg *Config) {
		cfg.Plugins.GeoLite.LastUpdatedAt = ts.UTC().Format(time.RFC3339)
	})
}

// UpdateAbuseIPDBStatus follows the rules of UpdateGeoLiteConfig.
func UpdateAbuseIPDBStatus(updater func(cfg *Config)) error {
	if updater == nil {
		return errors.New("config: abuseipdb updater cannot be nil")
	}

	return updateConfig(configUpdateOptions{source: "abuseipdb"}, updater)
}

type configUpdateOptions struct {
	persistToFile bool
	broadcast     bool
	// base is the shared configuration that a broadcast replaces.
	base string
	// committed marks an update that Redis already holds.
	committed bool
	// replaceUnreadable lets an update replace a shared configuration that
	// cannot be decoded.
	replaceUnreadable bool
	source            string
}

// updateConfig applies update to the authoritative configuration and commits
// the result. configMu is held from the read to the commit, which covers other
// updates in this process. With Redis synchronization the read comes from Redis
// and the commit fails if Redis changed since, which covers other instances.
func updateConfig(opts configUpdateOptions, update func(cfg *Config)) error {
	configMu.Lock()
	defer configMu.Unlock()

	opts.persistToFile, opts.broadcast = true, true
	ctx, client := sharedConfigClient()
	for range configCommitAttempts {
		cfg := GetConfig()
		if client != nil {
			raw, err := readSharedConfig(ctx, client)
			if err != nil {
				return err
			}
			opts.base = raw
			if raw != "" {
				shared, err := decodeConfig([]byte(raw))
				if err == nil {
					cfg = shared
				} else if !opts.replaceUnreadable {
					return fmt.Errorf("config: parse shared configuration: %w", err)
				}
			}
		}

		update(&cfg)
		if err := applyConfigUpdateLocked(cfg, opts); !errors.Is(err, errConfigConflict) {
			return err
		}
	}
	return errConfigConflict
}

func applyConfigUpdate(newConfig Config, opts configUpdateOptions) error {
	configMu.Lock()
	defer configMu.Unlock()
	return applyConfigUpdateLocked(newConfig, opts)
}

// applyConfigUpdateLocked requires configMu.
//
// An update has one commit point. With Redis synchronization it is the SET of
// the shared configuration, and the settings file is only this instance's copy.
// Without it, it is the rename of the settings file. Partial failures:
//
//   - Before the commit, such as staging the file or reaching Redis: nothing
//     changed anywhere and the update returns an error.
//   - PUBLISH after SET: the update succeeds. Other instances keep the old
//     settings until their next update or restart.
//   - The file of a shared update cannot be written: the update succeeds. The
//     file is stale until the next update, and a restart prefers Redis.
//   - The reply to the commit is lost: Redis is read again to find out. Only if
//     that fails too is an error returned for an update that may have been
//     committed; its PUBLISH then brings this instance in line.
func applyConfigUpdateLocked(newConfig Config, opts configUpdateOptions) error {
	normalizeThreadSettings(&newConfig)
	normalizeAllowances(&newConfig)
	if err := newConfig.Plugins.IPGeolocation.Validate(); err != nil {
		return err
	}
	if err := newConfig.Plugins.SearXNG.Validate(); err != nil {
		return err
	}
	newConfig.WebsiteBlacklist = NormalizeWebsiteBlacklist(newConfig.WebsiteBlacklist)

	var errs []error
	var stagedSettingsFilePath string
	cleanupStagedSettingsFile := func() {
		if stagedSettingsFilePath != "" {
			_ = os.Remove(stagedSettingsFilePath)
		}
	}

	if opts.persistToFile {
		data, err := json.MarshalIndent(newConfig, "", "  ")
		if err != nil {
			log.Error("Error marshalling new configuration:", err)
			errs = append(errs, err)
		} else {
			if err := ensureSettingsStoragePermissions(); err != nil {
				log.Error("Error ensuring settings storage permissions:", err)
				errs = append(errs, err)
			} else if stagedFile, err := os.CreateTemp(settingsDirectoryPath, "settings-*.tmp"); err != nil {
				log.Error("Error creating temporary settings file:", err)
				errs = append(errs, err)
			} else {
				stagedSettingsFilePath = stagedFile.Name()
				if _, err := stagedFile.Write(data); err != nil {
					log.Error("Error writing temporary settings file:", err)
					errs = append(errs, err)
				}
				if err := stagedFile.Close(); err != nil {
					log.Error("Error closing temporary settings file:", err)
					errs = append(errs, err)
				}
				if err := os.Chmod(stagedSettingsFilePath, settingsFileMode); err != nil {
					log.Error("Error setting temporary settings file permissions:", err)
					errs = append(errs, err)
				}
			}
		}
	}

	committed := opts.committed
	if err := errors.Join(errs...); err != nil {
		cleanupStagedSettingsFile()
		if !committed {
			return err
		}
		opts.persistToFile, errs = false, nil
	}

	if opts.broadcast {
		payload, err := json.Marshal(newConfig)
		if err != nil {
			log.Error("Error serializing configuration for broadcast:", err)
			errs = append(errs, err)
		} else if committed, err = broadcastConfigUpdateFn(opts.base, payload); err != nil {
			if !errors.Is(err, errConfigConflict) {
				log.Error("Error broadcasting configuration update:", err)
			}
			errs = append(errs, err)
		}
	}

	if err := errors.Join(errs...); err != nil {
		cleanupStagedSettingsFile()
		return err
	}

	if opts.persistToFile {
		if err := os.Rename(stagedSettingsFilePath, settingsFilePath); err != nil {
			log.Error("Error replacing settings file with staged configuration:", err)
			cleanupStagedSettingsFile()
			if !committed {
				return err
			}
		} else if err := enforceSettingsFilePermissionsFn(); err != nil {
			log.Warn("Settings update persisted but failed to enforce file permissions", "error", err)
		}
	}

	configValue.Store(newConfig)
	SetBetweenTime()
	notifyAllowanceListeners()
	updateWebsiteBlocklist(newConfig.WebsiteBlacklist)

	if opts.source != "" {
		log.Debug("Configuration applied", "source", opts.source)
	} else {
		log.Debug("Configuration applied")
	}

	return nil
}

func normalizeThreadSettings(cfg *Config) {
	normalizeIPGeolocation(&cfg.Plugins.IPGeolocation)
	normalizeSearXNG(&cfg.Plugins.SearXNG)
	checkerThreads := cfg.Checker.Threads
	checkerMaxThreads := cfg.Checker.MaxThreads
	cfg.Checker.Threads = clampThreadCount(checkerThreads)
	cfg.Checker.MaxThreads = normalizeMaxThreads(checkerMaxThreads, checkerThreads, defaultThreadFallback, maxThreadSettingLimit)

	scraperThreads := cfg.Scraper.Threads
	scraperMaxThreads := cfg.Scraper.MaxThreads
	cfg.Scraper.Threads = clampThreadCount(scraperThreads)
	cfg.Scraper.MaxThreads = normalizeMaxThreads(scraperMaxThreads, scraperThreads, defaultThreadFallback, maxThreadSettingLimit)

	if cfg.Plugins.AbuseIPDB.MaxAgeInDays == 0 {
		cfg.Plugins.AbuseIPDB.MaxAgeInDays = 30
	}
	if cfg.Plugins.AbuseIPDB.MaxAgeInDays > 365 {
		cfg.Plugins.AbuseIPDB.MaxAgeInDays = 365
	}
}

// A missing or zero instance allowance would stop every workspace that has no
// subscription override, so it falls back to the shipped default.
func normalizeAllowances(cfg *Config) {
	if cfg.Checker.MonthlyChecksPerWorkspace == 0 {
		cfg.Checker.MonthlyChecksPerWorkspace = DefaultMonthlyChecksPerWorkspace
	}
	if cfg.Scraper.MonthlyScrapesPerWorkspace == 0 {
		cfg.Scraper.MonthlyScrapesPerWorkspace = DefaultMonthlyScrapesPerWorkspace
	}
}

func normalizeMaxThreads(maxThreads uint32, threads uint32, fallback uint32, cap uint32) uint32 {
	if maxThreads > 0 {
		return clampThreadCountWithCap(maxThreads, cap)
	}
	if threads > 0 {
		return clampThreadCountWithCap(threads, cap)
	}
	return clampThreadCountWithCap(fallback, cap)
}

func clampThreadCount(threads uint32) uint32 {
	return clampThreadCountWithBounds(threads, minThreadSettingLimit, maxThreadSettingLimit)
}

func clampThreadCountWithCap(value uint32, cap uint32) uint32 {
	return clampThreadCountWithBounds(value, minThreadSettingLimit, cap)
}

func clampThreadCountWithBounds(value uint32, min uint32, max uint32) uint32 {
	if value < min {
		return min
	}
	if value > max {
		return max
	}
	return value
}

func applyLegacyDefaults(raw []byte, cfg *Config) {
	type rawGeoLitePluginConfig struct {
		Enabled       *bool  `json:"enabled"`
		APIKey        string `json:"api_key"`
		AutoUpdate    bool   `json:"auto_update"`
		UpdateTimer   Timer  `json:"update_timer"`
		LastUpdatedAt string `json:"last_updated_at,omitempty"`
	}
	type rawAbuseIPDBPluginConfig struct {
		Enabled        *bool  `json:"enabled"`
		APIKey         string `json:"api_key"`
		MaxAgeInDays   uint32 `json:"max_age_in_days"`
		DailyLimit     int    `json:"daily_limit"`
		DailyRemaining int    `json:"daily_remaining"`
		DailyResetAt   string `json:"daily_reset_at,omitempty"`
		LastCheckedAt  string `json:"last_checked_at,omitempty"`
		LastError      string `json:"last_error,omitempty"`
	}
	normalizeGeoLite := func(rawCfg *rawGeoLitePluginConfig, defaultEnabled bool) (GeoLitePluginConfig, bool) {
		if rawCfg == nil {
			return GeoLitePluginConfig{}, false
		}
		enabled := defaultEnabled
		if rawCfg.Enabled != nil {
			enabled = *rawCfg.Enabled
		}
		return GeoLitePluginConfig{
			Enabled:       enabled,
			APIKey:        rawCfg.APIKey,
			AutoUpdate:    rawCfg.AutoUpdate,
			UpdateTimer:   rawCfg.UpdateTimer,
			LastUpdatedAt: rawCfg.LastUpdatedAt,
		}, true
	}

	var partial struct {
		Checker struct {
			SaveResponses *bool   `json:"save_responses"`
			MonthlyChecks *uint64 `json:"monthly_checks_per_workspace"`
			CheckerTimer  *Timer  `json:"checker_timer"`
		} `json:"checker"`
		Scraper struct {
			MonthlyScrapes *uint64 `json:"monthly_scrapes_per_workspace"`
			ScraperTimer   *Timer  `json:"scraper_timer"`
		} `json:"scraper"`
		Plugins struct {
			GeoLite   *rawGeoLitePluginConfig   `json:"geolite"`
			AbuseIPDB *rawAbuseIPDBPluginConfig `json:"abuseipdb"`
		} `json:"plugins"`
		LegacyGeoLite *rawGeoLitePluginConfig `json:"geolite"`
	}

	if err := json.Unmarshal(raw, &partial); err != nil {
		return
	}

	if partial.Checker.SaveResponses == nil {
		cfg.Checker.SaveResponses = true
	}
	legacy := LegacyCadence{}
	if cfg.LegacyCadence != nil {
		legacy = *cfg.LegacyCadence
	}
	if partial.Checker.MonthlyChecks == nil && partial.Checker.CheckerTimer != nil && CalculateMillisecondsOfCheckingPeriod(*partial.Checker.CheckerTimer) > 0 {
		legacy.CheckerTimer = partial.Checker.CheckerTimer
	}
	if partial.Scraper.MonthlyScrapes == nil && partial.Scraper.ScraperTimer != nil && CalculateMillisecondsOfCheckingPeriod(*partial.Scraper.ScraperTimer) > 0 {
		legacy.ScraperTimer = partial.Scraper.ScraperTimer
	}
	if legacy.CheckerTimer != nil || legacy.ScraperTimer != nil {
		cfg.LegacyCadence = &legacy
	}
	if geolite, ok := normalizeGeoLite(partial.LegacyGeoLite, true); partial.Plugins.GeoLite == nil && ok {
		cfg.Plugins.GeoLite = geolite
	}
	if geolite, ok := normalizeGeoLite(partial.Plugins.GeoLite, false); ok {
		cfg.Plugins.GeoLite = geolite
	}
	if partial.Plugins.AbuseIPDB != nil {
		enabled := false
		if partial.Plugins.AbuseIPDB.Enabled != nil {
			enabled = *partial.Plugins.AbuseIPDB.Enabled
		}
		cfg.Plugins.AbuseIPDB = AbuseIPDBPluginConfig{
			Enabled:        enabled,
			APIKey:         partial.Plugins.AbuseIPDB.APIKey,
			MaxAgeInDays:   partial.Plugins.AbuseIPDB.MaxAgeInDays,
			DailyLimit:     partial.Plugins.AbuseIPDB.DailyLimit,
			DailyRemaining: partial.Plugins.AbuseIPDB.DailyRemaining,
			DailyResetAt:   partial.Plugins.AbuseIPDB.DailyResetAt,
			LastCheckedAt:  partial.Plugins.AbuseIPDB.LastCheckedAt,
			LastError:      partial.Plugins.AbuseIPDB.LastError,
		}
	}
	if cfg.Plugins.AbuseIPDB.MaxAgeInDays == 0 {
		cfg.Plugins.AbuseIPDB.MaxAgeInDays = 30
	}
	applySearXNGLegacyDefaults(raw, &cfg.Plugins.SearXNG)
}

func ensureSettingsStoragePermissions() error {
	if err := os.MkdirAll(settingsDirectoryPath, settingsDirectoryMode); err != nil {
		return err
	}

	if err := os.Chmod(settingsDirectoryPath, settingsDirectoryMode); err != nil {
		return err
	}

	return nil
}

func enforceSettingsFilePermissions() error {
	info, err := os.Stat(settingsFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	if info.IsDir() {
		return errors.New("settings path points to a directory")
	}

	if info.Mode().Perm() == settingsFileMode {
		return nil
	}

	return os.Chmod(settingsFilePath, settingsFileMode)
}

var (
	allowanceListenersMu sync.Mutex
	allowanceListeners   []func()
)

// OnConfigApplied registers a callback that runs after every applied update,
// such as an instance allowance change. Callbacks must not block.
func OnConfigApplied(listener func()) {
	if listener == nil {
		return
	}
	allowanceListenersMu.Lock()
	allowanceListeners = append(allowanceListeners, listener)
	allowanceListenersMu.Unlock()
}

func notifyAllowanceListeners() {
	allowanceListenersMu.Lock()
	listeners := append([]func(){}, allowanceListeners...)
	allowanceListenersMu.Unlock()
	for _, listener := range listeners {
		listener()
	}
}

func GetConfig() Config {
	// Get the current Config atomically
	return configValue.Load().(Config)
}

func SetProductionMode(productionMode bool) {
	InProductionMode = productionMode
}

func GetCurrentIp() string {
	return currentIp.Load().(string)
}

func SetCurrentIp(ip string) {
	currentIp.Store(ip)
}
