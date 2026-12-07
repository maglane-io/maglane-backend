package server

import (
	"context"
	"errors"
	"fmt"
	"maglane/internal/account"
	"maglane/internal/api/dto"
	"maglane/internal/app/bootstrap"
	"maglane/internal/auth"
	"maglane/internal/blacklist"
	"maglane/internal/config"
	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/geolite"
	"maglane/internal/jobs/checker/judges"
	proxyqueue "maglane/internal/jobs/queue/proxy"
	sitequeue "maglane/internal/jobs/queue/sites"
	"maglane/internal/judgestore"
	"maglane/internal/platform/pg"
	"maglane/internal/scrapestore"
	"maglane/internal/searxng"
	"maglane/internal/settings"
	"maglane/internal/support"
	workspaces "maglane/internal/workspace"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
)

const (
	firstUserAdminAdvisoryLockKey        int64 = 941_843_229_541
	invalidAuthCredentialsMessage              = "Invalid email or password"
	envDisablePublicRegistration               = "DISABLE_PUBLIC_REGISTRATION"
	envEnablePublicFirstAdminBootstrap         = "ENABLE_PUBLIC_FIRST_ADMIN_BOOTSTRAP"
	envAllowInsecureRegistrationDefaults       = "ALLOW_INSECURE_REGISTRATION_DEFAULTS"
)

var (
	errEmailAlreadyInUse          = errors.New("email already in use")
	errPublicRegistrationDisabled = errors.New("public registration is disabled")
	errPublicFirstAdminBootstrap  = errors.New("public first-admin bootstrap is disabled")
	errInvalidOldPassword         = errors.New("invalid old password")
	errHashNewPassword            = errors.New("failed to hash new password")
	errRevokeActiveSessions       = errors.New("failed to revoke active sessions")
	errChangePassword             = errors.New("failed to change password")
	errPasswordRollbackFailed     = errors.New("failed to rollback password after revocation failure")

	loginFallbackPasswordHashOnce sync.Once
	loginFallbackPasswordHash     string

	changePasswordInStore            = account.ChangePassword
	rollbackPasswordIfCurrentInStore = account.ChangePasswordIfCurrent
	revokeUserSessions               = auth.RevokeAllUserJWTs
	validateOutboundConfigURL        = support.ValidateOutboundHTTPURLContext
	runGeoLiteUpdateOnSave           = geolite.RunGeoLiteUpdate
	requeueAllQueuedProxies          = func() (int64, error) {
		return proxyqueue.PublicProxyQueue.RequeueAll()
	}
	requeueAllQueuedScrapeSites = func() (int64, error) {
		return sitequeue.PublicScrapeSiteQueue.RequeueAll()
	}
)

type userRegistrationPolicy struct {
	DisablePublicRegistration        bool
	DisablePublicFirstAdminBootstrap bool
}

func checkLogin(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
}

func registerUser(w http.ResponseWriter, r *http.Request) {
	var credentials dto.Credentials
	if !decodeJSONBodyLimited(w, r, &credentials, resolveJSONMaxBodyBytes()) {
		return
	}
	credentials.Email = domain.NormalizeEmail(credentials.Email)

	user := domain.User{
		Email:    credentials.Email,
		Password: credentials.Password,
	}

	// Validate email format
	if !auth.IsValidEmail(user.Email) {
		writeError(w, "Invalid email format", http.StatusBadRequest)
		return
	}

	if err := support.ValidatePassword(user.Password); err != nil {
		writeError(w, support.PasswordValidationMessage(), http.StatusBadRequest)
		return
	}

	// Hash the password
	hashedPassword, err := support.HashPassword(user.Password)
	if err != nil {
		writeError(w, "Failed to hash password", http.StatusInternalServerError)
		return
	}
	user.Password = hashedPassword

	//Set default values
	cfg := config.GetConfig()
	user.HTTPProtocol = cfg.Protocols.HTTP
	user.HTTPSProtocol = cfg.Protocols.HTTPS
	user.SOCKS4Protocol = cfg.Protocols.Socks4
	user.SOCKS5Protocol = cfg.Protocols.Socks5
	user.UseHttpsForSocks = cfg.Checker.UseHttpsForSocks
	user.TransportProtocol = support.TransportTCP

	policy := resolveUserRegistrationPolicy()

	// Save user to the database
	if err = createUserWithFirstAdminRole(&user, policy); err != nil {
		switch {
		case errors.Is(err, errEmailAlreadyInUse):
			writeError(w, "Email already in use", http.StatusConflict)
		case errors.Is(err, errPublicRegistrationDisabled):
			writeError(w, "Public registration is disabled", http.StatusForbidden)
		case errors.Is(err, errPublicFirstAdminBootstrap):
			writeError(w, "Initial admin bootstrap via public registration is disabled", http.StatusForbidden)
		default:
			writeError(w, "Failed to create user", http.StatusInternalServerError)
		}
		return
	}
	workspaceAccess, err := workspaces.ResolveWorkspaceAccess(user.ID, 0)
	if err != nil {
		writeError(w, "Failed to resolve personal workspace", http.StatusInternalServerError)
		return
	}

	// The personal workspace got its default judges when it was created.
	bootstrap.RefreshWorkspaceJudges(workspaceAccess.WorkspaceID)
	registrationWarning := ""
	sites, err := scrapestore.SaveScrapingSourcesOfUsers(workspaceAccess.WorkspaceID, cfg.Scraper.ScrapeSites)
	if err != nil {
		log.Warn("Could not add default Scraping Sources to user", "err", err)
	} else {
		if err := enqueueScrapeSitesOrRollback(workspaceAccess.WorkspaceID, sites); err != nil {
			log.Error("Could not queue default scraping sources for workspace", "workspace_id", workspaceAccess.WorkspaceID, "error", err)
			registrationWarning = "Default scrape sources could not be queued and were rolled back. Add sources again later."
		}
	}

	token, err := auth.GenerateJWT(user.ID, user.Role)
	if err != nil {
		writeError(w, "Failed to generate token", http.StatusInternalServerError)
		return
	}

	response := map[string]any{"token": token}
	if registrationWarning != "" {
		response["warning"] = registrationWarning
	}
	writeJSON(w, http.StatusCreated, response)
}

func loginUser(w http.ResponseWriter, r *http.Request) {
	var credentials dto.Credentials
	if !decodeJSONBodyLimited(w, r, &credentials, resolveJSONMaxBodyBytes()) {
		return
	}
	credentials.Email = domain.NormalizeEmail(credentials.Email)

	if blocked, retryAfter := loginFailuresBlocked(r, credentials.Email); blocked {
		setRetryAfterHeader(w, retryAfter)
		recordRateLimitBlockMetric("login_failure")
		writeError(w, authLoginBlockedMessage, http.StatusTooManyRequests)
		return
	}

	var user domain.User
	if err := pg.DB.Where("LOWER(email) = ?", credentials.Email).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			consumeInvalidPasswordWork(credentials.Password)
			recordLoginFailure(r, credentials.Email)
			recordAuthFailureMetric("invalid_credentials")
			writeError(w, invalidAuthCredentialsMessage, http.StatusUnauthorized)
			return
		}

		writeError(w, "Failed to query database", http.StatusInternalServerError)
		return
	}

	// Compare passwords
	if !support.CheckPasswordHash(credentials.Password, user.Password) {
		recordLoginFailure(r, credentials.Email)
		recordAuthFailureMetric("invalid_credentials")
		writeError(w, invalidAuthCredentialsMessage, http.StatusUnauthorized)
		return
	}

	clearLoginFailures(r, credentials.Email)

	// Generate token
	token, err := auth.GenerateJWT(user.ID, user.Role)
	if err != nil {
		writeError(w, "Failed to generate token", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"token": token, "role": user.Role})
}

func refreshToken(w http.ResponseWriter, r *http.Request) {
	token, err := auth.ExtractBearerToken(r.Header.Get("Authorization"))
	if err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	rotatedToken, role, err := auth.RotateJWT(token)
	if err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"token": rotatedToken, "role": role})
}

func logoutUser(w http.ResponseWriter, r *http.Request) {
	token, err := auth.ExtractBearerToken(r.Header.Get("Authorization"))
	if err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	if err := auth.RevokeJWT(token); err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

// searxngTargetNeedsValidation reports whether a settings save turns SearXNG on
// or changes its target workspace or tags. Saves that leave them alone skip the
// check, so a workspace that later gains a non-admin member cannot block
// unrelated settings; the plugin re-checks the workspace before every run.
func searxngTargetNeedsValidation(previous, next config.SearXNGPluginConfig) bool {
	if !next.Enabled {
		return false
	}
	return !previous.Enabled ||
		previous.TargetWorkspaceID != next.TargetWorkspaceID ||
		!slices.Equal(previous.AutoTagIDs, next.AutoTagIDs)
}

func saveSettings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	previousCfg := config.GetConfig()

	// Clients that predate the SearXNG plugin omit plugins.searxng. Seed it so
	// saving unrelated settings keeps the current plugin configuration.
	var newConfig config.Config
	newConfig.Plugins.SearXNG = previousCfg.Plugins.SearXNG.Clone()
	if !decodeJSONBodyLimited(w, r, &newConfig, resolveJSONMaxBodyBytes()) {
		return
	}

	newConfig.WebsiteBlacklist = config.NormalizeWebsiteBlacklist(newConfig.WebsiteBlacklist)
	if err := newConfig.Plugins.IPGeolocation.Validate(); err != nil {
		writeError(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := newConfig.Plugins.SearXNG.Validate(); err != nil {
		writeError(w, err.Error(), http.StatusBadRequest)
		return
	}
	if searxngTargetNeedsValidation(previousCfg.Plugins.SearXNG, newConfig.Plugins.SearXNG) {
		if err := searxng.NewStore(pg.DB).ValidateTargetWorkspace(
			r.Context(),
			newConfig.Plugins.SearXNG.TargetWorkspaceID,
			newConfig.Plugins.SearXNG.AutoTagIDs,
		); err != nil {
			switch {
			case errors.Is(err, searxng.ErrTargetWorkspaceRequired),
				errors.Is(err, searxng.ErrTargetWorkspaceNotFound),
				errors.Is(err, searxng.ErrTargetWorkspaceNotAdmin),
				errors.Is(err, searxng.ErrTargetWorkspaceTagAbsent):
				writeError(w, err.Error(), http.StatusBadRequest)
			default:
				writeError(w, "Could not validate SearXNG target workspace", http.StatusServiceUnavailable)
			}
			return
		}
	}
	blockedSet := config.NewWebsiteBlocklistSet(newConfig.WebsiteBlacklist)

	blocked := make(map[string][]string)
	judgeURLs := make([]string, 0, len(newConfig.Checker.Judges))
	for _, j := range newConfig.Checker.Judges {
		if strings.TrimSpace(j.URL) != "" {
			judgeURLs = append(judgeURLs, j.URL)
		}
	}
	if blockedJudges := config.FindBlockedURLs(judgeURLs, blockedSet); len(blockedJudges) > 0 {
		blocked["judges"] = dedupe(blockedJudges)
	}
	if blockedScrape := config.FindBlockedURLs(newConfig.Scraper.ScrapeSites, blockedSet); len(blockedScrape) > 0 {
		blocked["scrape_sites"] = dedupe(blockedScrape)
	}
	if blockedSources := config.FindBlockedURLs(newConfig.BlacklistSources, blockedSet); len(blockedSources) > 0 {
		blocked["blacklist_sources"] = dedupe(blockedSources)
	}
	if blockedLookup := config.FindBlockedURLs([]string{newConfig.Checker.IpLookup}, blockedSet); len(blockedLookup) > 0 {
		blocked["ip_lookup"] = dedupe(blockedLookup)
	}
	if baseURL := strings.TrimSpace(newConfig.Plugins.SearXNG.BaseURL); baseURL != "" {
		if blockedBase := config.FindBlockedURLs([]string{baseURL}, blockedSet); len(blockedBase) > 0 {
			blocked["searxng_base_url"] = dedupe(blockedBase)
		}
	}
	unsafeOutbound := make(map[string][]string)
	if invalidSources := findUnsafeOutboundURLs(r.Context(), newConfig.BlacklistSources); len(invalidSources) > 0 {
		unsafeOutbound["blacklist_sources"] = invalidSources
	}
	if invalidLookup := findUnsafeOutboundURLs(r.Context(), []string{newConfig.Checker.IpLookup}); len(invalidLookup) > 0 {
		unsafeOutbound["ip_lookup"] = invalidLookup
	}

	if len(blocked) > 0 || len(unsafeOutbound) > 0 {
		payload := map[string]any{
			"error": "One or more configured URLs are not allowed",
		}
		if len(blocked) > 0 {
			payload["blocked_websites"] = blocked
			payload["website_blacklist"] = newConfig.WebsiteBlacklist
		}
		if len(unsafeOutbound) > 0 {
			payload["unsafe_outbound"] = unsafeOutbound
		}
		writeJSON(w, http.StatusBadRequest, payload)
		return
	}

	if err := config.SetConfig(newConfig); err != nil {
		log.Error("Failed to apply configuration update", "error", err)
		writeError(w, "Failed to update configuration", http.StatusInternalServerError)
		return
	}

	cleanupWarning := ""
	if len(newConfig.WebsiteBlacklist) > 0 {
		cleanupResult, err := database.RemoveBlockedWebsitesFromWorkspaces(context.Background(), newConfig.WebsiteBlacklist)
		if err != nil {
			log.Error("Blocked-website cleanup failed after configuration update", "error", err)
			cleanupWarning = "Configuration was saved, but blocked-site cleanup failed. Retry save after database recovery."
		} else {
			refreshWorkspaceJudgeCache(cleanupResult.UpdatedUserJudges)

			if len(cleanupResult.BlockedScrapeSites) > 0 {
				if err := sitequeue.PublicScrapeSiteQueue.RemoveFromQueue(cleanupResult.BlockedScrapeSites); err != nil {
					log.Warn("Failed to remove blocked scrape sites from queue", "error", err, "count", len(cleanupResult.BlockedScrapeSites))
				}
			}

			if cleanupResult.ScrapeRelationsRemoved > 0 {
				if removed, err := scrapestore.DeleteOrphanScrapeSites(context.Background()); err != nil {
					log.Warn("Failed to delete orphan scrape sites after blacklist update", "error", err)
				} else if removed > 0 {
					log.Info("Deleted orphan scrape sites after blacklist update", "count", removed)
				}
			}

			if cleanupResult.JudgeRelationsRemoved > 0 || cleanupResult.ScrapeRelationsRemoved > 0 {
				log.Info("Purged blocked websites from users",
					"judge_relations_removed", cleanupResult.JudgeRelationsRemoved,
					"scrape_relations_removed", cleanupResult.ScrapeRelationsRemoved,
					"blocked_sites", len(cleanupResult.BlockedScrapeSites),
				)
			}
		}
	}

	if shouldTriggerGeoLiteUpdateOnSave(previousCfg, newConfig) {
		go runGeoLiteUpdateOnSave(context.Background(), "config-save", true)
	}

	if hasNewBlacklistSources(previousCfg.BlacklistSources, newConfig.BlacklistSources) {
		go blacklist.RunRefresh(context.Background(), "config-save", true)
	}
	response := map[string]any{"message": "Configuration updated successfully"}
	if cleanupWarning != "" {
		response["warning"] = cleanupWarning
	}
	writeJSON(w, http.StatusOK, response)
}

func requeueAllProxies(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	count, err := requeueAllQueuedProxies()
	if err != nil {
		log.Error("failed to requeue all proxies", "error", err)
		writeError(w, "Failed to requeue all proxies", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"message":     "All queued proxies were requeued successfully",
		"proxy_count": count,
	})
}

func requeueAllScrapeSources(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	count, err := requeueAllQueuedScrapeSites()
	if err != nil {
		log.Error("failed to requeue all scrape sources", "error", err)
		writeError(w, "Failed to requeue all scrape sources", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"message":      "All queued scrape sources were requeued successfully",
		"source_count": count,
	})
}

func shouldTriggerGeoLiteUpdateOnSave(previousCfg, newConfig config.Config) bool {
	if !newConfig.Plugins.GeoLite.Enabled {
		return false
	}
	previousKey := strings.TrimSpace(previousCfg.Plugins.GeoLite.APIKey)
	newKey := strings.TrimSpace(newConfig.Plugins.GeoLite.APIKey)
	return newKey != "" && (newKey != previousKey || !previousCfg.Plugins.GeoLite.Enabled)
}

func getUserSettings(w http.ResponseWriter, r *http.Request) {
	userID, userErr := auth.GetUserIDFromRequest(r)
	if userErr != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	workspaceID, workspaceErr := workspaceIDFromRequest(r)
	if workspaceErr != nil {
		writeWorkspaceAccessError(w, workspaceErr)
		return
	}
	workspace := workspaces.GetWorkspaceByID(workspaceID)
	if workspace.ID == 0 {
		writeError(w, "Workspace not found", http.StatusNotFound)
		return
	}
	preference := workspaces.GetWorkspaceMemberPreference(workspaceID, userID)
	workspaceJudges := judgestore.GetWorkspaceJudges(workspaceID)
	scrapingSources := scrapestore.GetScrapingSourcesOfUsers(workspaceID)

	writeJSON(w, http.StatusOK, workspace.ToUserSettings(workspaceJudges, scrapingSources, preference))
}

func saveUserSettings(w http.ResponseWriter, r *http.Request) {
	userID, userErr := auth.GetUserIDFromRequest(r)
	if userErr != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	workspaceID, workspaceErr := workspaceIDFromRequest(r)
	if workspaceErr != nil {
		writeWorkspaceAccessError(w, workspaceErr)
		return
	}

	var userSettings dto.UserSettings
	if !decodeJSONBodyLimited(w, r, &userSettings, resolveJSONMaxBodyBytes()) {
		return
	}

	if err := settings.SaveWorkspace(workspaceID, userID, userSettings); err != nil {
		var checkerError *domain.CheckerSettingsError
		if errors.Is(err, domain.ErrInvalidFailureAction) || errors.As(err, &checkerError) || errors.Is(err, database.ErrProxyTagNotFound) {
			writeError(w, err.Error(), http.StatusBadRequest)
			return
		}
		var blocked *settings.BlockedJudgesError
		if errors.As(err, &blocked) {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error":            "One or more judges point to blocked websites",
				"blocked_websites": blocked.URLs,
			})
			return
		}
		log.Error("failed to update workspace settings", "workspace_id", workspaceID, "user_id", userID, "error", err)
		writeError(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"message": "Settings saved successfully"})
}

func getUserProfile(w http.ResponseWriter, r *http.Request) {
	userID, err := auth.GetUserIDFromRequest(r)
	if err != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	user := account.GetUserFromId(userID)
	if user.ID == 0 {
		writeError(w, "User not found", http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"email": user.Email, "role": user.Role})
}

func getUserRole(w http.ResponseWriter, r *http.Request) {
	userID, userErr := auth.GetUserIDFromRequest(r)
	if userErr != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	user := account.GetUserFromId(userID)

	writeJSON(w, http.StatusOK, user.Role)
}

func changePassword(w http.ResponseWriter, r *http.Request) {
	userID, userErr := auth.GetUserIDFromRequest(r)
	if userErr != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	user := account.GetUserFromId(userID)

	var payload dto.ChangePassword
	if !decodeJSONBodyLimited(w, r, &payload, resolveJSONMaxBodyBytes()) {
		return
	}
	if err := support.ValidatePassword(payload.NewPassword); err != nil {
		writeError(w, support.PasswordValidationMessage(), http.StatusBadRequest)
		return
	}

	if err := changePasswordWithSessionRevocation(userID, user.Password, payload); err != nil {
		switch {
		case errors.Is(err, errInvalidOldPassword):
			writeError(w, "Invalid old password", http.StatusUnauthorized)
		case errors.Is(err, errHashNewPassword):
			writeError(w, "Failed to hash password", http.StatusInternalServerError)
		case errors.Is(err, errPasswordRollbackFailed):
			writeError(w, "Failed to revoke active sessions and rollback password state", http.StatusInternalServerError)
		case errors.Is(err, errRevokeActiveSessions):
			writeError(w, "Failed to revoke active sessions; password change was not finalized", http.StatusServiceUnavailable)
		case errors.Is(err, errChangePassword):
			writeError(w, "Failed to change password", http.StatusInternalServerError)
		default:
			writeError(w, "Failed to change password", http.StatusInternalServerError)
		}
		log.Error("change password failed", "user_id", userID, "error", err)
		return
	}

	writeJSON(w, http.StatusOK, "Password changed successfully")
}

func changePasswordWithSessionRevocation(userID uint, currentPasswordHash string, payload dto.ChangePassword) error {
	if !support.CheckPasswordHash(payload.OldPassword, currentPasswordHash) {
		return errInvalidOldPassword
	}

	hashedPassword, err := support.HashPassword(payload.NewPassword)
	if err != nil {
		return errors.Join(errHashNewPassword, err)
	}

	if err := changePasswordInStore(userID, hashedPassword); err != nil {
		return errors.Join(errChangePassword, err)
	}

	if err := revokeUserSessions(userID); err != nil {
		rolledBack, rollbackErr := rollbackPasswordIfCurrentInStore(userID, hashedPassword, currentPasswordHash)
		if rollbackErr != nil {
			return errors.Join(errRevokeActiveSessions, errPasswordRollbackFailed, err, rollbackErr)
		}
		if !rolledBack {
			log.Warn("password rollback skipped because password changed concurrently", "user_id", userID)
		}
		return errors.Join(errRevokeActiveSessions, err)
	}

	return nil
}

func deleteAccount(w http.ResponseWriter, r *http.Request) {
	userID, userErr := auth.GetUserIDFromRequest(r)
	if userErr != nil {
		writeError(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	user := account.GetUserFromId(userID)
	if user.ID == 0 {
		writeError(w, "User not found", http.StatusNotFound)
		return
	}

	var payload dto.DeleteAccount
	if !decodeJSONBodyLimited(w, r, &payload, resolveJSONMaxBodyBytes()) {
		return
	}

	if strings.TrimSpace(payload.Password) == "" {
		writeError(w, "Password is required", http.StatusBadRequest)
		return
	}

	if !support.CheckPasswordHash(payload.Password, user.Password) {
		writeError(w, "Invalid password", http.StatusUnauthorized)
		return
	}

	if err := database.ValidateUserAccountDeletion(r.Context(), userID); err != nil {
		if errors.Is(err, database.ErrWorkspaceOwnershipTransferRequired) {
			writeError(w, "Transfer ownership of your shared workspaces before deleting this account", http.StatusConflict)
			return
		}
		log.Error("failed to validate user account deletion", "error", err)
		writeError(w, "Failed to validate account deletion", http.StatusInternalServerError)
		return
	}

	if err := auth.RevokeAllUserJWTs(userID); err != nil {
		writeError(w, "Failed to revoke active sessions", http.StatusInternalServerError)
		return
	}

	result, err := database.DeleteUserAccountWithResult(context.Background(), userID)
	if err != nil {
		if errors.Is(err, database.ErrWorkspaceOwnershipTransferRequired) {
			writeError(w, "Transfer ownership of your shared workspaces before deleting this account", http.StatusConflict)
			return
		}
		log.Error("failed to delete user account", "error", err)
		writeError(w, "Failed to delete account", http.StatusInternalServerError)
		return
	}

	for _, workspaceID := range result.DeletedWorkspaceIDs {
		judges.SetWorkspaceJudges(workspaceID, nil)
	}

	if len(result.InactiveProxies) > 0 {
		if err := proxyqueue.PublicProxyQueue.RemoveFromQueue(result.InactiveProxies); err != nil {
			log.Error("failed to remove inactive proxies from queue", "error", err)
		}
	}
	if len(result.RefreshProxies) > 0 {
		if err := proxyqueue.PublicProxyQueue.AddToQueue(result.RefreshProxies); err != nil {
			log.Error("failed to refresh proxy workspace ownership in queue", "error", err)
		}
	}

	if len(result.OrphanedScrapeSites) > 0 {
		if err := sitequeue.PublicScrapeSiteQueue.RemoveFromQueue(result.OrphanedScrapeSites); err != nil {
			log.Error("failed to remove orphaned scrape sites from queue", "error", err)
		}
	}

	writeJSON(w, http.StatusOK, "Account deleted successfully")
}

func createUserWithFirstAdminRole(user *domain.User, policy userRegistrationPolicy) error {
	if user == nil {
		return errors.New("user cannot be nil")
	}

	return pg.DB.Transaction(func(tx *gorm.DB) error {
		// Serialize first-user role assignment across instances.
		if tx.Dialector.Name() == "postgres" {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", firstUserAdminAdvisoryLockKey).Error; err != nil {
				return fmt.Errorf("failed to acquire first-user role lock: %w", err)
			}
		}

		var userCount int64
		if err := tx.Model(&domain.User{}).Count(&userCount).Error; err != nil {
			return err
		}

		if userCount == 0 {
			if policy.DisablePublicFirstAdminBootstrap {
				return errPublicFirstAdminBootstrap
			}
			user.Role = "admin"
		} else {
			if policy.DisablePublicRegistration {
				return errPublicRegistrationDisabled
			}
			user.Role = "user"
		}

		if err := tx.Create(user).Error; err != nil {
			if isUniqueConstraintError(err) {
				return errEmailAlreadyInUse
			}
			return err
		}
		if _, err := workspaces.CreatePersonalWorkspaceForUser(tx, *user); err != nil {
			return fmt.Errorf("create personal workspace: %w", err)
		}

		return nil
	})
}

func resolveUserRegistrationPolicy() userRegistrationPolicy {
	localSetup := !config.InProductionMode && support.GetEnvBool(envAllowInsecureRegistrationDefaults, false)

	policy := userRegistrationPolicy{
		DisablePublicRegistration: support.GetEnvBool(envDisablePublicRegistration, !localSetup),
	}

	bootstrapEnabled := support.GetEnvBool(envEnablePublicFirstAdminBootstrap, localSetup)
	policy.DisablePublicFirstAdminBootstrap = !bootstrapEnabled

	return policy
}

func consumeInvalidPasswordWork(password string) {
	fallback := getLoginFallbackPasswordHash()
	if fallback == "" {
		return
	}
	_ = support.CheckPasswordHash(password, fallback)
}

func getLoginFallbackPasswordHash() string {
	loginFallbackPasswordHashOnce.Do(func() {
		hash, err := support.HashPassword("magpie-invalid-login-password")
		if err != nil {
			return
		}
		loginFallbackPasswordHash = hash
	})

	return loginFallbackPasswordHash
}

func isUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}

	normalized := strings.ToLower(err.Error())
	return strings.Contains(normalized, "duplicate key value violates unique constraint") ||
		strings.Contains(normalized, "unique constraint failed") ||
		strings.Contains(normalized, "duplicate entry")
}

func refreshWorkspaceJudgeCache(updates map[uint][]database.WorkspaceJudgeAssignment) {
	if len(updates) == 0 {
		return
	}

	for workspaceID, assignments := range updates {
		judgesWithRegex := make([]domain.JudgeWithRegex, 0, len(assignments))

		for _, assignment := range assignments {
			judge := &domain.Judge{
				ID:         assignment.JudgeID,
				FullString: assignment.FullString,
				CreatedAt:  assignment.CreatedAt,
			}

			if err := judge.SetUp(); err != nil {
				// Keep user_id as the historical log field for the affected workspace.
				log.Warn("Failed to set up judge after website blacklist cleanup", "user_id", workspaceID, "url", assignment.FullString, "error", err)
				continue
			}

			judge.UpdateIp()

			judgesWithRegex = append(judgesWithRegex, domain.JudgeWithRegex{
				Judge: judge,
				Regex: assignment.Regex,
			})
		}

		judges.SetWorkspaceJudges(workspaceID, judgesWithRegex)
	}
}

func hasNewBlacklistSources(oldSources, newSources []string) bool {
	existing := make(map[string]struct{}, len(oldSources))
	for _, src := range oldSources {
		src = strings.TrimSpace(src)
		if src == "" {
			continue
		}
		existing[src] = struct{}{}
	}

	for _, src := range newSources {
		src = strings.TrimSpace(src)
		if src == "" {
			continue
		}
		if _, ok := existing[src]; !ok {
			return true
		}
	}

	return false
}

func dedupe(values []string) []string {
	unique := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if _, ok := unique[v]; ok {
			continue
		}
		unique[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

func findUnsafeOutboundURLs(ctx context.Context, values []string) []string {
	unsafe := make([]string, 0, len(values))
	for _, raw := range values {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, err := validateOutboundConfigURL(ctx, trimmed); err != nil {
			unsafe = append(unsafe, trimmed)
		}
	}
	return dedupe(unsafe)
}
