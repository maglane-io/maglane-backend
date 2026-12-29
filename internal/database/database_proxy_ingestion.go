package database

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"maglane/internal/checkerconfig"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"

	"github.com/charmbracelet/log"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const MaxParamsPerBatch = 65534 // Conservative default (PostgreSQL's limit) - 1

const minBatchSize = 100 // Minimum batch size to maintain efficiency

// InsertAndGetProxiesWithWorkspace deduplicates exact routes and commits their
// workspace management in one transaction. Existing lifecycle state survives
// reimport; new routes beyond capacity are retained as paused managed proxies.
// Results include all active workspaces for queue publication, but this function
// does not enqueue them. Loading those results happens after commit, so a load
// error does not imply the import rolled back.
func InsertAndGetProxiesWithWorkspace(proxies []domain.Proxy, workspaceIDs ...uint) ([]domain.Proxy, error) {
	inserted, err := insertAndAssociateProxies(proxies, workspaceIDs)
	if err != nil || len(inserted) == 0 {
		return inserted, err
	}

	proxiesWithWorkspaces, err := fetchProxiesWithWorkspaces(pg.DB, inserted)
	if err != nil {
		return nil, fmt.Errorf("load imported proxies with workspaces: %w", err)
	}

	for _, workspaceID := range workspaceIDs {
		checkerconfig.TagAssignmentsChanged(workspaceID)
	}
	if err := QueueIPGeolocationIPs(context.Background(), proxiesWithWorkspaces); err != nil {
		log.Warn("Could not queue IPGeolocation.io enrichment", "error", err)
	}
	return proxiesWithWorkspaces, nil
}

func insertAndAssociateProxies(proxies []domain.Proxy, workspaceIDs []uint) (_ []domain.Proxy, err error) {
	if len(proxies) == 0 || len(workspaceIDs) == 0 {
		return nil, nil
	}

	workspaceIDs = normalizeWorkspaceIDs(workspaceIDs)
	if len(workspaceIDs) == 0 {
		return nil, nil
	}

	uniqueProxies, err := deduplicateProxies(proxies)
	if err != nil {
		return nil, err
	}
	if len(uniqueProxies) == 0 {
		return nil, nil
	}
	// uniqueProxies keeps input order for capacity allocation and results.
	// byHash orders every lock, insert and association the same way.
	byHash := append([]domain.Proxy(nil), uniqueProxies...)
	sort.Slice(byHash, func(i, j int) bool { return bytes.Compare(byHash[i].Hash, byHash[j].Hash) < 0 })

	tx := pg.DB.Begin()
	if tx.Error != nil {
		return nil, tx.Error
	}
	defer transactionRollbackHandler(tx, &err)
	defer func() {
		if err != nil {
			tx.Rollback()
			logImportAbort(err, len(uniqueProxies), len(workspaceIDs))
		}
	}()

	// Lock order: workspace subscriptions in ID order, existing routes in hash
	// order, new routes, managed rows, then usage rows. Statistics transactions
	// lock routes only through foreign-key KEY SHARE checks, which every route
	// lock taken here is compatible with.
	subscriptions := make([]domain.WorkspaceSubscription, len(workspaceIDs))
	for i, workspaceID := range workspaceIDs {
		if subscriptions[i], err = lockWorkspaceSubscription(tx, workspaceID); err != nil {
			return nil, fmt.Errorf("lock workspace %d subscription: %w", workspaceID, err)
		}
	}

	routeIDs, firstManaged, err := resolveExistingRoutes(tx, workspaceIDs[0], byHash, true)
	if err != nil {
		return nil, fmt.Errorf("lock %d existing proxy routes: %w", len(byHash), err)
	}

	// Only existing routes can be managed already; they are locked above.
	existing := make([]domain.Proxy, 0, len(routeIDs))
	for _, proxy := range byHash {
		if _, ok := routeIDs[string(proxy.Hash)]; ok {
			existing = append(existing, proxy)
		}
	}
	plans := make([]map[string]managedProxyStatePlan, len(workspaceIDs))
	managed := make([]map[string]managedProxyStatePlan, len(workspaceIDs))
	for i, workspaceID := range workspaceIDs {
		managed[i] = firstManaged
		if i > 0 {
			if _, managed[i], err = resolveExistingRoutes(tx, workspaceID, existing, false); err != nil {
				return nil, fmt.Errorf("plan workspace %d proxy states: %w", workspaceID, err)
			}
		}
		if plans[i], err = planManagedProxyStates(tx, subscriptions[i], uniqueProxies, managed[i]); err != nil {
			return nil, fmt.Errorf("plan workspace %d proxy states: %w", workspaceID, err)
		}
	}

	missingCount := len(byHash) - len(routeIDs)
	if err = insertMissingRoutes(tx, byHash, routeIDs); err != nil {
		return nil, fmt.Errorf("insert %d proxy routes: %w", missingCount, err)
	}
	for _, routes := range [][]domain.Proxy{uniqueProxies, byHash} {
		for i := range routes {
			routes[i].ID = routeIDs[string(routes[i].Hash)]
			if routes[i].ID == 0 {
				return nil, fmt.Errorf("resolve proxy IDs: a route of %d has no ID", len(routes))
			}
		}
	}

	var usageWorkspaces []uint
	for i, workspaceID := range workspaceIDs {
		inserted, err := createWorkspaceAssociations(tx, byHash, workspaceID, plans[i], managed[i])
		if err != nil {
			return nil, fmt.Errorf("associate %d proxies with workspace %d: %w", len(byHash), workspaceID, err)
		}
		if inserted > 0 {
			usageWorkspaces = append(usageWorkspaces, workspaceID)
		}
	}
	// Usage rows are shared with statistics ingestion, which also takes them
	// after its larger writes.
	for _, workspaceID := range usageWorkspaces {
		if err = refreshWorkspaceUsageActiveRoutes(tx, workspaceID); err != nil {
			return nil, fmt.Errorf("refresh workspace %d usage: %w", workspaceID, err)
		}
	}

	if err = tx.Commit().Error; err != nil {
		return nil, err
	}

	return uniqueProxies, nil
}

// logImportAbort reports a rolled-back import that lost a lock conflict. The
// import's lock order should make these impossible, so one marks a cycle with
// a writer that does not follow it.
func logImportAbort(err error, routes, workspaces int) {
	if code := pg.LockConflictCode(err); code != "" {
		log.Error("Proxy import rolled back by a lock conflict", "sqlstate", code, "routes", routes, "workspaces", workspaces, "error", err)
	}
}

type managedProxyStatePlan struct {
	State       string
	PauseReason string
}

func lockWorkspaceSubscription(tx *gorm.DB, workspaceID uint) (domain.WorkspaceSubscription, error) {
	if tx == nil || workspaceID == 0 {
		return domain.WorkspaceSubscription{}, errors.New("workspace is required")
	}
	var subscription domain.WorkspaceSubscription
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("workspace_id = ?", workspaceID).First(&subscription).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		// Without a subscription row there is nothing to lock or limit.
		return domain.WorkspaceSubscription{WorkspaceID: workspaceID, OverageMode: domain.WorkspaceOverageUnlimited}, nil
	}
	return subscription, err
}

// Reserve one parameter for workspace_id in addition to the route hashes.
const routeLookupBatchSize = MaxParamsPerBatch - 1

// resolveExistingRoutes returns the IDs of the routes that already exist and
// the workspace's management of them. With lock on PostgreSQL it takes FOR KEY
// SHARE on each existing route, in hash order. That lock keeps a route from
// being deleted before the import commits. Unlike an upsert of the route, it
// neither rewrites the row nor conflicts with the KEY SHARE locks of statistics
// foreign-key checks, so an import cannot deadlock with statistics ingestion.
func resolveExistingRoutes(tx *gorm.DB, workspaceID uint, byHash []domain.Proxy, lock bool) (map[string]uint64, map[string]managedProxyStatePlan, error) {
	locking := ""
	if lock && pg.IsPostgresDialect(tx) {
		// Only the preserved side of the outer join can be locked.
		locking = " FOR KEY SHARE OF p"
	}
	ids := make(map[string]uint64, len(byHash))
	managed := make(map[string]managedProxyStatePlan)
	for start := 0; start < len(byHash); start += routeLookupBatchSize {
		end := min(start+routeLookupBatchSize, len(byHash))
		hashes := make([][]byte, 0, end-start)
		for _, proxy := range byHash[start:end] {
			hashes = append(hashes, proxy.Hash)
		}
		var rows []struct {
			Hash        []byte
			ID          uint64
			ManagedID   *uint64
			State       *string
			PauseReason *string
		}
		if err := tx.Raw(`SELECT p.hash, p.id, up.proxy_id AS managed_id, up.state, up.pause_reason
FROM proxies AS p
LEFT JOIN user_proxies AS up ON up.proxy_id = p.id AND up.workspace_id = ?
WHERE p.hash IN ?
ORDER BY p.hash`+locking, workspaceID, hashes).Scan(&rows).Error; err != nil {
			return nil, nil, err
		}
		for _, row := range rows {
			key := string(row.Hash)
			ids[key] = row.ID
			if row.ManagedID == nil {
				continue
			}
			var plan managedProxyStatePlan
			if row.State != nil {
				plan.State = *row.State
			}
			if row.PauseReason != nil {
				plan.PauseReason = *row.PauseReason
			}
			managed[key] = plan
		}
	}
	return ids, managed, nil
}

// planManagedProxyStates keeps existing lifecycle state and allocates the
// workspace's remaining active slots to new routes in input order, under the
// subscription lock. Routes beyond capacity are paused.
func planManagedProxyStates(tx *gorm.DB, subscription domain.WorkspaceSubscription, proxies []domain.Proxy, existing map[string]managedProxyStatePlan) (map[string]managedProxyStatePlan, error) {
	// Reimporting only existing management does not allocate capacity. Keep the
	// subscription lock and lifecycle choices, but avoid scanning the inventory.
	if len(existing) == len(proxies) {
		return existing, nil
	}

	limit, unlimited := subscription.ActivationLimit()
	var available uint64
	if !unlimited {
		var activeCount int64
		if err := tx.Model(&domain.ManagedProxy{}).
			Where("workspace_id = ? AND state = ?", subscription.WorkspaceID, domain.ManagedProxyStateActive).
			Count(&activeCount).Error; err != nil {
			return nil, err
		}
		if activeCount < int64(limit) {
			available = limit - uint64(activeCount)
		}
	}

	plan := make(map[string]managedProxyStatePlan, len(proxies))
	for _, proxy := range proxies {
		key := string(proxy.Hash)
		if current, ok := existing[key]; ok {
			plan[key] = current
			continue
		}
		if unlimited || available > 0 {
			plan[key] = managedProxyStatePlan{State: domain.ManagedProxyStateActive}
			if !unlimited {
				available--
			}
			continue
		}
		plan[key] = managedProxyStatePlan{State: domain.ManagedProxyStatePaused, PauseReason: domain.ManagedProxyPauseReasonCapacity}
	}
	return plan, nil
}

func deduplicateProxies(proxies []domain.Proxy) ([]domain.Proxy, error) {
	seen := make(map[string]struct{}, len(proxies))
	unique := make([]domain.Proxy, 0, len(proxies))
	for _, p := range proxies {
		if err := p.GenerateHash(); err != nil {
			return nil, err
		}
		key := string(p.Hash)
		if _, exists := seen[key]; !exists {
			seen[key] = struct{}{}
			unique = append(unique, p)
		}
	}
	return unique, nil
}

// Size inserts for their own table, including small imports. A row count that
// fits proxies can exceed the parameter budget for wider managed-proxy rows.
// Counting every mapped column also reserves room for explicitly supplied IDs.
func calculateCreateBatchSize(tx *gorm.DB, model any, rowCount int) (int, error) {
	if rowCount <= 0 {
		return 0, nil
	}
	numFields, err := getNumDatabaseFields(model, tx)
	if err != nil {
		return 0, err
	}
	if numFields <= 0 || numFields > MaxParamsPerBatch {
		return 0, fmt.Errorf("cannot batch insert with %d database fields", numFields)
	}
	return min(MaxParamsPerBatch/numFields, rowCount), nil
}

// insertMissingRoutes inserts, in hash order, the routes resolveExistingRoutes
// did not find, and records their IDs. A route another transaction created after
// that lookup takes the conflict arm: assigning created_at to itself locks the
// row FOR NO KEY UPDATE, which statistics foreign-key checks do not conflict
// with, and returns its ID. Assigning the unique hash would take an exclusive
// lock instead.
func insertMissingRoutes(tx *gorm.DB, byHash []domain.Proxy, ids map[string]uint64) error {
	missing := make([]domain.Proxy, 0, len(byHash)-len(ids))
	for _, proxy := range byHash {
		if _, ok := ids[string(proxy.Hash)]; !ok {
			missing = append(missing, proxy)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	hashes := make([][]byte, len(missing))
	for i := range missing {
		hashes[i] = missing[i].Hash
	}
	batchSize, err := calculateCreateBatchSize(tx, domain.Proxy{}, len(missing))
	if err != nil {
		return err
	}
	if err := missingRouteInsert(tx).CreateInBatches(missing, batchSize).Error; err != nil {
		return err
	}
	// RETURNING fills rows in statement order. Check it against each row's own
	// hash rather than trusting positions.
	for i := range missing {
		if missing[i].ID == 0 || !bytes.Equal(missing[i].Hash, hashes[i]) {
			return fmt.Errorf("route %d of %d returned no matching ID", i+1, len(missing))
		}
		ids[string(hashes[i])] = missing[i].ID
	}
	return nil
}

func missingRouteInsert(tx *gorm.DB) *gorm.DB {
	return tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "hash"}},
		DoUpdates: clause.Assignments(map[string]any{"created_at": gorm.Expr("proxies.created_at")}),
	}, clause.Returning{Columns: []clause.Column{{Name: "id"}, {Name: "hash"}}})
}

// createWorkspaceAssociations inserts management only for routes the planner
// found unmanaged and returns how many rows it inserted. Routes the planner
// found managed only get the credentials update, so management deleted after
// planning stays deleted.
func createWorkspaceAssociations(tx *gorm.DB, proxies []domain.Proxy, workspaceID uint, plans map[string]managedProxyStatePlan, managed map[string]managedProxyStatePlan) (int64, error) {
	if len(proxies) == 0 {
		return 0, nil
	}

	batchSize, err := calculateCreateBatchSize(tx, domain.ManagedProxy{}, len(proxies))
	if err != nil {
		return 0, err
	}

	associations := make([]domain.ManagedProxy, len(proxies))
	proxyIDs := make([]uint64, len(proxies))
	absent := make([]domain.ManagedProxy, 0, len(proxies)-len(managed))
	for i, proxy := range proxies {
		proxyIDs[i] = proxy.ID
		statePlan := plans[string(proxy.Hash)]
		now := time.Now().UTC()
		var activatedAt, pausedAt *time.Time
		if statePlan.State == domain.ManagedProxyStateActive {
			activatedAt = &now
		} else if statePlan.State == domain.ManagedProxyStatePaused {
			pausedAt = &now
		}
		associations[i] = domain.ManagedProxy{
			WorkspaceID: workspaceID,
			ProxyID:     proxy.ID,
			Username:    proxy.Username,
			Password:    proxy.Password,
			State:       statePlan.State,
			PauseReason: statePlan.PauseReason,
			ActivatedAt: activatedAt,
			PausedAt:    pausedAt,
		}
		// Prepare credentials once; neither statement reruns the encryption hook.
		if err := associations[i].BeforeSave(tx); err != nil {
			return 0, err
		}
		if _, ok := managed[string(proxy.Hash)]; !ok {
			// A copy, because RETURNING can populate only newly inserted rows.
			absent = append(absent, associations[i])
		}
	}

	var inserted int64
	if len(absent) > 0 {
		result := tx.Session(&gorm.Session{SkipHooks: true}).Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "workspace_id"}, {Name: "proxy_id"}},
			DoNothing: true,
		}).CreateInBatches(absent, batchSize)
		if result.Error != nil {
			return 0, result.Error
		}
		inserted = result.RowsAffected
	}
	// One pass covers every managed route and every insert that lost a race.
	if inserted < int64(len(associations)) {
		if err := updateWorkspaceAssociationCredentials(tx, associations, workspaceID, batchSize); err != nil {
			return 0, err
		}
	}
	if err := readmodel.RefreshWorkspaceProxyFilterIndexesForWorkspaceProxyIDs(tx, workspaceID, proxyIDs); err != nil {
		return 0, err
	}
	if err := readmodel.RefreshWorkspaceScrapeSourceStatsForWorkspaceProxyIDs(tx, workspaceID, proxyIDs); err != nil {
		return 0, err
	}
	return inserted, nil
}

// Only the insert above creates management. An UPDATE cannot resurrect a row
// deleted concurrently, so the insert count remains an accurate reason to
// refresh capacity. Lifecycle columns are never changed.
func updateWorkspaceAssociationCredentials(tx *gorm.DB, associations []domain.ManagedProxy, workspaceID uint, batchSize int) error {
	for start := 0; start < len(associations); start += batchSize {
		end := min(start+batchSize, len(associations))
		var query strings.Builder
		query.WriteString("WITH credentials(proxy_id, username, password) AS (VALUES ")
		args := make([]any, 0, (end-start)*3+1)
		for i := start; i < end; i++ {
			if i > start {
				query.WriteByte(',')
			}
			query.WriteString("(CAST(? AS bigint), CAST(? AS text), CAST(? AS text))")
			args = append(args, associations[i].ProxyID, associations[i].UsernameEncrypted, associations[i].PasswordEncrypted)
		}
		query.WriteString(`) UPDATE user_proxies AS managed
			SET username = credentials.username, password = credentials.password
			FROM credentials
			WHERE managed.workspace_id = ? AND managed.proxy_id = credentials.proxy_id
			AND (managed.username IS DISTINCT FROM credentials.username OR managed.password IS DISTINCT FROM credentials.password)`)
		args = append(args, workspaceID)
		if err := tx.Exec(query.String(), args...).Error; err != nil {
			return err
		}
	}
	return nil
}

func fetchProxiesWithWorkspaces(tx *gorm.DB, proxies []domain.Proxy) ([]domain.Proxy, error) {
	ids := make([]uint64, len(proxies))
	for i, p := range proxies {
		ids[i] = p.ID
	}

	var results []domain.Proxy
	credentialsByID := make(map[uint64]domain.Proxy, len(proxies))
	for _, proxy := range proxies {
		credentialsByID[proxy.ID] = proxy
	}
	for i := 0; i < len(ids); i += MaxParamsPerBatch {
		end := i + MaxParamsPerBatch
		if end > len(ids) {
			end = len(ids)
		}

		var batch []domain.Proxy
		err := tx.
			Where("id IN ?", ids[i:end]).
			Find(&batch).Error
		if err != nil {
			return nil, err
		}
		if err := hydrateActiveProxyWorkspaces(tx, batch); err != nil {
			return nil, err
		}
		for idx := range batch {
			if original, ok := credentialsByID[batch[idx].ID]; ok {
				batch[idx].Username = original.Username
				batch[idx].Password = original.Password
			}
		}
		results = append(results, batch...)
	}
	// Return routes in input order; the lookup has no ORDER BY.
	position := make(map[uint64]int, len(proxies))
	for i, proxy := range proxies {
		position[proxy.ID] = i
	}
	sort.SliceStable(results, func(i, j int) bool { return position[results[i].ID] < position[results[j].ID] })
	return results, nil
}

// transactionRollbackHandler turns a panic into a rollback and the caller's
// error. Defer it directly; recover has no effect one call deeper.
func transactionRollbackHandler(tx *gorm.DB, err *error) {
	if r := recover(); r != nil {
		tx.Rollback()
		log.Errorf("Transaction rolled back due to panic: %v", r)
		*err = fmt.Errorf("transaction rolled back due to panic: %v", r)
	}
}

func getNumDatabaseFields(model interface{}, db *gorm.DB) (int, error) {
	stmt := &gorm.Statement{DB: db}
	if err := stmt.Parse(model); err != nil {
		return 0, err
	}
	return len(stmt.Schema.DBNames), nil
}
