package geolite

import (
	"context"
	"errors"
	"sync"

	"maglane/internal/database"
	"maglane/internal/domain"
	"maglane/internal/platform/pg"
	"maglane/internal/readmodel"

	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"
)

const (
	proxyGeoRefreshBatchSize   = 2000
	proxyGeoRefreshUpdateChunk = 500
	proxyGeoRefreshWorkerLimit = 16
)

var (
	ErrProxyGeoRefreshDatabaseNotInitialized = errors.New("proxy geo refresh skipped: database not initialized")
	ErrProxyGeoRefreshGeoLiteUnavailable     = errors.New("proxy geo refresh skipped: GeoLite databases unavailable")
)

// RunProxyGeoRefreshPass makes one pass over the stored routes and updates
// their GeoLite country and type. It was database.RunProxyGeoRefresh; the
// routine's leader-locked trigger keeps the name RunProxyGeoRefresh.
func RunProxyGeoRefreshPass(ctx context.Context, batchSize int) (int64, int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	if pg.DB == nil {
		return 0, 0, ErrProxyGeoRefreshDatabaseNotInitialized
	}

	if !GeoLiteAvailable() {
		return 0, 0, ErrProxyGeoRefreshGeoLiteUnavailable
	}

	return refreshProxyGeoData(ctx, batchSize)
}

func refreshProxyGeoData(ctx context.Context, batchSize int) (int64, int64, error) {
	if pg.DB == nil {
		return 0, 0, ErrProxyGeoRefreshDatabaseNotInitialized
	}

	if batchSize <= 0 {
		batchSize = proxyGeoRefreshBatchSize
	}

	var (
		scanned int64
		updated int64
	)

	proxies := make([]domain.Proxy, 0, batchSize)

	result := pg.DB.WithContext(ctx).
		Model(&domain.Proxy{}).
		Select("id", "host", "ip_address", "country", "estimated_type", "city", "region", "isp").
		Where("ip_address IS NOT NULL").
		FindInBatches(&proxies, batchSize, func(tx *gorm.DB, batch int) error {
			if len(proxies) == 0 {
				return nil
			}

			currentBatch := make([]domain.Proxy, len(proxies))
			copy(currentBatch, proxies)

			updates, err := buildProxyGeoUpdates(ctx, currentBatch)
			scanned += int64(len(currentBatch))
			if err != nil {
				return err
			}
			if len(updates) == 0 {
				return nil
			}
			if err := applyProxyGeoUpdates(ctx, updates); err != nil {
				return err
			}
			updated += int64(len(updates))
			return nil
		})

	if result.Error != nil {
		return scanned, updated, result.Error
	}

	return scanned, updated, nil
}

func buildProxyGeoUpdates(ctx context.Context, proxies []domain.Proxy) ([]database.ProxyMetadataUpdate, error) {
	if len(proxies) == 0 {
		return nil, nil
	}
	cached, err := database.LoadIPGeolocationOverrides(ctx, proxies)
	if err != nil {
		return nil, err
	}

	local := GeoLiteAvailable()
	updates := make([]database.ProxyMetadataUpdate, 0, len(proxies))
	var mu sync.Mutex

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(proxyGeoRefreshWorkerLimit)

	for _, proxy := range proxies {
		proxy := proxy
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}

			ip := proxy.GetIPAddress()
			if ip == "" {
				return nil
			}
			before := database.MetadataFor(proxy)
			if enrichRoute(&proxy, ip, local, cached[ip]) {
				proxy.EstimatedType = refineProxyTypeWithDNS(proxy.EstimatedType, getCachedDNS(ip))
			}
			update := database.MetadataFor(proxy)
			if before == update {
				return nil
			}
			mu.Lock()
			updates = append(updates, update)
			mu.Unlock()
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return nil, err
	}

	return updates, nil
}

func applyProxyGeoUpdates(ctx context.Context, updates []database.ProxyMetadataUpdate) error {
	if len(updates) == 0 {
		return nil
	}

	for start := 0; start < len(updates); start += proxyGeoRefreshUpdateChunk {
		end := start + proxyGeoRefreshUpdateChunk
		if end > len(updates) {
			end = len(updates)
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		batch := updates[start:end]
		if err := database.UpdateProxyMetadataBatch(pg.DB.WithContext(ctx), batch, database.LocalProxyMetadata); err != nil {
			return err
		}
		proxyIDs := make([]uint64, 0, len(batch))
		for _, update := range batch {
			proxyIDs = append(proxyIDs, update.ID)
		}
		readmodel.QueueReadModelRefreshForProxyIDs(proxyIDs)
	}

	return nil
}
