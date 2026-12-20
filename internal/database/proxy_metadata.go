package database

import (
	"fmt"
	"strings"

	"maglane/internal/domain"

	"gorm.io/gorm"
)

type ProxyMetadataUpdate struct {
	domain.ProxyGeo
	ID            uint64
	Country       string
	EstimatedType string
}

func MetadataFor(p domain.Proxy) ProxyMetadataUpdate {
	return ProxyMetadataUpdate{ID: p.ID, Country: p.Country, EstimatedType: p.EstimatedType, ProxyGeo: p.ProxyGeo}
}

type ProxyMetadataProvider uint8

const (
	LocalProxyMetadata ProxyMetadataProvider = iota
	ipGeolocationProxyMetadata
)

// Local enrichment must preserve fresh provider results. Provider projections
// use the same writer inside their cursor transaction and take precedence.
func UpdateProxyMetadataBatch(tx *gorm.DB, batch []ProxyMetadataUpdate, provider ProxyMetadataProvider) error {
	if len(batch) == 0 {
		return nil
	}

	values := make([]string, len(batch))
	args := make([]any, 0, len(batch)*6)
	for i, proxy := range batch {
		values[i] = "(?::bigint, ?::text, ?::text, ?::text, ?::text, ?::text)"
		args = append(args, proxy.ID, proxy.Country, proxy.EstimatedType, proxy.City, proxy.Region, proxy.ISP)
	}

	query := fmt.Sprintf(`UPDATE proxies AS p
SET country = tmp.country,
    estimated_type = tmp.estimated_type, city = tmp.city, region = tmp.region, isp = tmp.isp
FROM (VALUES %s) AS tmp(id, country, estimated_type, city, region, isp)
WHERE p.id = tmp.id
  AND (p.country, p.estimated_type, p.city, p.region, p.isp) IS DISTINCT FROM (tmp.country, tmp.estimated_type, tmp.city, tmp.region, tmp.isp)`, strings.Join(values, ","))
	switch provider {
	case LocalProxyMetadata:
		guard, guardArgs := ipGeolocationMetadataGuard("tmp")
		query += guard
		args = append(args, guardArgs...)
	case ipGeolocationProxyMetadata:
	default:
		return fmt.Errorf("unknown proxy metadata provider %d", provider)
	}
	return tx.Exec(query, args...).Error
}
