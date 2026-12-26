package domain

import "time"

// ProxyReputationWindow stores the bounded latest-20 check samples per protocol
// for a route together with the newest statistic watermark already folded into
// the window. Subsequent reputation refreshes scan only newly arrived checks
// using proxy_statistics' existing (proxy_id, created_at DESC, id DESC) index
// without adding an index to proxy_statistics.
type ProxyReputationWindow struct {
	ProxyID            uint64    `gorm:"primaryKey;autoIncrement:false"`
	WatermarkCreatedAt time.Time `gorm:"not null"`
	WatermarkStatID    uint64    `gorm:"not null"`
	Samples            []byte    `gorm:"type:bytea"`
	UpdatedAt          time.Time `gorm:"autoUpdateTime"`

	Proxy Proxy `gorm:"foreignKey:ProxyID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
}
