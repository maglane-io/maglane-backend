package domain

import "time"

// One durable, coalesced refresh request per route. Version fences completion
// when newer statistics arrive while a worker is calculating reputation, and
// MinCreatedAt tracks the earliest statistic timestamp queued since the last
// completed refresh so delayed out-of-order results rewind incremental reads.
type ProxyReputationRefresh struct {
	ProxyID      uint64     `gorm:"primaryKey;autoIncrement:false"`
	Version      uint64     `gorm:"not null;default:1"`
	RequestedAt  time.Time  `gorm:"not null;index:idx_reputation_refresh_pending,priority:1"`
	LeaseUntil   time.Time  `gorm:"not null;index:idx_reputation_refresh_pending,priority:2"`
	MinCreatedAt *time.Time `gorm:""`
}
