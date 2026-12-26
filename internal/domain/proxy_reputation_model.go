package domain

import "time"

const (
	ProxyReputationKindOverall = "overall"
)

type ProxyReputation struct {
	ProxyID      uint64    `gorm:"primaryKey;autoIncrement:false"`
	CalculatedAt time.Time `gorm:"autoCreateTime"`
	Score        float32   `gorm:"type:real;not null"`
	Kind         string    `gorm:"primaryKey;size:16"`
	Label        string    `gorm:"size:16;not null"`
	Signals      []byte    `gorm:"type:bytea"`
	UpdatedAt    time.Time `gorm:"-"`

	Proxy Proxy `gorm:"foreignKey:ProxyID;constraint:OnUpdate:CASCADE,OnDelete:CASCADE;"`
}
