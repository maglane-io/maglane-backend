package domain

// BlacklistedIP stores normalized IPs that were fetched from blacklist sources.
type BlacklistedIP struct {
	ID uint64 `gorm:"primaryKey;autoIncrement"`

	// IP holds a normalized IPv4 or IPv6 address string.
	IP string `gorm:"type:inet;uniqueIndex;not null"`

	// Source lists the blacklist sources that reported this IP, one per line.
	Source string `gorm:"size:512;not null;default:''"`
}
