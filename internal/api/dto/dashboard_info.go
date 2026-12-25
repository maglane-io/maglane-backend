package dto

// DashboardReputationBreakdown counts active routes per reputation label.
type DashboardReputationBreakdown struct {
	Good    uint `json:"good"`
	Neutral uint `json:"neutral"`
	Poor    uint `json:"poor"`
	Unknown uint `json:"unknown"`
}

// DashboardStatusBreakdown counts active routes by their latest result under
// the effective checker settings. Unchecked routes have none yet.
type DashboardStatusBreakdown struct {
	Alive     int64 `json:"alive"`
	Dead      int64 `json:"dead"`
	Unchecked int64 `json:"unchecked"`
}

// DashboardProtocolBreakdown counts alive active routes per protocol. A route
// alive on several protocols is in each of their counts.
type DashboardProtocolBreakdown struct {
	HTTP   int64 `json:"http"`
	HTTPS  int64 `json:"https"`
	SOCKS4 int64 `json:"socks4"`
	SOCKS5 int64 `json:"socks5"`
}

// DashboardCountryCount counts active routes in one country.
type DashboardCountryCount struct {
	Country string `json:"country"`
	Count   uint   `json:"count"`
}

// DashboardTopReputationProxy is the active route with the best reputation.
type DashboardTopReputationProxy struct {
	ProxyID uint64  `json:"proxy_id"`
	IP      string  `json:"ip"`
	Port    uint16  `json:"port"`
	Score   float32 `json:"score"`
	Label   string  `json:"label"`
}

// DashboardJudgeCount counts alive routes per anonymity level for one judge.
type DashboardJudgeCount struct {
	JudgeURL           string `json:"judge_url"`
	EliteProxies       uint   `json:"elite_proxies"`
	AnonymousProxies   uint   `json:"anonymous_proxies"`
	TransparentProxies uint   `json:"transparent_proxies"`
}
