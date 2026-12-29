package dto

type DeleteSettings struct {
	ProxySelection
	Scope string `json:"scope"`
}
