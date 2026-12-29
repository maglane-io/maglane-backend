package dto

type ExportSettings struct {
	ProxySelection
	OutputFormat string `json:"outputFormat"`
}
