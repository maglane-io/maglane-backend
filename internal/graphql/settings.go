package graphql

import (
	"context"
	"fmt"
	"strings"

	"maglane/internal/api/dto"
	"maglane/internal/domain"
	"maglane/internal/judgestore"
	"maglane/internal/scrapestore"
	workspacesettings "maglane/internal/settings"
	workspaces "maglane/internal/workspace"

	gql "github.com/graphql-go/graphql"
)

func buildUserSettings(workspace domain.Workspace, preference domain.WorkspaceMemberPreference, judges []dto.SimpleWorkspaceJudge, sources []string) map[string]interface{} {
	dtoSettings := workspace.ToUserSettings(judges, sources, preference)

	judgeList := make([]map[string]interface{}, 0, len(dtoSettings.SimpleUserJudges))
	for _, judge := range dtoSettings.SimpleUserJudges {
		judgeList = append(judgeList, map[string]interface{}{
			"url":   judge.Url,
			"regex": judge.Regex,
		})
	}

	return map[string]interface{}{
		"checkerSettings":            checkerSettingsOutput(dtoSettings.CheckerSettings),
		"transportProtocol":          dtoSettings.TransportProtocol,
		"httpProtocol":               dtoSettings.HTTPProtocol,
		"httpsProtocol":              dtoSettings.HTTPSProtocol,
		"socks4Protocol":             dtoSettings.SOCKS4Protocol,
		"socks5Protocol":             dtoSettings.SOCKS5Protocol,
		"timeout":                    int(dtoSettings.Timeout),
		"retries":                    int(dtoSettings.Retries),
		"useHttpsForSocks":           dtoSettings.UseHttpsForSocks,
		"autoRemoveFailingProxies":   dtoSettings.AutoRemoveFailingProxies,
		"autoRemoveFailureThreshold": int(dtoSettings.AutoRemoveFailureThreshold),
		"failureAction":              dtoSettings.FailureAction,
		"judges":                     judgeList,
		"scrapingSources":            dtoSettings.ScrapingSources,
		"proxyListColumns":           dtoSettings.ProxyListColumns,
		"scrapeSourceProxyColumns":   dtoSettings.ScrapeSourceProxyColumns,
		"scrapeSourceListColumns":    dtoSettings.ScrapeSourceListColumns,
	}
}

func applyUserSettings(ctx context.Context, input map[string]interface{}) error {
	if input == nil {
		return fmt.Errorf("missing input")
	}

	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	workspaceID, role, err := WorkspaceAccessFromContext(ctx)
	if err != nil {
		return err
	}
	if domain.WorkspaceRoleRank(role) < domain.WorkspaceRoleRank(domain.WorkspaceRoleOperator) {
		return fmt.Errorf("workspace role does not permit settings changes")
	}
	timeout, _ := input["timeout"].(int)
	retries, _ := input["retries"].(int)
	failureThreshold, _ := input["autoRemoveFailureThreshold"].(int)
	if err := workspacesettings.ValidateCheckerLimits(timeout, retries, failureThreshold); err != nil {
		return err
	}
	if workspaces.GetWorkspaceByID(workspaceID).ID == 0 {
		return fmt.Errorf("workspace %d not found", workspaceID)
	}
	// Only the fields the client supplied go into the save, under their REST
	// names. The save keeps the stored value of every other field, which it
	// reads under the workspace lock. GraphQL drops null values from input, so
	// null means omitted, while an empty list is a value.
	settings := dto.UserSettings{ProvidedFields: make(map[string]bool, len(input))}
	provide := func(name string) { settings.ProvidedFields[strings.ToLower(name)] = true }
	if raw, ok := input["checkerSettings"].(map[string]interface{}); ok {
		parsed, err := parseCheckerSettings(raw)
		if err != nil {
			return err
		}
		settings.CheckerSettings = parsed
		provide("checker_settings")
	}
	if transport, ok := input["transportProtocol"].(string); ok {
		settings.TransportProtocol = transport
		provide("transport_protocol")
	}

	if v, ok := input["httpProtocol"].(bool); ok {
		settings.HTTPProtocol = v
		provide("http_protocol")
	}
	if v, ok := input["httpsProtocol"].(bool); ok {
		settings.HTTPSProtocol = v
		provide("https_protocol")
	}
	if v, ok := input["socks4Protocol"].(bool); ok {
		settings.SOCKS4Protocol = v
		provide("socks4_protocol")
	}
	if v, ok := input["socks5Protocol"].(bool); ok {
		settings.SOCKS5Protocol = v
		provide("socks5_protocol")
	}
	if v, ok := input["timeout"].(int); ok {
		settings.Timeout = uint16(v)
		provide("timeout")
	}
	if v, ok := input["retries"].(int); ok {
		settings.Retries = uint8(v)
		provide("retries")
	}
	if v, ok := input["useHttpsForSocks"].(bool); ok {
		settings.UseHttpsForSocks = v
		provide("UseHttpsForSocks")
	}
	if v, ok := input["autoRemoveFailingProxies"].(bool); ok {
		settings.AutoRemoveFailingProxies = v
		provide("auto_remove_failing_proxies")
	}
	if v, ok := input["autoRemoveFailureThreshold"].(int); ok {
		settings.AutoRemoveFailureThreshold = uint8(v)
		provide("auto_remove_failure_threshold")
	}
	if v, ok := input["failureAction"].(string); ok {
		settings.FailureAction = v
		provide("failure_action")
	}

	if rawJudges, ok := input["judges"].([]interface{}); ok {
		judges := make([]dto.SimpleWorkspaceJudge, 0, len(rawJudges))
		for _, rawJudge := range rawJudges {
			if judgeMap, ok := rawJudge.(map[string]interface{}); ok {
				judge := dto.SimpleWorkspaceJudge{}
				if url, ok := judgeMap["url"].(string); ok {
					judge.Url = url
				}
				if regex, ok := judgeMap["regex"].(string); ok {
					judge.Regex = regex
				}
				judges = append(judges, judge)
			}
		}
		settings.SimpleUserJudges = judges
		provide("judges")
	}

	if rawColumns, ok := input["proxyListColumns"].([]interface{}); ok {
		columns := make([]string, 0, len(rawColumns))
		for _, raw := range rawColumns {
			if column, ok := raw.(string); ok {
				columns = append(columns, column)
			}
		}
		settings.ProxyListColumns = columns
		provide("proxy_list_columns")
	}
	if rawColumns, ok := input["scrapeSourceProxyColumns"].([]interface{}); ok {
		columns := make([]string, 0, len(rawColumns))
		for _, raw := range rawColumns {
			if column, ok := raw.(string); ok {
				columns = append(columns, column)
			}
		}
		settings.ScrapeSourceProxyColumns = columns
		provide("scrape_source_proxy_columns")
	}
	if rawColumns, ok := input["scrapeSourceListColumns"].([]interface{}); ok {
		columns := make([]string, 0, len(rawColumns))
		for _, raw := range rawColumns {
			if column, ok := raw.(string); ok {
				columns = append(columns, column)
			}
		}
		settings.ScrapeSourceListColumns = columns
		provide("scrape_source_list_columns")
	}

	if err := workspacesettings.SaveWorkspace(workspaceID, userID, settings); err != nil {
		return err
	}

	return nil
}

// settingsTypes holds the GraphQL types of workspace settings, which the
// settings field of Viewer and the settings mutation share.
type settingsTypes struct {
	updateSettingsInput *gql.InputObject
	userSettingsType    *gql.Object
}

func newSettingsTypes() settingsTypes {
	// Retain the historical GraphQL type name for workspace judge settings.
	simpleJudgeType := gql.NewObject(gql.ObjectConfig{
		Name: "SimpleUserJudge",
		Fields: gql.Fields{
			"url":   &gql.Field{Type: gql.NewNonNull(gql.String)},
			"regex": &gql.Field{Type: gql.NewNonNull(gql.String)},
		},
	})

	checkerSettingsType, checkerSettingsInput := checkerSettingsTypes()
	userSettingsType := gql.NewObject(gql.ObjectConfig{
		Name: "UserSettings",
		Fields: gql.Fields{
			"checkerSettings":            &gql.Field{Type: checkerSettingsType},
			"transportProtocol":          &gql.Field{Type: gql.String},
			"httpProtocol":               &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"httpsProtocol":              &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"socks4Protocol":             &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"socks5Protocol":             &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"timeout":                    &gql.Field{Type: gql.NewNonNull(gql.Int)},
			"retries":                    &gql.Field{Type: gql.NewNonNull(gql.Int)},
			"useHttpsForSocks":           &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"autoRemoveFailingProxies":   &gql.Field{Type: gql.NewNonNull(gql.Boolean)},
			"autoRemoveFailureThreshold": &gql.Field{Type: gql.NewNonNull(gql.Int)},
			"failureAction":              &gql.Field{Type: gql.NewNonNull(gql.String)},
			"judges":                     &gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(simpleJudgeType)))},
			"scrapingSources":            &gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String)))},
			"proxyListColumns":           &gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String)))},
			"scrapeSourceProxyColumns":   &gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String)))},
			"scrapeSourceListColumns":    &gql.Field{Type: gql.NewNonNull(gql.NewList(gql.NewNonNull(gql.String)))},
		},
	})

	judgeInputType := gql.NewInputObject(gql.InputObjectConfig{
		Name: "SimpleUserJudgeInput",
		Fields: gql.InputObjectConfigFieldMap{
			"url":   &gql.InputObjectFieldConfig{Type: gql.NewNonNull(gql.String)},
			"regex": &gql.InputObjectFieldConfig{Type: gql.NewNonNull(gql.String)},
		},
	})

	updateSettingsInput := gql.NewInputObject(gql.InputObjectConfig{
		Name: "UpdateUserSettingsInput",
		Fields: gql.InputObjectConfigFieldMap{
			"checkerSettings":            &gql.InputObjectFieldConfig{Type: checkerSettingsInput},
			"transportProtocol":          &gql.InputObjectFieldConfig{Type: gql.String},
			"httpProtocol":               &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"httpsProtocol":              &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"socks4Protocol":             &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"socks5Protocol":             &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"timeout":                    &gql.InputObjectFieldConfig{Type: gql.Int},
			"retries":                    &gql.InputObjectFieldConfig{Type: gql.Int},
			"useHttpsForSocks":           &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"autoRemoveFailingProxies":   &gql.InputObjectFieldConfig{Type: gql.Boolean},
			"autoRemoveFailureThreshold": &gql.InputObjectFieldConfig{Type: gql.Int},
			"failureAction":              &gql.InputObjectFieldConfig{Type: gql.String},
			"judges": &gql.InputObjectFieldConfig{
				Type: gql.NewList(gql.NewNonNull(judgeInputType)),
			},
			"proxyListColumns": &gql.InputObjectFieldConfig{
				Type: gql.NewList(gql.NewNonNull(gql.String)),
			},
			"scrapeSourceProxyColumns": &gql.InputObjectFieldConfig{
				Type: gql.NewList(gql.NewNonNull(gql.String)),
			},
			"scrapeSourceListColumns": &gql.InputObjectFieldConfig{
				Type: gql.NewList(gql.NewNonNull(gql.String)),
			},
		},
	})
	return settingsTypes{updateSettingsInput: updateSettingsInput, userSettingsType: userSettingsType}
}

// settingsViewerFields are the fields this feature adds to the Viewer type.
func settingsViewerFields(types settingsTypes) gql.Fields {
	userSettingsType := types.userSettingsType
	return gql.Fields{
		"settings": &gql.Field{
			Type: gql.NewNonNull(userSettingsType),
			Resolve: func(p gql.ResolveParams) (interface{}, error) {
				if data, ok := p.Source.(*viewerData); ok {
					judges := judgestore.GetWorkspaceJudges(data.workspace.ID)
					sources := scrapestore.GetScrapingSourcesOfUsers(data.workspace.ID)
					return buildUserSettings(data.workspace, data.preference, judges, sources), nil
				}
				return nil, nil
			},
		},
	}
}

// settingsMutationFields are the mutations of workspace settings.
func settingsMutationFields(types settingsTypes) gql.Fields {
	updateSettingsInput, userSettingsType := types.updateSettingsInput, types.userSettingsType
	return gql.Fields{

		"updateUserSettings": &gql.Field{
			Type: userSettingsType,
			Args: gql.FieldConfigArgument{
				"input": &gql.ArgumentConfig{Type: gql.NewNonNull(updateSettingsInput)},
			},
			Resolve: func(p gql.ResolveParams) (interface{}, error) {
				rawInput, _ := p.Args["input"].(map[string]interface{})
				if err := applyUserSettings(p.Context, rawInput); err != nil {
					return nil, err
				}
				viewer, err := fetchViewer(p.Context)
				if err != nil {
					return nil, err
				}
				if data, ok := viewer.(*viewerData); ok {
					judges := judgestore.GetWorkspaceJudges(data.workspace.ID)
					sources := scrapestore.GetScrapingSourcesOfUsers(data.workspace.ID)
					return buildUserSettings(data.workspace, data.preference, judges, sources), nil
				}
				return nil, nil
			},
		},
	}
}
