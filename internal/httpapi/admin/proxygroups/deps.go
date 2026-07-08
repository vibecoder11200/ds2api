package proxygroups

import (
	"strings"

	"ds2api/internal/chathistory"
	"ds2api/internal/config"
	adminshared "ds2api/internal/httpapi/admin/shared"
)

type Handler struct {
	Store       adminshared.ConfigStore
	Pool        adminshared.PoolController
	DS          adminshared.DeepSeekCaller
	OpenAI      adminshared.OpenAIChatCaller
	ChatHistory *chathistory.Store
}

var writeJSON = adminshared.WriteJSON

func fieldString(m map[string]any, key string) string {
	return adminshared.FieldString(m, key)
}
func fieldInt(m map[string]any, key string) int {
	if v, ok := m[key]; ok {
		if n, ok2 := v.(float64); ok2 {
			return int(n)
		}
	}
	return 0
}
func fieldStringSlice(m map[string]any, key string) []string {
	raw, ok := m[key].([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, v := range raw {
		if s, ok := v.(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				out = append(out, t)
			}
		}
	}
	return out
}
func newRequestError(detail string) error { return adminshared.NewRequestError(detail) }
func requestErrorDetail(err error) (string, bool) {
	return adminshared.RequestErrorDetail(err)
}

// toProxyGroup maps a loosely-typed JSON object to a config.ProxyGroup. Fields
// are normalized by the store's validate step, so we only trim-parse here.
func toProxyGroup(m map[string]any) config.ProxyGroup {
	var g config.ProxyGroup
	if m == nil {
		return g
	}
	g.ID = fieldString(m, "id")
	g.Name = fieldString(m, "name")
	g.Strategy = fieldString(m, "strategy")
	g.ProxyIDs = fieldStringSlice(m, "proxy_ids")
	g.Sticky = fieldInt(m, "sticky")
	return g
}

func findProxyGroupByID(c config.Config, groupID string) (config.ProxyGroup, bool) {
	for _, g := range c.ProxyGroups {
		g = config.NormalizeProxyGroup(g)
		if g.ID == groupID {
			return g, true
		}
	}
	return config.ProxyGroup{}, false
}

// proxyGroupResponse is the JSON shape returned to admin/UI clients. We never
// echo anything sensitive — groups only hold proxy IDs (the proxies themselves
// carry the credentials).
func proxyGroupResponse(g config.ProxyGroup) map[string]any {
	g = config.NormalizeProxyGroup(g)
	return map[string]any{
		"id":        g.ID,
		"name":      g.Name,
		"strategy":  g.Strategy,
		"sticky":    g.Sticky,
		"proxy_ids": g.ProxyIDs,
	}
}

