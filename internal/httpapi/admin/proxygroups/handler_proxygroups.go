package proxygroups

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5"

	"ds2api/internal/config"
)

// validateProxyGroupMutation re-runs proxy-group validation against the whole
// config after a mutation. Called inside Store.Update so a bad group rolls back.
func validateProxyGroupMutation(cfg *config.Config) error {
	if cfg == nil {
		return nil
	}
	if err := config.ValidateProxyGroupConfig(cfg.ProxyGroups); err != nil {
		return err
	}
	return config.ValidateAccountProxyGroupReferences(cfg.Accounts, cfg.ProxyGroups)
}

func (h *Handler) listProxyGroups(w http.ResponseWriter, _ *http.Request) {
	groups := h.Store.Snapshot().ProxyGroups
	items := make([]map[string]any, 0, len(groups))
	for _, g := range groups {
		items = append(items, proxyGroupResponse(g))
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "total": len(items)})
}

func (h *Handler) addProxyGroup(w http.ResponseWriter, r *http.Request) {
	var req map[string]any
	_ = json.NewDecoder(r.Body).Decode(&req)
	group := toProxyGroup(req)
	err := h.Store.Update(func(c *config.Config) error {
		c.ProxyGroups = append(c.ProxyGroups, group)
		return validateProxyGroupMutation(c)
	})
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "proxy_group": proxyGroupResponse(group)})
}

func (h *Handler) updateProxyGroup(w http.ResponseWriter, r *http.Request) {
	groupID := chi.URLParam(r, "groupID")
	if decoded, err := url.PathUnescape(groupID); err == nil {
		groupID = decoded
	}
	var req map[string]any
	_ = json.NewDecoder(r.Body).Decode(&req)
	group := toProxyGroup(req)
	group.ID = strings.TrimSpace(groupID)

	err := h.Store.Update(func(c *config.Config) error {
		for i, existing := range c.ProxyGroups {
			existing = config.NormalizeProxyGroup(existing)
			if existing.ID != group.ID {
				continue
			}
			c.ProxyGroups[i] = group
			return validateProxyGroupMutation(c)
		}
		return newRequestError("proxy group not found")
	})
	if err != nil {
		if detail, ok := requestErrorDetail(err); ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"detail": detail})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "proxy_group": proxyGroupResponse(group)})
}

func (h *Handler) deleteProxyGroup(w http.ResponseWriter, r *http.Request) {
	groupID := chi.URLParam(r, "groupID")
	if decoded, err := url.PathUnescape(groupID); err == nil {
		groupID = decoded
	}
	err := h.Store.Update(func(c *config.Config) error {
		idx := -1
		for i, existing := range c.ProxyGroups {
			existing = config.NormalizeProxyGroup(existing)
			if existing.ID == strings.TrimSpace(groupID) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return newRequestError("proxy group not found")
		}
		c.ProxyGroups = append(c.ProxyGroups[:idx], c.ProxyGroups[idx+1:]...)
		// Unbind any account that pointed at the removed group.
		for i := range c.Accounts {
			if strings.TrimSpace(c.Accounts[i].ProxyGroupID) == strings.TrimSpace(groupID) {
				c.Accounts[i].ProxyGroupID = ""
				if strings.EqualFold(strings.TrimSpace(c.Accounts[i].ProxyMode), "group") {
					c.Accounts[i].ProxyMode = ""
				}
			}
		}
		return validateProxyGroupMutation(c)
	})
	if err != nil {
		if detail, ok := requestErrorDetail(err); ok {
			writeJSON(w, http.StatusNotFound, map[string]any{"detail": detail})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"detail": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true})
}
