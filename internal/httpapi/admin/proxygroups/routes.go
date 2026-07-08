package proxygroups

import (
	"net/http"

	"github.com/go-chi/chi/v5"
)

func RegisterRoutes(r chi.Router, h *Handler) {
	r.Get("/proxy-groups", h.listProxyGroups)
	r.Post("/proxy-groups", h.addProxyGroup)
	r.Put("/proxy-groups/{groupID}", h.updateProxyGroup)
	r.Delete("/proxy-groups/{groupID}", h.deleteProxyGroup)
}

// Exported wrappers (mirror the proxies package) in case external code wants to
// mount individual handlers outside the group.
func (h *Handler) AddProxyGroup(w http.ResponseWriter, r *http.Request)    { h.addProxyGroup(w, r) }
func (h *Handler) UpdateProxyGroup(w http.ResponseWriter, r *http.Request) { h.updateProxyGroup(w, r) }
func (h *Handler) DeleteProxyGroup(w http.ResponseWriter, r *http.Request) { h.deleteProxyGroup(w, r) }
