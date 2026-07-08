package client

import (
	"bufio"
	"context"
	"crypto/tls"
	dsprotocol "ds2api/internal/deepseek/protocol"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/proxy"

	"ds2api/internal/auth"
	"ds2api/internal/config"
	trans "ds2api/internal/deepseek/transport"
)

type requestClients struct {
	regular   trans.Doer
	stream    trans.Doer
	fallback  trans.Doer
	fallbackS trans.Doer
}

type hostLookupFunc func(ctx context.Context, network, host string) ([]string, error)

var proxyConnectivityTestURL = "https://chat.deepseek.com/"

var defaultHostLookup hostLookupFunc = func(ctx context.Context, _ string, host string) ([]string, error) {
	return net.DefaultResolver.LookupHost(ctx, host)
}

func proxyDialAddress(ctx context.Context, proxyType, address string, lookup hostLookupFunc) (string, error) {
	proxyType = strings.ToLower(strings.TrimSpace(proxyType))
	if proxyType != "socks5" {
		return address, nil
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", err
	}
	if net.ParseIP(host) != nil {
		return address, nil
	}
	if lookup == nil {
		lookup = defaultHostLookup
	}
	addrs, err := lookup(ctx, "ip", host)
	if err != nil {
		return "", err
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("no ip address resolved for %s", host)
	}
	return net.JoinHostPort(addrs[0], port), nil
}

func proxyCacheKey(proxyCfg config.Proxy) string {
	proxyCfg = config.NormalizeProxy(proxyCfg)
	return strings.Join([]string{
		proxyCfg.ID,
		proxyCfg.Type,
		strings.ToLower(proxyCfg.Host),
		strconv.Itoa(proxyCfg.Port),
		proxyCfg.Username,
		proxyCfg.Password,
	}, "|")
}

// httpConnectDialContext builds a dialer that tunnels through an HTTP/HTTPS
// proxy using the CONNECT method (RFC 7231 §4.3.6). For "https" the upstream
// connection to the proxy server is wrapped in TLS; for "http" it is plaintext.
// The proxy address is resolved by the proxy itself, so the target host:port is
// forwarded verbatim (mirrors the socks5h behaviour).
func httpConnectDialContext(proxyCfg config.Proxy) (trans.DialContextFunc, error) {
	proxyAddr := net.JoinHostPort(proxyCfg.Host, strconv.Itoa(proxyCfg.Port))
	isTLS := proxyCfg.Type == "https"

	var authHeader string
	if proxyCfg.Username != "" || proxyCfg.Password != "" {
		cred := proxyCfg.Username + ":" + proxyCfg.Password
		authHeader = "Proxy-Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte(cred)) + "\r\n"
	}

	forward := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}

	return func(ctx context.Context, network, address string) (net.Conn, error) {
		rawConn, err := forward.DialContext(ctx, network, proxyAddr)
		if err != nil {
			return nil, err
		}

		// Apply a deadline for the CONNECT handshake only; the transport will
		// take over timeouts for the subsequent request.
		handshakeDeadline := time.Now().Add(15 * time.Second)
		if deadline, ok := ctx.Deadline(); ok && deadline.Before(handshakeDeadline) {
			handshakeDeadline = deadline
		}
		_ = rawConn.SetDeadline(handshakeDeadline)

		var conn net.Conn = rawConn
		if isTLS {
			conn = tls.Client(rawConn, &tls.Config{ServerName: proxyCfg.Host})
		}

		reqLine := "CONNECT " + address + " HTTP/1.1\r\nHost: " + address + "\r\n" + authHeader + "\r\n"
		if _, err := conn.Write([]byte(reqLine)); err != nil {
			conn.Close()
			return nil, fmt.Errorf("http proxy write: %w", err)
		}

		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("http proxy read: %w", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			conn.Close()
			return nil, fmt.Errorf("http proxy CONNECT failed: %s", resp.Status)
		}

		// Clear the handshake deadline; hand the live tunnel back to the transport.
		_ = conn.SetDeadline(time.Time{})
		if br.Buffered() > 0 {
			// The proxy should not pipeline data after a CONNECT 200, but keep any
			// buffered bytes visible to the caller via a prefix reader.
			return &bufferedConn{r: br, Conn: conn}, nil
		}
		return conn, nil
	}, nil
}

// bufferedConn lets a bufio.Reader's already-read bytes be consumed before the
// underlying connection, in the rare case a proxy pipelines data after CONNECT.
type bufferedConn struct {
	r  *bufio.Reader
	net.Conn
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	if b.r.Buffered() > 0 {
		return b.r.Read(p)
	}
	return b.Conn.Read(p)
}

func proxyDialContext(proxyCfg config.Proxy) (trans.DialContextFunc, error) {
	proxyCfg = config.NormalizeProxy(proxyCfg)

	// HTTP/HTTPS proxies tunnel via CONNECT instead of SOCKS5.
	switch proxyCfg.Type {
	case "http", "https":
		return httpConnectDialContext(proxyCfg)
	}

	var authCfg *proxy.Auth
	if proxyCfg.Username != "" || proxyCfg.Password != "" {
		authCfg = &proxy.Auth{User: proxyCfg.Username, Password: proxyCfg.Password}
	}
	forward := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	dialer, err := proxy.SOCKS5("tcp", net.JoinHostPort(proxyCfg.Host, strconv.Itoa(proxyCfg.Port)), authCfg, forward)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		target, err := proxyDialAddress(ctx, proxyCfg.Type, address, defaultHostLookup)
		if err != nil {
			return nil, err
		}
		if ctxDialer, ok := dialer.(proxy.ContextDialer); ok {
			return ctxDialer.DialContext(ctx, network, target)
		}
		return dialer.Dial(network, target)
	}, nil
}

func (c *Client) defaultRequestClients() requestClients {
	return requestClients{
		regular:   c.regular,
		stream:    c.stream,
		fallback:  c.fallback,
		fallbackS: c.fallbackS,
	}
}

func (c *Client) resolveProxyForAccount(acc config.Account) (config.Proxy, bool) {
	if c == nil || c.Store == nil {
		return config.Proxy{}, false
	}
	proxyID := strings.TrimSpace(acc.ProxyID)
	if proxyID == "" {
		return config.Proxy{}, false
	}
	snap := c.Store.Snapshot()
	for _, proxyCfg := range snap.Proxies {
		proxyCfg = config.NormalizeProxy(proxyCfg)
		if proxyCfg.ID == proxyID {
			return proxyCfg, true
		}
	}
	return config.Proxy{}, false
}

func (c *Client) requestClientsFromContext(ctx context.Context) requestClients {
	if a, ok := auth.FromContext(ctx); ok {
		return c.requestClientsForAccount(a.Account)
	}
	return c.defaultRequestClients()
}

func (c *Client) requestClientsForAuth(ctx context.Context, a *auth.RequestAuth) requestClients {
	if a != nil {
		return c.requestClientsForAccount(a.Account)
	}
	return c.requestClientsFromContext(ctx)
}

func (c *Client) requestClientsForAccount(acc config.Account) requestClients {
	// Proxy group rotation takes precedence over a single fixed proxy.
	mode := strings.ToLower(strings.TrimSpace(acc.ProxyMode))
	if mode == "group" {
		return c.requestClientsForGroup(acc)
	}
	if mode == "none" {
		return c.defaultRequestClients()
	}

	// "fixed" or empty (legacy) → use the single ProxyID as before.
	proxyCfg, ok := c.resolveProxyForAccount(acc)
	if !ok {
		return c.defaultRequestClients()
	}

	key := proxyCacheKey(proxyCfg)
	c.proxyClientsMu.RLock()
	cached, ok := c.proxyClients[key]
	c.proxyClientsMu.RUnlock()
	if ok {
		return cached
	}

	dialContext, err := proxyDialContext(proxyCfg)
	if err != nil {
		config.Logger.Warn("[proxy] build dialer failed", "proxy_id", proxyCfg.ID, "error", err)
		return c.defaultRequestClients()
	}

	bundle := requestClients{
		regular:   trans.NewWithDialContext(60*time.Second, dialContext),
		stream:    trans.NewWithDialContext(0, dialContext),
		fallback:  trans.NewFallbackClient(60*time.Second, dialContext),
		fallbackS: trans.NewFallbackClient(0, dialContext),
	}

	c.proxyClientsMu.Lock()
	if c.proxyClients == nil {
		c.proxyClients = make(map[string]requestClients)
	}
	c.proxyClients[key] = bundle
	c.proxyClientsMu.Unlock()
	return bundle
}

// requestClientsForGroup resolves the account's proxy group into a rotating
// bundle. Each proxy in the group is built + cached as its own requestClients
// (reusing the same proxyClients cache as fixed proxies), then the 4 transport
// fields are wrapped in a rotatingDoer that picks one per request by strategy.
func (c *Client) requestClientsForGroup(acc config.Account) requestClients {
	group, ok := c.resolveProxyGroupForAccount(acc)
	if !ok || len(group.ProxyIDs) == 0 {
		return c.defaultRequestClients()
	}

	// Build (or fetch from cache) one requestClients per proxy in the group.
	members := make([]requestClients, 0, len(group.ProxyIDs))
	for _, pid := range group.ProxyIDs {
		proxyCfg, found := c.resolveProxyByID(pid)
		if !found {
			config.Logger.Warn("[proxy-group] skipping unknown proxy in group", "proxy_id", pid, "group_id", group.ID)
			continue
		}
		// Reuse the per-proxy cache so a proxy shared by a fixed account and a
		// group shares the same dialers.
		key := proxyCacheKey(proxyCfg)
		c.proxyClientsMu.RLock()
		bundle, cached := c.proxyClients[key]
		c.proxyClientsMu.RUnlock()
		if !cached {
			dialContext, err := proxyDialContext(proxyCfg)
			if err != nil {
				config.Logger.Warn("[proxy-group] build dialer failed", "proxy_id", pid, "error", err)
				continue
			}
			bundle = requestClients{
				regular:   trans.NewWithDialContext(60*time.Second, dialContext),
				stream:    trans.NewWithDialContext(0, dialContext),
				fallback:  trans.NewFallbackClient(60*time.Second, dialContext),
				fallbackS: trans.NewFallbackClient(0, dialContext),
			}
			c.proxyClientsMu.Lock()
			if c.proxyClients == nil {
				c.proxyClients = make(map[string]requestClients)
			}
			c.proxyClients[key] = bundle
			c.proxyClientsMu.Unlock()
		}
		members = append(members, bundle)
	}
	if len(members) == 0 {
		return c.defaultRequestClients()
	}
	if len(members) == 1 {
		return members[0]
	}

	sticky := group.Sticky
	if sticky < 1 {
		sticky = 1
	}
	// All four requestClients fields are trans.Doer now, so the same rotatingDoer
	// wraps regular/stream/fallback/fallbackS uniformly.
	mk := func(kind string) trans.Doer {
		var ds []trans.Doer
		for _, m := range members {
			var d trans.Doer
			switch kind {
			case "regular":
				d = m.regular
			case "stream":
				d = m.stream
			case "fallback":
				d = m.fallback
			case "fallbackS":
				d = m.fallbackS
			}
			if d != nil {
				ds = append(ds, d)
			}
		}
		if len(ds) == 0 {
			return nil
		}
		return newRotatingDoer(ds, group.Strategy, sticky)
	}
	rg := mk("regular")
	if rg == nil {
		return members[0]
	}
	return requestClients{
		regular:   rg,
		stream:    mk("stream"),
		fallback:  mk("fallback"),
		fallbackS: mk("fallbackS"),
	}
}

// resolveProxyGroupForAccount looks up the account's proxy group in the current
// config snapshot.
func (c *Client) resolveProxyGroupForAccount(acc config.Account) (config.ProxyGroup, bool) {
	if c == nil || c.Store == nil {
		return config.ProxyGroup{}, false
	}
	groupID := strings.TrimSpace(acc.ProxyGroupID)
	if groupID == "" {
		return config.ProxyGroup{}, false
	}
	snap := c.Store.Snapshot()
	for _, g := range snap.ProxyGroups {
		g = config.NormalizeProxyGroup(g)
		if g.ID == groupID {
			return g, true
		}
	}
	return config.ProxyGroup{}, false
}

// resolveProxyByID finds a single proxy by id in the config snapshot.
func (c *Client) resolveProxyByID(proxyID string) (config.Proxy, bool) {
	if c == nil || c.Store == nil {
		return config.Proxy{}, false
	}
	snap := c.Store.Snapshot()
	for _, p := range snap.Proxies {
		p = config.NormalizeProxy(p)
		if p.ID == proxyID {
			return p, true
		}
	}
	return config.Proxy{}, false
}

func applyProxyConnectivityHeaders(req *http.Request) {
	if req == nil {
		return
	}
	for key, value := range dsprotocol.BaseHeaders {
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if key == "" || value == "" {
			continue
		}
		req.Header.Set(key, value)
	}
}

func proxyConnectivityStatus(statusCode int) (bool, string) {
	switch {
	case statusCode >= 200 && statusCode < 300:
		return true, fmt.Sprintf("代理可达，目标返回 HTTP %d", statusCode)
	case statusCode >= 300 && statusCode < 500:
		return true, fmt.Sprintf("代理可达，但目标返回 HTTP %d（可能是风控或挑战）", statusCode)
	default:
		return false, fmt.Sprintf("目标返回 HTTP %d", statusCode)
	}
}

func TestProxyConnectivity(ctx context.Context, proxyCfg config.Proxy) map[string]any {
	start := time.Now()
	proxyCfg = config.NormalizeProxy(proxyCfg)
	result := map[string]any{
		"success":       false,
		"proxy_id":      proxyCfg.ID,
		"proxy_type":    proxyCfg.Type,
		"response_time": 0,
	}

	if err := config.ValidateProxyConfig([]config.Proxy{proxyCfg}); err != nil {
		result["message"] = "代理配置无效: " + err.Error()
		return result
	}
	dialContext, err := proxyDialContext(proxyCfg)
	if err != nil {
		result["message"] = "代理拨号器初始化失败: " + err.Error()
		return result
	}

	client := trans.NewFallbackClient(15*time.Second, dialContext)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, proxyConnectivityTestURL, nil)
	if err != nil {
		result["message"] = err.Error()
		return result
	}
	applyProxyConnectivityHeaders(req)

	resp, err := client.Do(req)
	result["response_time"] = int(time.Since(start).Milliseconds())
	if err != nil {
		result["message"] = err.Error()
		return result
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			config.Logger.Warn("[proxy] close response body failed", "proxy_id", proxyCfg.ID, "error", closeErr)
		}
	}()

	result["status_code"] = resp.StatusCode
	result["success"], result["message"] = proxyConnectivityStatus(resp.StatusCode)
	return result
}
