package scanner

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// ProxyScheme enumerates supported proxy protocols.
type ProxyScheme string

const (
	SchemeHTTP   ProxyScheme = "http"
	SchemeHTTPS  ProxyScheme = "https"
	SchemeSOCKS5 ProxyScheme = "socks5"
)

// Proxy represents a single proxy endpoint with health state.
type Proxy struct {
	URL        *url.URL
	mu         sync.Mutex
	cooldownAt time.Time // unavailable until this instant
	failures   int
	lastUsed   time.Time
	uses       uint64
	nowFn      func() time.Time // injectable for tests
}

// NewProxy parses a proxy URL string and normalizes its scheme.
func NewProxy(raw string) (*Proxy, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("empty proxy")
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse proxy %q: %w", raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https", "socks5", "socks5h":
		// ok
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("proxy %q missing host", raw)
	}
	// Normalize socks5h → socks5 (Go's stdlib only knows "socks5").
	if strings.EqualFold(u.Scheme, "socks5h") {
		u.Scheme = "socks5"
	}
	return &Proxy{URL: u, nowFn: time.Now}, nil
}

// String returns the proxy URL string.
func (p *Proxy) String() string { return p.URL.String() }

// Scheme returns the normalized scheme.
func (p *Proxy) Scheme() ProxyScheme {
	return ProxyScheme(strings.ToLower(p.URL.Scheme))
}

// Available reports whether the proxy is currently usable.
func (p *Proxy) Available(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !now.Before(p.cooldownAt)
}

// CooldownRemaining returns how long until the proxy is available again.
func (p *Proxy) CooldownRemaining(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Before(p.cooldownAt) {
		return p.cooldownAt.Sub(now)
	}
	return 0
}

// MarkSuccess clears failures and cooldown; updates lastUsed/uses.
func (p *Proxy) MarkSuccess(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures = 0
	p.cooldownAt = time.Time{}
	p.lastUsed = now
	p.uses++
}

// MarkFailure increments failure count and applies a cooldown that grows
// with consecutive failures. `base` is the cooldown after the first failure.
func (p *Proxy) MarkFailure(now time.Time, base time.Duration) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failures++
	if base <= 0 {
		base = 2 * time.Second
	}
	shift := p.failures - 1
	if shift > 6 {
		shift = 6
	}
	cd := base * time.Duration(1<<shift)
	if cd > 10*time.Minute {
		cd = 10 * time.Minute
	}
	p.cooldownAt = now.Add(cd)
	p.lastUsed = now
	p.uses++
	return cd
}

// SetCooldown explicitly blocks the proxy for d.
func (p *Proxy) SetCooldown(now time.Time, d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if d <= 0 {
		return
	}
	p.cooldownAt = now.Add(d)
	p.lastUsed = now
}

// Pool manages a set of proxies plus an optional direct-connection fallback.
type Pool struct {
	mu       sync.Mutex
	proxies  []*Proxy
	direct   bool
	rr       int
	strategy Strategy
	nowFn    func() time.Time
}

// Strategy controls proxy selection.
type Strategy string

const (
	StrategyRoundRobin Strategy = "round-robin"
	StrategyLRU        Strategy = "lru"
)

// NewPool creates a pool. If direct==true a synthetic nil-proxy is allowed
// as a fallback when all proxies are cooling down.
func NewPool(proxies []*Proxy, direct bool, strategy Strategy) *Pool {
	if strategy == "" || (strategy != StrategyRoundRobin && strategy != StrategyLRU) {
		strategy = StrategyLRU
	}
	return &Pool{
		proxies:  proxies,
		direct:   direct,
		strategy: strategy,
		nowFn:    time.Now,
	}
}

// LoadProxiesFromFile reads one proxy URL per line, ignoring blank lines
// and '#' comments.
func LoadProxiesFromFile(path string) ([]*Proxy, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []*Proxy
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	line := 0
	for sc.Scan() {
		line++
		s := strings.TrimSpace(sc.Text())
		if s == "" || strings.HasPrefix(s, "#") {
			continue
		}
		p, err := NewProxy(s)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		out = append(out, p)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Size returns the number of configured proxies.
func (pl *Pool) Size() int {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	return len(pl.proxies)
}

// Acquire returns the next usable proxy. If none is available and direct
// fallback is enabled, it returns (nil, nil) — meaning "connect directly".
// If nothing is usable and no direct fallback exists, it returns the proxy
// with the shortest remaining cooldown alongside a boolean indicating it
// must still wait.
func (pl *Pool) Acquire(ctx context.Context) (*Proxy, time.Duration, error) {
	pl.mu.Lock()
	defer pl.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	now := pl.nowFn()

	if len(pl.proxies) == 0 {
		if pl.direct {
			return nil, 0, nil
		}
		return nil, 0, errors.New("no proxies configured and direct fallback disabled")
	}

	var picked *Proxy
	switch pl.strategy {
	case StrategyRoundRobin:
		n := len(pl.proxies)
		for i := 0; i < n; i++ {
			idx := (pl.rr + i) % n
			p := pl.proxies[idx]
			p.mu.Lock()
			avail := !now.Before(p.cooldownAt)
			p.mu.Unlock()
			if avail {
				picked = p
				pl.rr = idx + 1
				break
			}
		}
	default: // LRU
		var bestLast time.Time
		for _, p := range pl.proxies {
			// Snapshot under the proxy lock: never hold Pool.mu while
			// blocking on a Proxy.mu that some other goroutine might
			// acquire before Pool.mu (lock-order inversion).
			p.mu.Lock()
			avail := !now.Before(p.cooldownAt)
			last := p.lastUsed
			p.mu.Unlock()
			if !avail {
				continue
			}
			if picked == nil || last.Before(bestLast) {
				picked = p
				bestLast = last
			}
		}
	}

	if picked != nil {
		return picked, 0, nil
	}

	// Nothing available.
	if pl.direct {
		return nil, 0, nil
	}

	// Return the proxy with the shortest remaining cooldown + how long to wait.
	var soonest *Proxy
	var wait time.Duration
	for _, p := range pl.proxies {
		p.mu.Lock()
		var rem time.Duration
		if now.Before(p.cooldownAt) {
			rem = p.cooldownAt.Sub(now)
		}
		p.mu.Unlock()
		if soonest == nil || rem < wait {
			soonest = p
			wait = rem
		}
	}
	return soonest, wait, errAllProxiesCooling
}

var errAllProxiesCooling = errors.New("all proxies cooling down")

func (p *Proxy) lastUsedLocked() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastUsed
}

func (p *Proxy) cooldownRemainingLocked(now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if now.Before(p.cooldownAt) {
		return p.cooldownAt.Sub(now)
	}
	return 0
}

// TransportFor builds an *http.Transport for the given proxy (nil = direct).
func TransportFor(p *Proxy, poolSize int) (*http.Transport, error) {
	if poolSize <= 0 {
		poolSize = 4
	}
	tr := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          poolSize * 4,
		MaxIdleConnsPerHost:   poolSize,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
	}
	if p == nil {
		tr.Proxy = http.ProxyFromEnvironment
		return tr, nil
	}

	u := *p.URL
	switch p.Scheme() {
	case SchemeHTTP, SchemeHTTPS:
		tr.Proxy = http.ProxyURL(&u)
	case SchemeSOCKS5:
		// Go's stdlib understands socks5:// via http.ProxyURL only for
		// HTTP proxies; for SOCKS5 we supply a custom DialContext.
		dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		host := u.Host
		tr.Proxy = nil
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			// socks5 dialer via golang.org/x/net/proxy would be needed
			// for full auth; the stdlib doesn't ship one. We implement
			// a minimal SOCKS5 handshake inline below.
			return dialSOCKS5(ctx, dialer, host, u.User, network, addr)
		}
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q", u.Scheme)
	}
	return tr, nil
}

// --- minimal SOCKS5 (no-auth + user/pass) dialer ---
//
// This avoids pulling in golang.org/x/net/proxy. Only CONNECT is supported.

func dialSOCKS5(ctx context.Context, d *net.Dialer, proxyHost string, user *url.Userinfo, network, target string) (net.Conn, error) {
	conn, err := d.DialContext(ctx, "tcp", proxyHost)
	if err != nil {
		return nil, err
	}
	// Set deadline for handshake.
	if dl, ok := ctx.Deadline(); ok {
		conn.SetDeadline(dl)
	} else {
		conn.SetDeadline(time.Now().Add(10 * time.Second))
	}

	// Greeting: VER=5, methods.
	methods := []byte{0x00} // no auth
	if user != nil {
		methods = append(methods, 0x02) // user/pass
	}
	greet := append([]byte{0x05, byte(len(methods))}, methods...)
	if _, err := conn.Write(greet); err != nil {
		conn.Close()
		return nil, err
	}
	resp := make([]byte, 2)
	if _, err := readFull(conn, resp); err != nil {
		conn.Close()
		return nil, err
	}
	if resp[0] != 0x05 {
		conn.Close()
		return nil, fmt.Errorf("socks5: bad version %d", resp[0])
	}
	switch resp[1] {
	case 0x00:
		// no auth
	case 0x02:
		if user == nil {
			conn.Close()
			return nil, errors.New("socks5: server requires auth")
		}
		pass, _ := user.Password()
		u := []byte(user.Username())
		p := []byte(pass)
		if len(u) > 255 || len(p) > 255 {
			conn.Close()
			return nil, errors.New("socks5: credentials too long")
		}
		buf := []byte{0x01, byte(len(u))}
		buf = append(buf, u...)
		buf = append(buf, byte(len(p)))
		buf = append(buf, p...)
		if _, err := conn.Write(buf); err != nil {
			conn.Close()
			return nil, err
		}
		ar := make([]byte, 2)
		if _, err := readFull(conn, ar); err != nil {
			conn.Close()
			return nil, err
		}
		if ar[1] != 0x00 {
			conn.Close()
			return nil, errors.New("socks5: auth failed")
		}
	default:
		conn.Close()
		return nil, fmt.Errorf("socks5: no acceptable method (%d)", resp[1])
	}

	// CONNECT request.
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		conn.Close()
		return nil, err
	}
	port, err := net.LookupPort("tcp", portStr)
	if err != nil {
		conn.Close()
		return nil, err
	}
	req := []byte{0x05, 0x01, 0x00}
	if ip := net.ParseIP(host); ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			req = append(req, 0x01)
			req = append(req, ip4...)
		} else {
			req = append(req, 0x04)
			req = append(req, ip.To16()...)
		}
	} else {
		if len(host) > 255 {
			conn.Close()
			return nil, errors.New("socks5: hostname too long")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, []byte(host)...)
	}
	req = append(req, byte(port>>8), byte(port))
	if _, err := conn.Write(req); err != nil {
		conn.Close()
		return nil, err
	}
	// Reply: VER REP RSV ATYP BND.ADDR BND.PORT
	hdr := make([]byte, 4)
	if _, err := readFull(conn, hdr); err != nil {
		conn.Close()
		return nil, err
	}
	if hdr[1] != 0x00 {
		conn.Close()
		return nil, fmt.Errorf("socks5: connect failed (%d)", hdr[1])
	}
	var addrLen int
	switch hdr[3] {
	case 0x01:
		addrLen = 4
	case 0x04:
		addrLen = 16
	case 0x03:
		lb := make([]byte, 1)
		if _, err := readFull(conn, lb); err != nil {
			conn.Close()
			return nil, err
		}
		addrLen = int(lb[0])
	default:
		conn.Close()
		return nil, fmt.Errorf("socks5: bad atyp %d", hdr[3])
	}
	drain := make([]byte, addrLen+2)
	if _, err := readFull(conn, drain); err != nil {
		conn.Close()
		return nil, err
	}
	conn.SetDeadline(time.Time{})
	return conn, nil
}

func readFull(c net.Conn, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := c.Read(b[n:])
		if err != nil {
			return n, err
		}
		n += m
	}
	return n, nil
}
