package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type routingFile struct {
	Active   string `json:"active"`
	Releases map[string]struct {
		Host string `json:"host"`
	} `json:"releases"`
}

type routeTable struct {
	active  string
	targets map[string]map[string]*httputil.ReverseProxy
}

type edge struct {
	file  string
	mu    sync.Mutex // serializes refreshes; requests never take it
	last  os.FileInfo
	table atomic.Pointer[routeTable]
}

var (
	ports             = map[string]string{"lan": "7477", "tailnet": "7480", "away": "7478"}
	upstreamTransport = &http.Transport{
		DisableCompression:  true,
		DialContext:         (&net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     60 * time.Second,
	}
)

func safeRelease(v string) bool {
	if len(v) == 0 || len(v) > 48 {
		return false
	}
	for _, ch := range v {
		if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9') {
			return false
		}
	}
	return true
}

// routes returns the current immutable snapshot without touching the filesystem.
func (e *edge) routes() *routeTable {
	return e.table.Load()
}

// refresh reloads the routing file when it changed, keeping the last known good table on any problem.
func (e *edge) refresh() *routeTable {
	e.mu.Lock()
	defer e.mu.Unlock()
	current := e.table.Load()
	file, err := os.Open(e.file)
	if err != nil {
		return current
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || e.last != nil && os.SameFile(info, e.last) && info.ModTime().Equal(e.last.ModTime()) && info.Size() == e.last.Size() {
		return current
	}
	var cfg routingFile
	if err := json.NewDecoder(file).Decode(&cfg); err != nil {
		log.Print("could not read routing table")
		return current
	}
	table := &routeTable{active: cfg.Active, targets: make(map[string]map[string]*httputil.ReverseProxy)}
	for id, rel := range cfg.Releases {
		if !safeRelease(id) || rel.Host == "" || strings.ContainsAny(rel.Host, ":/ \\@") {
			log.Print("routing table rejected: invalid release entry")
			return current
		}
		byPort := make(map[string]*httputil.ReverseProxy, len(ports))
		for netName, port := range ports {
			proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: net.JoinHostPort(rel.Host, port)})
			proxy.Transport = upstreamTransport
			proxy.FlushInterval = -1
			release, netName := id, netName
			proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
				if !errors.Is(err, context.Canceled) {
					log.Printf("proxy error release=%s network=%s method=%s: %v", release, netName, r.Method, err)
				}
				http.Error(w, "Playback upstream unavailable", http.StatusBadGateway)
			}
			byPort[netName] = proxy
		}
		table.targets[id] = byPort
	}
	if table.targets[cfg.Active] == nil || table.targets["legacy"] == nil {
		log.Print("routing table rejected: missing active or legacy release")
		return current
	}
	e.last = info
	e.table.Store(table)
	return table
}

// ambiguousPath rejects paths that different layers could interpret differently.
func ambiguousPath(r *http.Request) bool {
	raw := r.URL.EscapedPath()
	low := strings.ToLower(raw)
	if strings.Contains(raw, "\\") || strings.Contains(raw, "//") || strings.Contains(low, "%2f") || strings.Contains(low, "%5c") || strings.Contains(low, "%00") || strings.Contains(low, "%2e") || strings.Contains(low, "%25") {
		return true
	}
	for _, seg := range strings.Split(r.URL.Path, "/") {
		if seg == "." || seg == ".." || strings.EqualFold(seg, "internal-source") {
			return true
		}
		for _, ch := range seg {
			if ch < 0x20 || ch == 0x7f {
				return true
			}
		}
	}
	return false
}

func (e *edge) watch(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			e.refresh()
		}
	}
}

func (e *edge) request(network string, w http.ResponseWriter, r *http.Request) {
	table := e.routes()
	if table == nil {
		http.Error(w, "Playback routing unavailable", http.StatusServiceUnavailable)
		return
	}
	if ambiguousPath(r) {
		http.NotFound(w, r)
		return
	}
	parts := strings.Split(r.URL.EscapedPath(), "/")
	idx := 1
	if network == "away" {
		idx++
	}
	target := table.active
	if len(parts) > idx {
		switch parts[idx] {
		case "play", "cache", "relay", "vod", "live", "subtitles":
			target = "legacy"
			if len(parts) > idx+1 {
				if id, orig, ok := strings.Cut(parts[idx+1], "~"); ok {
					if !safeRelease(id) || orig == "" || table.targets[id] == nil {
						http.NotFound(w, r)
						return
					}
					target = id
					parts[idx+1] = orig
					raw := strings.Join(parts, "/")
					decoded, err := url.PathUnescape(raw)
					if err != nil {
						http.Error(w, "Invalid playback path", http.StatusBadRequest)
						return
					}
					r = r.Clone(r.Context())
					r.URL.Path, r.URL.RawPath = decoded, raw
				}
			}
		case "internal-source":
			http.NotFound(w, r)
			return
		}
	}
	w.Header().Set("X-Videos-Release", target)
	table.targets[target][network].ServeHTTP(w, r)
}

func main() {
	e := &edge{file: os.Getenv("VIDEOS_ROUTE_FILE")}
	if e.refresh() == nil {
		log.Fatal(errors.New("invalid initial routing table"))
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go e.watch(ctx, time.Second)
	errs := make(chan error, len(ports))
	var servers []*http.Server
	for network, port := range ports {
		network := network
		ln, err := net.Listen("tcp4", ":"+port)
		if err != nil {
			log.Fatal(err)
		}
		srv := &http.Server{
			ReadHeaderTimeout: 8 * time.Second,
			IdleTimeout:       90 * time.Second,
			Handler:           http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { e.request(network, w, r) }),
		}
		go func() { errs <- srv.Serve(ln) }()
		servers = append(servers, srv)
	}
	var failure error
	select {
	case <-ctx.Done():
		log.Print("shutting down")
	case failure = <-errs:
		log.Printf("edge listener stopped: %v", failure)
	}
	stop()
	grace, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range servers {
		if err := srv.Shutdown(grace); err != nil {
			srv.Close()
		}
	}
	upstreamTransport.CloseIdleConnections()
	if failure != nil {
		os.Exit(1)
	}
}
