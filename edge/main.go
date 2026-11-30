package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

type release struct {
	Host string `json:"host"`
}

type routingFile struct {
	Active   string             `json:"active"`
	Releases map[string]release `json:"releases"`
}

type routeTable struct {
	active  string
	targets map[string]map[string]*httputil.ReverseProxy
}

type edge struct {
	file  string
	mu    sync.Mutex
	last  os.FileInfo
	table *routeTable
}

var ports = map[string]string{"lan": "7477", "tailnet": "7480", "away": "7478"}

func (e *edge) routes() *routeTable {
	e.mu.Lock()
	defer e.mu.Unlock()

	file, err := os.Open(e.file)
	if err != nil {
		return e.table
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || e.last != nil && os.SameFile(info, e.last) && info.ModTime() == e.last.ModTime() {
		return e.table
	}

	var config routingFile
	if err := json.NewDecoder(file).Decode(&config); err != nil {
		log.Print("could not read routing table")
		return e.table
	}
	table := &routeTable{active: config.Active, targets: make(map[string]map[string]*httputil.ReverseProxy)}
	for id, release := range config.Releases {
		if !safeRelease(id) || release.Host == "" || strings.ContainsAny(release.Host, ":/ \\@") {
			return e.table
		}
		byPort := make(map[string]*httputil.ReverseProxy)
		for network, port := range ports {
			target := &url.URL{Scheme: "http", Host: net.JoinHostPort(release.Host, port)}
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.Transport = upstreamTransport
			proxy.FlushInterval = -1
			proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
				http.Error(w, "Playback upstream unavailable", http.StatusBadGateway)
			}
			byPort[network] = proxy
		}
		table.targets[id] = byPort
	}
	if table.targets[config.Active] == nil || table.targets["legacy"] == nil {
		return e.table
	}
	e.last = info
	e.table = table
	return table
}

var upstreamTransport = &http.Transport{
	DisableCompression:  true,
	DialContext:         (&net.Dialer{Timeout: 4 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	MaxIdleConns:        128,
	MaxIdleConnsPerHost: 16,
	IdleConnTimeout:     60 * time.Second,
}

func safeRelease(value string) bool {
	if len(value) == 0 || len(value) > 48 {
		return false
	}
	for _, ch := range value {
		if !(ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9') {
			return false
		}
	}
	return true
}

func (e *edge) request(network string, w http.ResponseWriter, r *http.Request) {
	table := e.routes()
	if table == nil {
		http.Error(w, "Playback routing unavailable", http.StatusServiceUnavailable)
		return
	}
	parts := strings.Split(r.URL.EscapedPath(), "/")
	routeIndex := 1
	if network == "away" {
		routeIndex++
	}
	target := table.active
	if len(parts) > routeIndex {
		switch parts[routeIndex] {
		case "play", "cache", "relay", "vod", "live", "subtitles":
			target = "legacy"
			if len(parts) > routeIndex+1 {
				key := parts[routeIndex+1]
				if id, original, tagged := strings.Cut(key, "~"); tagged {
					if !safeRelease(id) || original == "" || table.targets[id] == nil {
						http.NotFound(w, r)
						return
					}
					target = id
					parts[routeIndex+1] = original
					path := strings.Join(parts, "/")
					decoded, err := url.PathUnescape(path)
					if err != nil {
						http.Error(w, "Invalid playback path", http.StatusBadRequest)
						return
					}
					r = r.Clone(r.Context())
					r.URL.Path, r.URL.RawPath = decoded, path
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

func run() error {
	e := &edge{file: os.Getenv("VIDEOS_ROUTE_FILE")}
	if e.routes() == nil {
		return errors.New("invalid initial routing table")
	}
	var servers []*http.Server
	var listeners []net.Listener
	for network, port := range ports {
		network := network
		listener, err := net.Listen("tcp4", ":"+port)
		if err != nil {
			return err
		}
		listeners = append(listeners, listener)
		servers = append(servers, &http.Server{
			ReadHeaderTimeout: 8 * time.Second,
			IdleTimeout:       90 * time.Second,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				e.request(network, w, r)
			}),
		})
	}
	errs := make(chan error, len(servers))
	for i, server := range servers {
		go func(listener net.Listener) { errs <- server.Serve(listener) }(listeners[i])
	}
	return fmt.Errorf("edge listener stopped: %w", <-errs)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
