package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	_ "net/http/pprof"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/config"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	closer *z.Closer    = z.NewCloser(0)
	server *http.Server = new(http.Server)
)

func Start() error {
	if config.Var.ClusterManagerUrl != nil {
		managerProxy = httputil.NewSingleHostReverseProxy(config.Var.ClusterManagerUrl)
		managerProxy.ErrorLog = proxyLogger
	}

	members.proxies = make(map[int]*httputil.ReverseProxy)
	closer.AddRunning(1)
	go watchClusterNodes()

	server.Handler = http.HandlerFunc(stripSlash)
	addr := net.JoinHostPort(config.Env.Host, config.Env.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	DrawRouters()
	go serve(ln)

	return nil
}

func Stop() {
	closer.SignalAndWait()
	server.Shutdown(context.Background())
}

func serve(ln net.Listener) {
	err := server.Serve(ln)
	if err != nil && err != http.ErrServerClosed {
		log.Error(fmt.Errorf("failed to serve http server: %w", err))
	}
}

func DrawRouters() {
	http.HandleFunc("/", defaultAPI)
	// Profiling handlers are automatically registered at the /debug/pprof endpoint.

	// = API for Cluster Manager

	route("GET /cluster/nodes", managerAPI)
	route("POST /cluster/nodes", managerAPI)
	route("PUT /cluster/nodes", managerAPI)
	route("DELETE /cluster/nodes", managerAPI)

	// = API for SeaDB

	route("POST /api/v1/{base_id}/query", queryAPI)
	route("POST /api/v1/{base_id}/rows", memberWriteAPI)
	route("PUT /api/v1/{base_id}/rows", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/rows", memberWriteAPI)
	route("POST /api/v1/query-multi-bases", queryAPI)

	// Txn apis are not proxied.
	// route("POST /api/v1/{base_id}/txn/begin")
	// route("POST /api/v1/{txn_id}/txn/exec")
	// route("POST /api/v1/{txn_id}/txn/commit")
	// route("POST /api/v1/{txn_id}/txn/rollback")

	route("GET /api/v1/stats", memberReadAPI)
	route("GET /api/v1/bases", memberReadAPI)
	route("POST /api/v1/{base_id}/base", memberWriteAPI)
	route("GET /api/v1/{base_id}/base-info", memberWriteAPI)
	route("GET /api/v1/{base_id}/metadata", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/base", memberWriteAPI)
	route("POST /api/v1/{base_id}/tables", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/tables", memberWriteAPI)
	route("PUT /api/v1/{base_id}/tables", memberWriteAPI)
	route("POST /api/v1/{base_id}/tables/update-row-count", memberWriteAPI)
	route("POST /api/v1/{base_id}/columns", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/columns", memberWriteAPI)
	route("PUT /api/v1/{base_id}/columns", memberWriteAPI)
	route("POST /api/v1/{base_id}/column-options", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/column-options", memberWriteAPI)
	route("PUT /api/v1/{base_id}/column-options", memberWriteAPI)

	// Request apis are not proxied.
	// route("GET /api/v1/requests")
	// route("POST /api/v1/stop-requests")

	route("GET /api/v1/{base_id}/index/task", memberWriteAPI)
	route("GET /api/v1/{base_id}/index/tasks", memberWriteAPI)
	route("POST /api/v1/{base_id}/index", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/index", memberWriteAPI)

	// Metric api is not proxied.
	// route("GET /api/v1/metrics")
}

func stripSlash(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && strings.HasSuffix(r.URL.Path, "/") {
		req := r.Clone(r.Context())
		req.URL.Path = strings.TrimRight(r.URL.Path, "/")
		if req.URL.Path == "" {
			req.URL.Path = "/"
		}
		http.DefaultServeMux.ServeHTTP(w, req)
	} else {
		http.DefaultServeMux.ServeHTTP(w, r)
	}
}

func defaultAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNotFound)
}

func route[T any](pattern string, api func(*APIContext, T) error) {
	http.Handle(pattern, APIHandler[T]{api: api})
}
