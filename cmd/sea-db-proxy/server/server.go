package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/config"

	"github.com/dgraph-io/ristretto/z"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

var (
	closer *z.Closer    = z.NewCloser(0)
	server *http.Server = new(http.Server)
	router *mux.Router  = mux.NewRouter()
)

func Start() error {
	managerProxy = httputil.NewSingleHostReverseProxy(config.Var.ClusterManagerUrl)
	managerProxy.ErrorHandler = proxyErrorHandler

	members.proxies = make(map[int]*httputil.ReverseProxy)
	closer.AddRunning(1)
	go syncClusterNodes()

	server.Handler = http.HandlerFunc(stripSlash)
	router.Use(outputLog)
	router.Use(recoverErr)
	DrawRouters()

	addr := net.JoinHostPort(config.Env.Host, config.Env.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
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
	// = API for Cluster Manager

	route("GET /api/cluster/nodes", managerAPI)
	route("POST /api/cluster/nodes", managerAPI)
	route("PUT /api/cluster/nodes", managerAPI)
	route("DELETE /api/cluster/nodes", managerAPI)

	// = API for SeaDB

	route("GET /ping", pingAPI)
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

	// route("POST /api/v1/metabase")
	route("GET /api/v1/stats", memberReadAPI)
	route("GET /api/v1/bases", memberReadAPI)
	route("POST /api/v1/{base_id}/base", memberWriteAPI)
	route("GET /api/v1/{base_id}/base-info", memberWriteAPI)
	route("GET /api/v1/{base_id}/metadata", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/base", memberWriteAPI)
	route("POST /api/v1/{base_id}/tables", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/tables", memberWriteAPI)
	route("PUT /api/v1/{base_id}/tables", memberWriteAPI)
	route("POST /api/v1/{base_id}/automation-rules", memberWriteAPI)
	route("GET /api/v1/{base_id}/automation-rules", memberWriteAPI)
	route("PUT /api/v1/{base_id}/automation-rules", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/automation-rules", memberWriteAPI)
	route("POST /api/v1/{base_id}/tables/update-row-count", memberWriteAPI)
	route("POST /api/v1/{base_id}/columns", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/columns", memberWriteAPI)
	route("PUT /api/v1/{base_id}/columns", memberWriteAPI)
	route("POST /api/v1/{base_id}/column-options", memberWriteAPI)
	route("DELETE /api/v1/{base_id}/column-options", memberWriteAPI)
	route("GET /api/v1/{base_id}/column-options/task", memberWriteAPI)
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
		router.ServeHTTP(w, req)
	} else {
		router.ServeHTTP(w, r)
	}
}

func route(pattern string, handler appHandler) {
	items := strings.Split(pattern, " ")
	router.Methods(items[0]).Path(items[1]).Handler(handler)
}
