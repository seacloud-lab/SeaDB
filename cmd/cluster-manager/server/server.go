package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/seafileltd/sea-db/cmd/cluster-manager/config"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

var (
	server *http.Server = new(http.Server)
	router *mux.Router  = mux.NewRouter()
)

func Start() error {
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
	server.Shutdown(context.Background())
}

func serve(ln net.Listener) {
	err := server.Serve(ln)
	if err != nil && err != http.ErrServerClosed {
		log.Error(fmt.Errorf("failed to serve http server: %w", err))
	}
}

func DrawRouters() {
	route("GET /api/cluster/nodes", listClusterNodes)
	route("POST /api/cluster/nodes", createClusterNodes)
	route("PUT /api/cluster/nodes", updateClusterNodes)
	route("DELETE /api/cluster/nodes", deleleClusterNodes)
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
