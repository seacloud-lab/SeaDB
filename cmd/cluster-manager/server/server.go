package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	_ "net/http/pprof"

	"github.com/seafileltd/sea-db/cmd/cluster-manager/config"

	log "github.com/sirupsen/logrus"
)

var (
	server *http.Server = new(http.Server)
)

func Start() error {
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

	route("GET /cluster/nodes", listClusterNodes)
	route("POST /cluster/nodes", createClusterNodes)
	route("PUT /cluster/nodes", updateClusterNodes)
	route("DELETE /cluster/nodes", deleleClusterNodes)
}

func defaultAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNotFound)
}

func route[T any](pattern string, api func(*APIContext, T) error) {
	http.Handle(pattern, APIHandler[T]{api: api})
}
