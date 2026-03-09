package server

import (
	"fmt"
	stdlog "log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"runtime/debug"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cluster/etcd"

	log "github.com/sirupsen/logrus"
)

var (
	managerProxy *httputil.ReverseProxy

	members struct {
		mutex   sync.Mutex
		proxies map[int]*httputil.ReverseProxy
	}

	proxyLogger = stdlog.New(new(LoggerAdapter), "", 0)
)

func getMemberProxy(id int) (*httputil.ReverseProxy, error) {
	members.mutex.Lock()
	defer members.mutex.Unlock()

	proxy, ok := members.proxies[id]
	if !ok {
		return nil, fmt.Errorf("proxy not found for %v", id)
	}

	return proxy, nil
}

func watchClusterNodes() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("watchClusterNodes crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		err := updateMembers()
		if err != nil {
			log.Errorf("failed to update members: %v", err)
		}

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
}

func updateMembers() error {
	for {
		nodes, rev, err := etcd.GetClusterNodes(closer.Ctx())
		if err != nil {
			return fmt.Errorf("failed to get cluster nodes: %w", err)
		}

		members.mutex.Lock()
		members.proxies = make(map[int]*httputil.ReverseProxy)
		for _, node := range nodes.Nodes {
			uri, err := url.Parse(node.URL)
			if err != nil {
				return fmt.Errorf("failed to parse node url %v: %w", node.URL, err)
			}
			proxy := httputil.NewSingleHostReverseProxy(uri)
			proxy.ErrorLog = proxyLogger
			members.proxies[node.ID] = proxy
		}
		members.mutex.Unlock()

		select {
		case <-closer.HasBeenClosed():
			return nil
		case event := <-etcd.WatchClusterNodes(closer.Ctx(), rev):
			if event.Err != nil {
				return fmt.Errorf("failed to watch cluster nodes: %w", event.Err)
			}
		}
	}
}

// LoggerAdapter is an adapter that connects the stdlib logger to the logrus
// logger.
type LoggerAdapter struct{}

func (*LoggerAdapter) Write(data []byte) (int, error) {
	if len(data) > 0 && data[len(data)-1] == '\n' {
		log.Error(string(data[:len(data)-1]))
	} else {
		log.Error(string(data))
	}
	return len(data), nil
}

type ResponseWriter struct {
	ctx *APIContext
}

func newReponseWriter(ctx *APIContext) ResponseWriter {
	return ResponseWriter{ctx: ctx}
}

func (w ResponseWriter) Header() http.Header {
	return w.ctx.internal.w.Header()
}

func (w ResponseWriter) Write(data []byte) (int, error) {
	return w.ctx.internal.w.Write(data)
}

func (w ResponseWriter) WriteHeader(code int) {
	w.ctx.internal.w.WriteHeader(code)
	w.ctx.internal.code = code
}
