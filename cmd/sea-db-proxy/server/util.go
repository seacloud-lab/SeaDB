package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"runtime/debug"
	"sync"
	"time"

	"github.com/haiwen/goutils/clusterkit"
	log "github.com/sirupsen/logrus"
)

var (
	managerProxy *httputil.ReverseProxy

	members struct {
		mutex   sync.Mutex
		proxies map[int]*httputil.ReverseProxy
		urls    map[int]string
	}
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

func getAnyMemberProxy() (int, *httputil.ReverseProxy, error) {
	members.mutex.Lock()
	defer members.mutex.Unlock()

	for id, proxy := range members.proxies {
		return id, proxy, nil
	}
	return 0, nil, fmt.Errorf("no member proxy")
}

func syncClusterNodes() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("syncClusterNodes crashed: %v\n%v", err, debug.Stack())
		}
		closer.Done()
	}()

	for {
		err := watchClusterNodes()
		if err != nil {
			log.Errorf("failed to watch cluster nodes: %v", err)
		}

		select {
		case <-closer.HasBeenClosed():
			return
		case <-time.After(time.Second * 15):
			continue
		}
	}
}

func watchClusterNodes() error {
	rev, err := updateMembers()
	if err != nil {
		return err
	}
	it := clusterkit.WatchClusterNodes(closer.Ctx(), rev)
	for range it.Range() {
		_, err = updateMembers()
		if err != nil {
			return err
		}
	}
	return it.Error()
}

func updateMembers() (int64, error) {
	nodes, rev, err := clusterkit.GetClusterNodes(closer.Ctx())
	if err != nil {
		return 0, fmt.Errorf("failed to get cluster nodes: %w", err)
	}

	members.mutex.Lock()
	defer members.mutex.Unlock()
	members.proxies = make(map[int]*httputil.ReverseProxy)
	members.urls = make(map[int]string)
	for _, node := range nodes.Nodes {
		uri, err := url.Parse(node.URL)
		if err != nil {
			return 0, fmt.Errorf("failed to parse node url %v: %w", node.URL, err)
		}
		proxy := httputil.NewSingleHostReverseProxy(uri)
		proxy.ErrorHandler = proxyErrorHandler
		members.proxies[node.ID] = proxy
		members.urls[node.ID] = node.URL
	}
	return rev, nil
}

func proxyErrorHandler(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}

	log.Errorf("http proxy error: %v", err)
	w.WriteHeader(http.StatusBadGateway)
}

type ResponseWriter struct {
	w    http.ResponseWriter
	code int
}

func newReponseWriter(w http.ResponseWriter) *ResponseWriter {
	return &ResponseWriter{w: w}
}

func (w *ResponseWriter) Header() http.Header {
	return w.w.Header()
}

func (w *ResponseWriter) Write(data []byte) (int, error) {
	return w.w.Write(data)
}

func (w *ResponseWriter) WriteHeader(code int) {
	w.w.WriteHeader(code)
	w.code = code
}

func (w *ResponseWriter) StatusCode() int {
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

func parseJSON[T any](r *http.Request) (T, *appError) {
	var req T
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return req, &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	if len(data) == 0 {
		return req, nil
	}
	decoder := json.NewDecoder(bytes.NewBuffer(data))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&req)
	if err != nil {
		return req, &appError{
			Code:    http.StatusBadRequest,
			Message: fmt.Sprintf("failed to parse request: %v", err.Error()),
		}
	}
	return req, nil
}
