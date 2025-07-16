package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	urlpkg "net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seafileltd/dtable-db/cmd"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

var (
	accessLog = log.New()
	slowLog   = log.New()
)

func newServer(host string, port int) *http.Server {
	server := http.Server{
		Addr:    net.JoinHostPort(host, strconv.Itoa(port)),
		Handler: newHanlder(),
	}
	return &server
}

func newHanlder() *mux.Router {
	requestHandler := cmd.NewRequestHandler(conf.DbConfig.ClusterMode, conf.DbConfig.url, "")

	r := mux.NewRouter()

	// ------api-gateway API
	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows/{row_id}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/add-archived-rows{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("PUT").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/query-links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/cancel-auto-link-task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("PUT").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/sql{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/auto-links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/auto-link-task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/archive-view{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/archive-view/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/unarchive{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/unarchive/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("PUT").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/row-count{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/fix-table-index{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/fix-table-index-task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("GET").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/db-operations{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("PUT").Path(`/dtable-db/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/restore-operation/{op-id}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	// -----api-gateway API end.

	// Paths from dtable-db
	r.Methods("GET").Path(`/dtable-db/api/v1/import/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/import/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/send/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/send/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/query/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/insert-rows/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("PUT").Path(`/dtable-db/api/v1/update-rows/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v1/delete-rows/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/linked-records/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/auto-links/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/links{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/rules/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/reload{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("GET").Path(`/dtable-db/api/v1/backups{stash:\/?}`).Handler(appHandler(listBackedUpBasesProxy))
	r.Methods("GET").Path(`/dtable-db/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/restore/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/{version:[\d]+}{stash:\/?}`).Handler(appHandler(restoreBackupProxy))
	r.Methods("GET").Path(`/dtable-db/api/v1/restore/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v1/backup-all{stash:\/?}`).Handler(appHandler(backupAllProxy))
	r.Methods("POST").Path(`/dtable-db/api/v1/restore-all{stash:\/?}`).Handler(appHandler(restoreAllProxy))

	r.Methods("GET").Path(`/dtable-db/api/v1/stats{stash:\/?}`).Handler(appHandler(statsProxy))
	r.Methods("GET").Path(`/dtable-db/api/v1/bases{stash:\/?}`).Handler(appHandler(basesProxy))
	r.Methods("POST").Path(`/dtable-db/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/base-info/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/metadata/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToReadOnlyDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Methods("POST").Path(`/dtable-db/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("DELETE").Path(`/dtable-db/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/tasks{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/flatten/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/flatten/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("POST").Path(`/dtable-db/api/v1/gc/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))
	r.Methods("GET").Path(`/dtable-db/api/v1/gc/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(appHandler(requestHandler.InnerProxyToDtableDB))

	r.Path(`/ping{stash:\/?}`).Handler(appHandler(cmd.PingCB))

	// Paths from db-cluster-manager
	r.Methods("GET").Path(`/dtable-db/api/v1/cluster/info{stash:\/?}`).Handler(appHandler(clusterManagerProxy))
	r.Methods("POST").Path(`/dtable-db/api/v1/cluster/data-groups{stash:\/?}`).Handler(appHandler(clusterManagerProxy))

	r.Use(cmd.NewLogMiddleware(conf.General.SlowQueryThreshold, accessLog, slowLog).LoggerMiddleware)

	return r
}

func listBackedUpBasesProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	var clientErr *HttpClientError
	var groupId int
	var host string
	if !conf.DbConfig.ClusterMode {
		host = conf.DbConfig.url.Host
		groupId = 0
	} else {
		group := cmd.GetOneGroup()
		// If the group cache is empty, we return an HTTP 404 response.
		if group == nil {
			return &appError{Message: "no data groups found", Code: http.StatusNotFound}
		}
		groupHost, err := group.GetAddr(false)
		if err != nil {
			return &appError{
				Error:   fmt.Errorf("failed to get data group addr: %w", err),
				Code:    http.StatusInternalServerError,
				Message: "internal server error",
			}
		}
		host = groupHost
		groupId = group.ID
	}

	var x interface{}
	err := fetchHTTP(groupId, http.MethodGet, host, r.URL.Path, r.URL.RawQuery, utils.GetAuthorizationToken(r.Header), &x)
	if errors.As(err, &clientErr) {
		return &appError{Message: clientErr.Msg, Code: clientErr.Code}
	} else if err != nil {
		err := fmt.Errorf("failed to list backed up bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(cmd.EncodeJSON(x))
	return nil
}

func restoreBackupProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	if !r.URL.Query().Has("new-dtable-uuid") {
		msg := "new-dtable-uuid parameter is not specified"
		return &appError{Message: msg, Code: http.StatusBadRequest}
	}

	if !conf.DbConfig.ClusterMode {
		w.Header().Set("X-Data-Group-ID", "dtable-db")
		r.Header.Del("X-Forwarded-For")
		proxies.Get(conf.DbConfig.url, true).ServeHTTP(w, r)
		return nil
	}

	uuid := r.URL.Query().Get("new-dtable-uuid")
	if len(uuid) < 4 {
		err := fmt.Errorf("invalid dtable-uuid: %s", uuid)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	group, err := cmd.GetDataGroup(uuid)
	if err != nil {
		return &appError{Message: err.Error(), Code: http.StatusNotFound}
	}
	w.Header().Set("X-Data-Group-ID", strconv.Itoa(group.ID))

	addr, err := group.GetLeaderAddr(r.Context(), false)
	if err != nil {
		return &appError{
			Error:   fmt.Errorf("failed to get data group leader addr: %w", err),
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}

	host := addr
	url := &urlpkg.URL{Scheme: "http", Host: host}

	r.Header.Del("X-Forwarded-For")
	proxies.Get(url, true).ServeHTTP(w, r)

	return nil
}

type ResponseStatus struct {
	Success bool `json:"success"`
}

func backupAllProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	var clientErr *HttpClientError

	hosts, err := getGroupHosts()
	if err != nil {
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}

	var eg errgroup.Group
	eg.SetLimit(6)
	for id, host := range hosts {
		id, host := id, host
		eg.Go(func() error {
			err := fetchHTTP(id, http.MethodPost, host, r.URL.Path, "", utils.GetAuthorizationToken(r.Header), nil)
			return err
		})
	}
	err = eg.Wait()
	if errors.As(err, &clientErr) {
		return &appError{Message: clientErr.Msg, Code: clientErr.Code}
	} else if err != nil {
		err := fmt.Errorf("failed to backup bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(cmd.EncodeJSON(ResponseStatus{Success: true}))
	return nil
}

func restoreAllProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	var clientErr *HttpClientError
	hosts, err := getGroupHosts()
	if err != nil {
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}
	var eg errgroup.Group
	eg.SetLimit(6)
	for id, host := range hosts {
		id, host := id, host
		eg.Go(func() error {
			err := fetchHTTP(id, http.MethodPost, host, r.URL.Path, "", utils.GetAuthorizationToken(r.Header), nil)
			return err
		})
	}
	err = eg.Wait()
	if errors.As(err, &clientErr) {
		return &appError{Message: clientErr.Msg, Code: clientErr.Code}
	} else if err != nil {
		err := fmt.Errorf("failed to restore bases: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(cmd.EncodeJSON(ResponseStatus{Success: true}))
	return nil
}

func getGroupHosts() (map[int]string, error) {
	if !conf.DbConfig.ClusterMode {
		return map[int]string{
			0: conf.DbConfig.url.Host,
		}, nil
	}
	return cmd.GetGroupHosts()
}

type DBStats struct {
	BasesCount  int     `json:"number_of_bases"`
	StorageSize float64 `json:"total_storage"`
	RowsCount   float64 `json:"total_rows"`
}

// statsProxy serves the /api/v1/stats endpoint. It mixes the results of all
// data groups.
func statsProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	var (
		mutex     sync.Mutex
		dbStats   DBStats
		clientErr *HttpClientError
	)
	hosts, err := getGroupHosts()
	if err != nil {
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}
	var eg errgroup.Group
	eg.SetLimit(6)
	for id, host := range hosts {
		id, host := id, host
		eg.Go(func() error {
			var stats DBStats
			err := fetchHTTP(id, http.MethodGet, host, r.URL.Path, "", utils.GetAuthorizationToken(r.Header), &stats)
			if err != nil {
				return err
			}

			mutex.Lock()
			dbStats.BasesCount += stats.BasesCount
			dbStats.StorageSize += stats.StorageSize
			dbStats.RowsCount += stats.RowsCount
			mutex.Unlock()

			return nil
		})
	}
	err = eg.Wait()
	if errors.As(err, &clientErr) {
		return &appError{Message: clientErr.Msg, Code: clientErr.Code}
	} else if err != nil {
		err := fmt.Errorf("failed to get stats: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(cmd.EncodeJSON(dbStats))
	return nil
}

type BasesStats struct {
	Stats []*BaseStats `json:"bases"`
}

type BaseStats struct {
	ID      string        `json:"id"`
	Tables  []*TableStats `json:"tables,omitempty"`
	Storage float64       `json:"storage"`
	Rows    float64       `json:"rows"`
}

type TableStats struct {
	ID   string  `json:"id"`
	Name string  `json:"name"`
	Rows float64 `json:"rows"`
}

// basesProxy serves the /api/v1/bases endpoint. It gathers the results from
// all data groups and returns accordingly. To do so, it strips the offset
// query param and increases the limit query param, to ensure that all needed
// data are fetched. Then, it resorts the results and applies the limits and
// offsets.
func basesProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	var (
		order  string
		ascend int
		offset int
		limit  int = 10

		mutex     sync.Mutex
		baseStats []*BaseStats
		clientErr *HttpClientError
	)

	query := r.URL.Query()
	if query.Has("order-by") {
		order = query.Get("order-by")
	}
	if query.Has("asc") {
		fmt.Sscanf(query.Get("asc"), "%d", &ascend)
	}
	if query.Has("offset") {
		fmt.Sscanf(query.Get("offset"), "%d", &offset)
	}
	if query.Has("limit") {
		fmt.Sscanf(query.Get("limit"), "%d", &limit)
	}

	query.Del("offset")
	query.Set("limit", strconv.Itoa(offset+limit))

	hosts, err := getGroupHosts()
	if err != nil {
		return &appError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
		}
	}

	var eg errgroup.Group
	eg.SetLimit(6)
	for id, host := range hosts {
		id, host := id, host
		eg.Go(func() error {
			var stats BasesStats
			err := fetchHTTP(id, http.MethodGet, host, r.URL.Path, query.Encode(), utils.GetAuthorizationToken(r.Header), &stats)
			if err != nil {
				return err
			}

			mutex.Lock()
			baseStats = append(baseStats, stats.Stats...)
			mutex.Unlock()

			return nil
		})
	}
	err = eg.Wait()
	if errors.As(err, &clientErr) {
		return &appError{Message: clientErr.Msg, Code: clientErr.Code}
	} else if err != nil {
		err := fmt.Errorf("failed to get bases stats: %v", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	switch order {
	case "rows":
		sort.Slice(baseStats, func(i, j int) bool {
			if ascend > 0 {
				return baseStats[i].Rows < baseStats[j].Rows
			} else {
				return baseStats[i].Rows > baseStats[j].Rows
			}
		})
	case "storage":
		sort.Slice(baseStats, func(i, j int) bool {
			if ascend > 0 {
				return baseStats[i].Storage < baseStats[j].Storage
			} else {
				return baseStats[i].Storage > baseStats[j].Storage
			}
		})
	}

	if len(baseStats) > offset {
		baseStats = baseStats[offset:]
	} else {
		baseStats = nil
	}
	if len(baseStats) > limit {
		baseStats = baseStats[:limit]
	}

	w.Header().Set("Content-Type", "application/json")
	w.Write(cmd.EncodeJSON(BasesStats{Stats: baseStats}))
	return nil
}

func fetchHTTP(id int, method, host, path, query, token string, x interface{}) error {
	url := &urlpkg.URL{
		Scheme:   "http",
		Host:     host,
		Path:     path,
		RawQuery: query,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url.String(), nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Add("Authorization", "Token "+token)
	rsp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return fmt.Errorf("failed to send request to data group %d: %w", id, err)
	}
	defer rsp.Body.Close()

	if rsp.StatusCode/100 == 4 {
		body, _ := io.ReadAll(rsp.Body)
		return newHttpClientError(string(body), rsp.StatusCode)
	} else if rsp.StatusCode != http.StatusOK {
		return fmt.Errorf("failed to get response from data group %d: %s", id, rsp.Status)
	}
	body, err := io.ReadAll(rsp.Body)
	if err != nil {
		return fmt.Errorf("failed to read response body from data group %d: %w", id, err)
	}
	err = json.Unmarshal(body, x)
	if err != nil {
		return fmt.Errorf("failed to unmarshal response body from data group %d: %w", id, err)
	}

	return nil
}

// clusterManagerProxy is a handler that proxies requests to the cluster
// manager.
func clusterManagerProxy(w http.ResponseWriter, r *http.Request) *appError {
	r.URL.Path = strings.ReplaceAll(r.URL.Path, "/dtable-db/", "/")

	url := conf.DbConfig.clusterManagerUrl
	if url == nil {
		err := fmt.Errorf("cluster manager url is not config")
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}

	r.Header.Del("X-Forwarded-For")
	proxies.Get(url, false).ServeHTTP(w, r)

	return nil
}
