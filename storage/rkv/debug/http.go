package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"

	"github.com/dgraph-io/badger/v3"
	"github.com/gorilla/mux"
	"github.com/pingcap/failpoint"

	"github.com/seafileltd/dtable-db/cluster/replica"
	log "github.com/sirupsen/logrus"
)

// createHttpServer returns a server that provide a web API for Write or Read RAFT Nodes data.
func createHttpServer(addr string, port int) *http.Server {
	server := http.Server{
		Addr:    net.JoinHostPort(addr, strconv.Itoa(port)),
		Handler: NewHTTPRouter(),
	}
	return &server
}

type apiHandler func(http.ResponseWriter, *http.Request) *apiError

type apiError struct {
	Error   error
	Message string
	Code    int
}

// this is a web api used for Read or Write data from RAFT Group.
func (fn apiHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {

	err := fn(w, r)
	if err == nil {
		return
	}

	if errors.Is(err.Error, context.Canceled) {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error_message":"request canceled"}`))
		return
	}

	if err.Code/100 == 5 {
		log.Errorf("%v %v: %v", r.Method, r.URL.Path, err.Error.Error())
	}

	w.WriteHeader(err.Code)

	errMsg := err.Message

	if !json.Valid([]byte(err.Message)) {
		errMsg = fmt.Sprintf("{\"error_message\":%q}", err.Message)
	}

	_, _ = fmt.Fprintln(w, errMsg)
}

func txnSet(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	key := q.Get("key")
	val := q.Get("val")

	txn, err := db.NewTransaction(false)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	defer txn.Discard()

	err = txn.Set([]byte(key), []byte(val))
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	err = txn.Commit()
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	return nil
}

func txnDel(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	key := q.Get("key")

	txn, err := db.NewTransaction(false)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	defer txn.Discard()

	err = txn.Delete([]byte(key))
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	err = txn.Commit()
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	return nil
}

func txnGet(w http.ResponseWriter, r *http.Request) *apiError {

	q := r.URL.Query()
	key := q.Get("key")

	txn, err := db.NewTransaction(true)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	defer txn.Discard()

	item, err := txn.Get([]byte(key))
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	val, err := item.ValueCopy(nil)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	_, _ = w.Write(val)
	return nil
}

type failPointRequest struct {
	Name   string `json:"name"`
	Enable bool   `json:"enable"`
	Expr   string `json:"expr"`
}

func setFailpoint(w http.ResponseWriter, r *http.Request) *apiError {
	buffer, _ := io.ReadAll(r.Body)

	var failpoints []failPointRequest

	json.Unmarshal(buffer, &failpoints)

	for _, point := range failpoints {
		if point.Enable {
			failpoint.Enable(point.Name, point.Expr)
		} else {
			failpoint.Disable(point.Name)
		}
	}

	return nil
}

func getLeader(w http.ResponseWriter, r *http.Request) *apiError {
	leader := replica.GetLeader()

	res := make(map[string]int)
	res["id"] = int(leader)
	buffer, _ := json.Marshal(res)
	w.Write(buffer)

	return nil
}

func getKeys(w http.ResponseWriter, r *http.Request) *apiError {
	buffer, _ := io.ReadAll(r.Body)
	var keys []string
	_ = json.Unmarshal(buffer, &keys)

	txn, err := db.NewTransaction(true)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	defer txn.Discard()

	res := make(map[string]string, 0)
	for _, key := range keys {
		item, err := txn.Get([]byte(key))
		if err == badger.ErrKeyNotFound {
			continue
		}
		if err != nil {
			return &apiError{
				Error:   err,
				Code:    http.StatusInternalServerError,
				Message: err.Error(),
			}
		}

		val, err := item.ValueCopy(nil)
		if err != nil {
			return &apiError{
				Error:   err,
				Code:    http.StatusInternalServerError,
				Message: err.Error(),
			}
		}
		res[key] = string(val)
	}

	resBuffer, _ := json.Marshal(res)

	w.Write(resBuffer)

	return nil
}

func setKeys(w http.ResponseWriter, r *http.Request) *apiError {
	buffer, _ := io.ReadAll(r.Body)
	var kvs map[string]string

	_ = json.Unmarshal(buffer, &kvs)

	txn, err := db.NewTransaction(false)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	defer txn.Discard()

	for k, v := range kvs {
		err := txn.Set([]byte(k), []byte(v))
		if err != nil {
			return &apiError{
				Error:   err,
				Code:    http.StatusInternalServerError,
				Message: err.Error(),
			}
		}
	}
	err = txn.Commit()
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	return nil
}

func removeNode(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	idStr := q.Get("id")

	id, err := strconv.Atoi(idStr)
	if err != nil {
		return &apiError{
			Message: err.Error(),
			Code:    http.StatusInternalServerError,
			Error:   err,
		}
	}

	replica.ProposeRemoveNode(uint64(id))

	return nil
}

func addNode(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	idStr := q.Get("id")
	id, err := strconv.Atoi(idStr)
	if err != nil {
		return &apiError{
			Message: err.Error(),
			Code:    http.StatusInternalServerError,
			Error:   err,
		}
	}
	addr := q.Get("addr")

	replica.ProposeAddNode(uint64(id), addr)

	return nil
}

type rspItem struct {
	Key string `json:"key"`
	Val string `json:"val"`
}

func txnSort(w http.ResponseWriter, r *http.Request) *apiError {

	q := r.URL.Query()
	order := q.Get("order")
	prefix := q.Get("prefix")
	reverse := false
	if order == "desc" {
		reverse = true
	}

	txn, err := db.NewTransaction(true)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	defer txn.Discard()

	opt := badger.DefaultIteratorOptions
	if reverse {
		opt.Reverse = true
	}
	it := txn.NewIterator(opt)
	defer it.Close()
	var items []*rspItem
	for it.Seek([]byte(prefix)); it.Valid(); it.Next() {
		item := it.Item()
		val, err := item.ValueCopy(nil)
		if err != nil {
			log.Errorf("failed to copy value: %v", err)
			continue
		}
		items = append(items, &rspItem{string(item.Key()), string(val)})
	}

	msg, _ := json.Marshal(items)
	_, _ = w.Write(msg)
	return nil
}

type statusRes struct {
	Id       uint64 `json:"id"`
	Group    uint32 `json:"group"`
	IsLeader bool   `json:"is_leader"`
}

func statusCB(w http.ResponseWriter, r *http.Request) *apiError {
	node := replica.GetRaftNode()
	var res = statusRes{
		Id:       node.ID,
		Group:    node.GroupId,
		IsLeader: node.AmLeader(),
	}
	buf, _ := json.Marshal(res)
	_, _ = w.Write(buf)

	return nil
}

func NewHTTPRouter() *mux.Router {
	r := mux.NewRouter()
	r.Methods("PUT").Path("/api/txn/set").Queries("key", "", "val", "").Handler(apiHandler(txnSet))
	r.Methods("DELETE").Path("/api/txn/del").Queries("key", "").Handler(apiHandler(txnDel))
	r.Methods("GET").Path("/api/txn/get").Queries("key", "").Handler(apiHandler(txnGet))
	r.Methods("GET").Path("/api/txn/sort").Queries("order", "").Handler(apiHandler(txnSort))
	r.Methods("GET").Path("/api/node/status").Handler(apiHandler(statusCB))

	r.Methods("PUT").Path("/api/txn/failpoint").Handler(apiHandler(setFailpoint))
	r.Methods("GET").Path("/api/txn/leader").Handler(apiHandler(getLeader))
	r.Methods("POST").Path("/api/txn/get/keys").Handler(apiHandler(getKeys))
	r.Methods("POST").Path("/api/txn/set/keys").Handler(apiHandler(setKeys))

	r.Methods("DELETE").Path("/api/txn/node").Queries("id", "").Handler(apiHandler(removeNode))
	r.Methods("POST").Path("/api/txn/node").Queries("id", "", "addr", "").Handler(apiHandler(addNode))

	subR := r.PathPrefix("/debug/pprof").Subrouter()
	subR.Path(`/`).Handler(http.HandlerFunc(pprof.Index))
	subR.Path(`/cmdline`).Handler(http.HandlerFunc(pprof.Cmdline))
	subR.Path(`/profile`).Handler(http.HandlerFunc(pprof.Profile))
	subR.Path(`/symbol`).Handler(http.HandlerFunc(pprof.Symbol))
	subR.Path(`/trace`).Handler(http.HandlerFunc(pprof.Trace))
	subR.Path(`/allocs`).Handler(pprof.Handler("allocs"))
	subR.Path(`/block`).Handler(pprof.Handler("block"))
	subR.Path(`/goroutine`).Handler(pprof.Handler("goroutine"))
	subR.Path(`/heap`).Handler(pprof.Handler("heap"))
	subR.Path(`/mutex`).Handler(pprof.Handler("mutex"))
	subR.Path(`/threadcreate`).Handler(pprof.Handler("threadcreate"))

	return r
}
