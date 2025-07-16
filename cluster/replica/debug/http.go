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

	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cluster/replica/raftproto"
	"github.com/seafileltd/dtable-db/storage/kvstore"

	"github.com/gorilla/mux"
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

func setKeyValue(w http.ResponseWriter, r *http.Request) *apiError {

	q := r.URL.Query()
	id := q.Get("id")
	key := q.Get("key")
	ts := q.Get("ts")
	if id == "" || key == "" || ts == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "id, ts and key are required",
		}
	}
	commitTs, err := strconv.ParseUint(ts, 10, 64)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid ts",
		}
	}
	buffer, _ := io.ReadAll(r.Body)

	p := &raftproto.Mutations{
		BaseId: id,
		Mutations: []*raftproto.Mutation{
			{
				Key:        []byte(key),
				Value:      buffer,
				MutateType: raftproto.Mutation_SET,
			},
		},
		CommitTs: commitTs,
	}

	err = replica.Propose(r.Context(), p)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	return nil
}

func delKey(w http.ResponseWriter, r *http.Request) *apiError {

	q := r.URL.Query()
	id := q.Get("id")
	key := q.Get("key")
	ts := q.Get("ts")
	if id == "" || key == "" || ts == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "id, ts and key are required",
		}
	}
	commitTs, err := strconv.ParseUint(ts, 10, 64)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid ts",
		}
	}

	p := &raftproto.Mutations{
		BaseId: id,
		Mutations: []*raftproto.Mutation{
			{
				Key:        []byte(key),
				MutateType: raftproto.Mutation_DEl,
			},
		},
		CommitTs: commitTs,
	}

	err = replica.Propose(r.Context(), p)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}

	return nil
}

func getValue(w http.ResponseWriter, r *http.Request) *apiError {

	q := r.URL.Query()
	id := q.Get("id")
	key := q.Get("key")
	ts := q.Get("ts")
	if id == "" || key == "" || ts == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "id and key are required",
		}
	}
	commitTs, err := strconv.ParseUint(ts, 10, 64)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid ts",
		}
	}
	store, err := kvstore.GetKvStore(id, false, kvstore.RaftBadgerOption)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: fmt.Sprintf("open kv store error: %v", err),
		}
	}
	defer store.Close(false)

	rtx := store.NewReadTxnAt(commitTs)
	defer rtx.Discard()
	item, err := rtx.Get([]byte(key))
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: fmt.Sprintf("read from kv store error: %v", err),
		}
	}

	buff, err := item.ValueCopy(nil)
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: fmt.Sprintf("read from kv store error: %v", err),
		}
	}
	_, _ = w.Write(buff)
	return nil
}

func waitTs(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	id := q.Get("id")
	if id == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "id is required",
		}
	}

	commitTs := q.Get("ts")
	if commitTs == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "ts is required",
		}
	}
	ts, err := strconv.ParseUint(commitTs, 10, 64)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid ts",
		}
	}

	_ = replica.WaitForTsApplied(r.Context(), id, ts)

	return nil
}

func getLatestTs(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	id := q.Get("id")
	if id == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "id is required",
		}
	}

	ts, _ := replica.GetLatestCommitTs(id)

	var res = map[string]interface{}{
		"ts": ts,
	}
	buf, _ := json.Marshal(res)
	_, _ = w.Write(buf)
	return nil
}

func NewHTTPRouter() *mux.Router {
	r := mux.NewRouter()
	r.Methods("PUT").Path("/api/kv/set").Queries("id", "", "key", "", "ts", "").Handler(apiHandler(setKeyValue))
	r.Methods("DELETE").Path("/api/kv/del").Queries("id", "", "key", "", "ts", "").Handler(apiHandler(delKey))
	r.Methods("GET").Path("/api/kv/get").Queries("id", "", "key", "", "ts", "").Handler(apiHandler(getValue))

	r.Methods("POST").Path("/api/kv/node/add").Queries("nodeId", "", "addr", "").Handler(apiHandler(addNode))
	r.Methods("DELETE").Path("/api/kv/node/del").Queries("nodeId", "").Handler(apiHandler(removeNode))

	r.Methods("GET").Path("/api/kv/waitTs").Queries("id", "", "ts", "").Handler(apiHandler(waitTs))
	r.Methods("GET").Path("/api/kv/latestTs").Queries("id", "").Handler(apiHandler(getLatestTs))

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

func addNode(w http.ResponseWriter, r *http.Request) *apiError {
	q := r.URL.Query()
	nodeId := q.Get("nodeId")
	if nodeId == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "nodeId is required",
		}
	}
	id, err := strconv.Atoi(nodeId)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid nodeId",
		}
	}
	addr := q.Get("addr")
	if addr == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "addr is required",
		}
	}

	err = replica.ProposeAddNode(uint64(id), addr)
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
	nodeId := q.Get("nodeId")
	if nodeId == "" {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "nodeId is required",
		}
	}
	id, err := strconv.Atoi(nodeId)
	if err != nil {
		return &apiError{
			Error:   errors.New("bad request"),
			Code:    http.StatusBadRequest,
			Message: "invalid nodeId",
		}
	}
	err = replica.ProposeRemoveNode(uint64(id))
	if err != nil {
		return &apiError{
			Error:   err,
			Code:    http.StatusInternalServerError,
			Message: err.Error(),
		}
	}
	return nil
}
