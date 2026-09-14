package service

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/cluster"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/utils"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

// reqMWContext: prevent new requests from entering when stopping the service, before http server is shutdown.
// reqMWCancel: called by function service.StopAllQueryReq when the service is stopping.
var reqMWContext, reqMWCancel = context.WithCancel(context.Background())

func reqIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())

		reqInfo := &utils.ReqInfo{}
		u := uuid.New()
		reqInfo.Id = u.String()
		reqInfo.Start = time.Now()
		reqInfo.Cancel = cancel

		reqInfoData.mux.Lock()
		select {
		case <-reqMWContext.Done():
			http.Error(w, "service has been closed", http.StatusServiceUnavailable)
			reqInfoData.mux.Unlock()
			return
		default:
		}
		reqInfoData.Data[reqInfo.Id] = reqInfo
		reqInfoData.mux.Unlock()

		r = r.WithContext(context.WithValue(ctx, utils.ReqIDKey, reqInfo))
		next.ServeHTTP(w, r)

		// Calling the CancelFunc cancels the child and its children,
		// removes the parent's reference to the child
		reqInfo.Cancel()

		reqInfoData.mux.Lock()
		delete(reqInfoData.Data, reqInfo.Id)
		reqInfoData.mux.Unlock()
	})
}

func setHeaderMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		next.ServeHTTP(w, r)
	})
}

// accessCount
// record how many requests we've process in current minute,
// it will be reset 0 every minute.
var accessCount int64

func qpmMdInit() {
	go func() {
		defer func() {
			if err := recover(); err != nil {
				log.Errorf("qpm reset goroutine crashed: %v\n%s", err, debug.Stack())
			}
		}()

		ticker := time.NewTicker(1 * time.Minute)
		for range ticker.C {
			atomic.StoreInt64(&accessCount, 0)
		}
	}()
}

func qpmLimitMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := atomic.LoadInt64(&accessCount)
		if cur >= option.General.QueryPerMinuteLimit {
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		atomic.AddInt64(&accessCount, 1)
		next.ServeHTTP(w, r)
	})
}

func checkClusterMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !option.Cluster.Enable {
			next.ServeHTTP(w, r)
			return
		}
		if r.Header.Get("X-Cluster-API") == "read-only" {
			next.ServeHTTP(w, r)
			return
		}
		baseID := mux.Vars(r)["dtable-uuid"]
		if baseID == "" {
			next.ServeHTTP(w, r)
			return
		}
		if cluster.BaseAssigned(baseID) {
			next.ServeHTTP(w, r)
			return
		}
		log.Errorf("base not assigned: %v", baseID)
		w.WriteHeader(http.StatusServiceUnavailable)
		w.Write([]byte(`{"error_message":"base not assigned"}`))
	})
}

func resolveBaseNameMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		baseIDOrName := mux.Vars(r)["dtable-uuid"]
		if baseIDOrName == "" {
			next.ServeHTTP(w, r)
			return
		}

		// It is already a valid UUID
		if uuid.Validate(baseIDOrName) == nil {
			next.ServeHTTP(w, r)
			return
		}

		baseName, err := url.PathUnescape(baseIDOrName)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(`{"error_message":"invalid base name"}`))
			return
		}

		// Resolve base name to base ID
		baseID, err := metabase.GetBaseIDByName(r.Context(), baseName)
		if err != nil {
			if errors.Is(err, metabase.ErrBaseNameNotFound) {
				w.WriteHeader(http.StatusNotFound)
				w.Write([]byte(`{"error_message":"base not found"}`))
				return
			}
			log.Errorf("failed to get base id by name %s: %v", baseName, err)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error_message":"internal server error"}`))
			return
		}

		mux.Vars(r)["dtable-uuid"] = baseID
		next.ServeHTTP(w, r)
	})
}
