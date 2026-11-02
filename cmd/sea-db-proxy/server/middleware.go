package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/logger"
	"github.com/seafileltd/sea-db/utils"

	log "github.com/sirupsen/logrus"
)

type appHandler func(http.ResponseWriter, *http.Request) *appError

type appError = utils.AppError

func (handler appHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	appErr := handler(w, r)
	if appErr == nil {
		return
	}
	var clientErr *ClientError
	if errors.As(appErr.Error, &clientErr) {
		if clientErr.ContentType != "" {
			w.Header().Set("Content-Type", clientErr.ContentType)
		}
		w.WriteHeader(clientErr.StatusCode)
		w.Write(clientErr.Body)
		return
	}

	if appErr.Code/100 == 5 {
		log.Error(appErr.Error)
	}

	w.WriteHeader(appErr.Code)
	data, _ := json.Marshal(struct {
		Error string `json:"error"`
	}{appErr.Message})
	w.Write(data)
}

func outputLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rsp := newReponseWriter(w)

		next.ServeHTTP(rsp, r)

		nodeID := rsp.Header().Get("X-Cluster-Node-ID")
		during := float64(time.Since(start).Milliseconds()) / 1000

		logger.AccessLog.Printf(
			"%q %q %q %d %.3f",
			nodeID,
			r.Method,
			r.URL.RequestURI(),
			rsp.StatusCode(),
			during,
		)
	})
}

func recoverErr(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if err := recover(); err != nil {
				log.Error(fmt.Sprintf("panic: %v\n%s", err, debug.Stack()))
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte(`{"error":"internal server error"}`))
			}
		}()
		next.ServeHTTP(w, r)
	})
}
