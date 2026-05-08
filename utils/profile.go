package utils

import (
	"net/http"
	"net/http/pprof"

	"github.com/bytedance/sonic"
	"github.com/dgraph-io/ristretto/z"
	"github.com/gorilla/mux"
)

func RegisterProf(enableProfiling bool, pwd string, route *mux.Router) {
	if !enableProfiling {
		return
	}
	r := route.PathPrefix("/debug/pprof").Subrouter()
	r.Path(`/`).Handler(http.HandlerFunc(pprof.Index))
	r.Path(`/cmdline`).Handler(http.HandlerFunc(pprof.Cmdline))
	r.Path(`/profile`).Handler(http.HandlerFunc(pprof.Profile))
	r.Path(`/symbol`).Handler(http.HandlerFunc(pprof.Symbol))
	r.Path(`/trace`).Handler(http.HandlerFunc(pprof.Trace))
	r.Path(`/allocs`).Handler(pprof.Handler("allocs"))
	r.Path(`/block`).Handler(pprof.Handler("block"))
	r.Path(`/goroutine`).Handler(pprof.Handler("goroutine"))
	r.Path(`/heap`).Handler(pprof.Handler("heap"))
	r.Path(`/mutex`).Handler(pprof.Handler("mutex"))
	r.Path(`/threadcreate`).Handler(pprof.Handler("threadcreate"))
	r.Path(`/jemalloc`).HandlerFunc(jemallocCB)

	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			queries := r.URL.Query()
			password := queries.Get("password")
			if password == pwd {
				next.ServeHTTP(w, r)
			} else {
				http.Error(w, "Forbidden", http.StatusForbidden)
			}
		})
	})
}

func jemallocCB(w http.ResponseWriter, r *http.Request) {
	var stats z.MemStats
	z.ReadMemStats(&stats)
	data := encodeJSON(stats)

	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func encodeJSON(x interface{}) []byte {
	data, _ := sonic.Marshal(x)
	return data
}
