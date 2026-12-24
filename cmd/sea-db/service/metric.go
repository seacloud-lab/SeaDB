package service

import (
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/storage/basemanager"
)

var (
	inFlightRequestNum = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "sea_db_in_flight_request_num",
		Help: "The number of currently running http requests",
	}, []string{"request", "method"})

	requestTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sea_db_request_total",
		Help: "Total http request count",
	}, []string{"request", "method"})

	requestDuration = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "sea_db_request_duration_seconds",
		Help: "Total request duration",
	}, []string{"request", "method"})

	readQueryLimitedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "sea_db_read_query_limited_total",
		Help: "Total read queries rejected by the per-base time quota",
	})

	indexAddingCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sea_db_index_adding_count",
		Help: "Number of currently running index adding",
	})

	isDoingCleanup = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "sea_db_is_doing_cleanup",
		Help: "Is SeaDB doing cleanup now",
	})
)

type promHandler struct {
	fn http.Handler
}

func (h promHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if option.Metrics.EnableMetricsBasicAuth {
		username, pwd, has := r.BasicAuth()
		if !has || username != option.Metrics.MetricsAuthUsername || pwd != option.Metrics.MetricsAuthPassword {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
	} else {
		token := r.Header.Get("Authorization")
		user, err := auth.Verify(r.Context(), token, "", false)
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			if auth.IsInvalidAPIKey(err) {
				w.Write([]byte(`{"error_message":"invalid api key"}`))
				return
			}
			w.Write([]byte(`{"error_message":"permission denied"}`))
			return
		}
		if !user.IsDBAdmin {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte("{\"error_message\": \"permission denied.\"}"))
			return
		}
	}
	h.fn.ServeHTTP(w, r)
}

func registerMetric(route *mux.Router) {
	route.Handle("/metrics", promHandler{fn: promhttp.Handler()})
	go backGroundUpdateMetric()
}

func backGroundUpdateMetric() {
	ticker := time.NewTicker(time.Duration(option.Metrics.MetricsInterval) * time.Second)
	for range ticker.C {
		indexAddingCount.Set(float64(basemanager.GetIndexAddingCount()))
		if basemanager.IsCleaningBase() {
			isDoingCleanup.Set(1)
		} else {
			isDoingCleanup.Set(0)
		}
	}
}
