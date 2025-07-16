package service

import (
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"
)

var (
	inFlightRequestNum = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dtable_db_in_flight_request_num",
		Help: "The number of currently running http requests",
	}, []string{"request", "method"})

	requestTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dtable_db_request_total",
		Help: "Total http request count",
	}, []string{"request", "method"})

	requestDuration = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "dtable_db_request_duration_seconds",
		Help: "Total request duration",
	}, []string{"request", "method"})

	openedBaseCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dtable_db_opened_bases",
		Help: "Number of opened archived bases",
	})

	indexAddingCount = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dtable_db_index_adding_count",
		Help: "Number of currently running index adding",
	})

	isDoingBackup = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dtable_db_is_doing_backup",
		Help: "Is dtable db doing backup now",
	})

	isDoingCleanup = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "dtable_db_is_doing_cleanup",
		Help: "Is dtable db doing cleanup now",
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
		jwtToken := utils.GetAuthorizationToken(r.Header)
		user, err := tokenVerifier.Verify(jwtToken, "")
		if err != nil || !user.IsDBAdmin {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte("{\"error_message\": \"Invalid jwt token.\"}"))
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
		openedBaseCount.Set(float64(basemanager.GetOpenedBaseCount()))
		indexAddingCount.Set(float64(basemanager.GetIndexAddingCount()))
		if basemanager.IsBackingUp() {
			isDoingBackup.Set(1)
		} else {
			isDoingBackup.Set(0)
		}
		if basemanager.IsCleaningBase() {
			isDoingCleanup.Set(1)
		} else {
			isDoingCleanup.Set(0)
		}
	}
}
