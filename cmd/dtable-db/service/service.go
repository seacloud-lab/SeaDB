package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

var (
	AccessLog = log.New()
	SlowLog   = log.New()

	reqInfoData     = ReqInfoData{Data: make(map[string]*utils.ReqInfo)}
	tokenVerifier   *utils.TokenVerifier
	olapReqCount    int64
	enableStdLogOut bool
)

func Init() {
	tokenVerifier = utils.NewTokenVerifier(option.General.PrivateKey)

	AccessLog.SetFormatter(utils.NewLogFormatter("dtable-db-access", utils.AccessLog))
	SlowLog.SetFormatter(utils.NewLogFormatter("dtable-db-access", utils.AccessLog))
	enableStdLogOut = utils.LogToStdout()
}

func NewServer() *http.Server {
	server := new(http.Server)
	server.Addr = fmt.Sprintf("%s:%d", option.General.Host, option.General.Port)
	server.Handler = NewHTTPRouter()
	return server
}

type appError = utils.AppError

type appHandler struct {
	fn       func(http.ResponseWriter, *http.Request) *appError
	name     string
	readOnly bool
}

func newReadOnlyAppHandler(name string, fn func(http.ResponseWriter, *http.Request) *appError) appHandler {
	return appHandler{
		fn:       fn,
		name:     name,
		readOnly: true,
	}
}
func newAppHandler(name string, fn func(http.ResponseWriter, *http.Request) *appError) appHandler {
	return appHandler{
		fn:       fn,
		name:     name,
		readOnly: false,
	}
}

type RequestStatus string

const RequestStatusSuccess RequestStatus = "success"
const RequestStatusCanceled RequestStatus = "canceled"
const RequestStatusFailed RequestStatus = "failed"

func (fn appHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var (
		start         = time.Now()
		requestStatus = RequestStatusFailed

		user *utils.UserInfo
		err  error
	)

	// exec SQL API needs to contain more execution information, so special handling
	if fn.name != "EXEC SQL" && fn.name != "QUERY MULTI BASE" && fn.name != "PING" {
		inFlightRequestNum.WithLabelValues(fn.name, r.Method).Inc()
		defer inFlightRequestNum.WithLabelValues(fn.name, r.Method).Dec()

		uuid := mux.Vars(r)["dtable-uuid"]
		jwtToken := utils.GetAuthorizationToken(r.Header)
		if jwtToken == "" {
			jwtToken = utils.GetAuthorizationTokenFromQuery(r.URL.Query())
		}

		switch fn.name {
		case "REQUEST INFO",
			"STOP REQUESTS",
			"METRICS",
			"GET TOTAL STATS",
			"LIST BASE STATS",
			"LIST BACKED UP BASES",
			"LIST BASE BACKUPS",
			"RESTORE BACKUP",
			"QUERY RESTORE BASE TASK",
			"DELETE BACKUPS",
			"BACKUP ALL",
			"RESTORE ALL",
			"UPDATE ROW COUNT",
			"BACKUP BASE",
			"QUERY BACKUP BASE TASK",
			"FIX TABLE INDEX",
			"QUERY FIX TABLE INDEX",
			"FLATTEN BASE",
			"QUERY FLATTEN TASK",
			"VLOG GC",
			"VLOG GC TASK":
			// These APIs won't verify dtable-uuid with JWT token, but do
			// authorisation by themselves.
			user, err = tokenVerifier.Verify(jwtToken, "")
		default:
			user, err = tokenVerifier.Verify(jwtToken, uuid)
		}
		defer func() {
			logAccessInfo(start, r, user, uuid, fn.name, requestStatus)
		}()
		if !fn.readOnly && !user.ReadWrite {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error_message":"You don't have permission to perform this operation on this base"}`))
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error_message":"invalid token"}`))
			return
		}

		err = reqInfoFromContext(user.UserName, uuid, fn.name, r)
		if err != nil {
			log.Errorf("%v %v: %v", r.Method, r.URL.Path, err.Error())
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error_message":"internal server error"}`))
			return
		}

		// some API need to check user admin permission, so we store user into context.
		r = r.WithContext(context.WithValue(r.Context(), utils.UserInfoKey, user))
	}

	defer func() {
		duration := time.Since(start)
		requestDuration.WithLabelValues(fn.name, r.Method).Add(float64(int64(duration.Seconds()*1000)) / 1000)
		requestTotal.WithLabelValues(fn.name, r.Method).Inc()
	}()

	appErr := fn.fn(w, r)
	if appErr == nil {
		requestStatus = RequestStatusSuccess
		return
	}
	if errors.Is(appErr.Error, context.Canceled) {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error_message":"request canceled"}`))
		requestStatus = RequestStatusCanceled
		return
	}

	if appErr.Code/100 == 5 {
		log.Errorf("%v %v: %v", r.Method, r.URL.Path, appErr.Error.Error())
	}

	w.WriteHeader(appErr.Code)
	errMsg := appErr.Message
	if !json.Valid([]byte(appErr.Message)) {
		errMsg = fmt.Sprintf("{\"error_message\":%q}", appErr.Message)
	}
	fmt.Fprintln(w, errMsg)
}

func NewHTTPRouter() *mux.Router {
	r := mux.NewRouter()

	r.Methods("POST").Path(`/api/v1/query/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("EXEC SQL", queryBaseCB))
	r.Methods("POST").Path(`/api/v1/insert-rows/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("INSERT ROWS", insertRowsCB))

	// api-gateway API
	r.Methods("POST").Path(`/api/v2/dtables/query-multi-bases{stash:\/?}`).Handler(newAppHandler("QUERY MULTI BASE", queryMultiBasesCB))

	r.Methods("GET").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST ROWS", listRowsCB))
	r.Methods("GET").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rows/{row_id}{stash:\/?}`).Handler(newReadOnlyAppHandler("GET ROW", getRowByIdCB))

	r.Methods("POST").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/sql{stash:\/?}`).Handler(newAppHandler("EXEC SQL", queryBaseCB))

	r.Methods("PUT").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/row-count{stash:\/?}`).Handler(newAppHandler("UPDATE ROW COUNT", updateRowCountCB))
	r.Methods("POST").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/fix-table-index{stash:\/?}`).Handler(newAppHandler("FIX TABLE INDEX", fixTableIndexTaskCB))
	r.Methods("GET").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/fix-table-index-task{stash:\/?}`).Handler(newAppHandler("QUERY FIX TABLE INDEX", queryFixTableIndexTaskCB))

	r.Methods("GET").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/db-operations{stash:\/?}`).Handler(newReadOnlyAppHandler("QUERY OP LOGS", QueryOpLogsCB))
	r.Methods("PUT").Path(`/api/v2/dtables/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/restore-operation/{op-id}{stash:\/?}`).Handler(newAppHandler("RESTORE OP", RestoreOpCB))

	// for transaction APIs
	r.Methods("POST").Path(`/api/v1/txn/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/begin{stash:\/?}`).Handler(newAppHandler("BEGIN TXN", beginTxnCB))
	r.Methods("POST").Path(`/api/v1/txn/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/exec{stash:\/?}`).Handler(newAppHandler("EXEC SQL", execTxnCB))
	r.Methods("POST").Path(`/api/v1/txn/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/commit{stash:\/?}`).Handler(newAppHandler("COMMIT TXN", commitTxnCB))
	r.Methods("POST").Path(`/api/v1/txn/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/rollback{stash:\/?}`).Handler(newAppHandler("ROLLBACK TXN", rollBackTxnCB))

	r.Methods("GET").Path(`/api/v1/backups{stash:\/?}`).Handler(newAppHandler("LIST BACKED UP BASES", listBackedUpBasesCB))
	r.Methods("GET").Path(`/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST BASE BACKUPS", listBaseBackupsCB))
	r.Methods("DELETE").Path(`/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("DELETE BACKUPS", deleteBackupsCB))
	r.Methods("POST").Path(`/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("BACKUP BASE", backupBaseCB))
	r.Methods("GET").Path(`/api/v1/backup/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(newAppHandler("QUERY BACKUP BASE TASK", queryBackupTaskCB))
	r.Methods("POST").Path(`/api/v1/restore/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/{version:[\d]+}{stash:\/?}`).Handler(newAppHandler("RESTORE BACKUP", restoreBackupCB))
	r.Methods("GET").Path(`/api/v1/restore/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(newAppHandler("QUERY RESTORE BASE TASK", queryRestoreTaskCB))
	r.Methods("POST").Path(`/api/v1/backup-all{stash:\/?}`).Handler(newAppHandler("BACKUP ALL", backupAllCB))
	r.Methods("POST").Path(`/api/v1/restore-all{stash:\/?}`).Handler(newAppHandler("RESTORE ALL", restoreAllCB))

	r.Methods("GET").Path(`/api/v1/stats{stash:\/?}`).Handler(newReadOnlyAppHandler("GET TOTAL STATS", statsCB))
	r.Methods("GET").Path(`/api/v1/bases{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST BASE STATS", statsBaseCB))
	r.Methods("POST").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("CREATE BASE", createBaseCB))
	r.Methods("GET").Path(`/api/v1/base-info/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newReadOnlyAppHandler("GET BASE INFO", statsOneBaseCB))
	r.Methods("GET").Path(`/api/v1/metadata/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newReadOnlyAppHandler("GET BASE METADATA", getMetadataCB))
	r.Methods("DELETE").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("DELETE BASE", deleteBaseCB))

	r.Methods("POST").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/tables{stash:\/?}`).Handler(newAppHandler("CREATE TABLE", createTableCB))
	r.Methods("DELETE").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/tables{stash:\/?}`).Handler(newAppHandler("DELETE TABLE", deleteTableCB))
	r.Methods("POST").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/columns{stash:\/?}`).Handler(newAppHandler("CREATE COLUMN", createColumnCB))
	r.Methods("DELETE").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/columns{stash:\/?}`).Handler(newAppHandler("DELETE COLUMN", deleteColumnCB))
	r.Methods("POST").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/column-options{stash:\/?}`).Handler(newAppHandler("CREATE COLUMN OPTION", createColumnOptionCB))
	r.Methods("DELETE").Path(`/api/v1/base/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/column-options{stash:\/?}`).Handler(newAppHandler("DELETE COLUMN OPTION", deleteColumnOptionCB))

	r.Methods("Get").Path(`/api/v1/requests{stash:\/?}`).Handler(newReadOnlyAppHandler("REQUEST INFO", requestInfoCB))
	r.Methods("POST").Path(`/api/v1/stop-requests{stash:\/?}`).Handler(newAppHandler("STOP REQUESTS", stopRequestsCB))

	r.Methods("GET").Path(`/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(newReadOnlyAppHandler("QUERY ADD INDEX TASK", queryAddIndexTaskCB))
	r.Methods("GET").Path(`/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/tasks{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST ALL INDEX TASKS", listAllIndexTaskCB))
	r.Methods("POST").Path(`/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("ADD INDEX", addIndexCB))
	r.Methods("DELETE").Path(`/api/v1/index/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("DELETE INDEX", deleteIndexCB))

	r.Methods("POST").Path(`/api/v1/flatten/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("FLATTEN BASE", flattenBaseCB))
	r.Methods("GET").Path(`/api/v1/flatten/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(newAppHandler("QUERY FLATTEN TASK", queryFlattenTaskCB))
	r.Methods("POST").Path(`/api/v1/gc/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}{stash:\/?}`).Handler(newAppHandler("VLOG GC", vlogGCCB))
	r.Methods("GET").Path(`/api/v1/gc/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/task{stash:\/?}`).Handler(newAppHandler("VLOG GC TASK", vlogGCTaskCB))

	r.Methods("Get").Path(`/api/v1/metrics{stash:\/?}`).Handler(newReadOnlyAppHandler("METRICS", metricsCB))

	r.Path(`/ping{stash:\/?}`).Handler(newAppHandler("PING", pingCB))

	registerMetric(r)

	if option.General.QueryPerMinuteLimit > 0 {
		qpmMdInit()
		r.Use(qpmLimitMiddleware)
	}

	r.Use(setHeaderMiddleware, reqIDMiddleware, checkBaseAssignedMiddleware)

	utils.RegisterProf(option.Profile.EnableProfiling, option.Profile.ProfPassword, r)

	return r
}

func StopAllQueryReq() {
	reqInfoData.mux.Lock()
	reqMWCancel()
	for _, req := range reqInfoData.Data {
		req.Cancel()
	}
	reqInfoData.mux.Unlock()
}

func checkBaseAssignedMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uuid := mux.Vars(r)["dtable-uuid"]
		if uuid == "" || partition.CheckBaseAssigned(uuid) {
			next.ServeHTTP(w, r)
			return
		}

		w.WriteHeader(http.StatusUnprocessableEntity)
	})
}

func logAccessInfo(start time.Time, r *http.Request, user *utils.UserInfo, dtableID, handlerInfo string, requestStatus RequestStatus) {
	var uid string
	if user != nil {
		uid = user.UserName
	}
	var from string
	if r != nil {
		vars := r.URL.Query()
		if len(vars["from"]) > 0 {
			from = vars["from"][0]
		}
	}
	if from == "" && user != nil {
		from = user.From
	}
	if from == "" {
		from = "client"
	}

	requestTime := time.Since(start).Milliseconds()
	logLine := fmt.Sprintf("%q %q %q %q %q %.3f",
		from,
		uid,
		dtableID,
		handlerInfo,
		requestStatus,
		float64(requestTime)/1000,
	)

	AccessLog.Print(logLine)
	if requestTime >= int64(option.General.SlowQueryThreshold) && !enableStdLogOut {
		SlowLog.Print(logLine)
	}
}

func encodeJSON(x interface{}) []byte {
	data, _ := json.Marshal(x)
	return data
}

func reqInfoFromContext(uid, dtableID, info string, req *http.Request) error {
	value := req.Context().Value(utils.ReqIDKey)
	if value == nil {
		return fmt.Errorf("request context is empty, uid: %s, dtableID: %s, info: %s", uid, dtableID, info)
	}

	reqInfo, ok := value.(*utils.ReqInfo)
	if !ok {
		return fmt.Errorf("convert value to reqInfo failed, uid: %s, dtableID: %s, info: %s", uid, dtableID, info)
	}

	reqInfo.Uid = uid
	reqInfo.DTableID = dtableID
	reqInfo.Info = info

	return nil
}

func pingCB(w http.ResponseWriter, _ *http.Request) *appError {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"ret":"pong"}`))
	return nil
}
