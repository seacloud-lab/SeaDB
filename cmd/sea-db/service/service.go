package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/auth"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	genuuid "github.com/google/uuid"
	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

var (
	AccessLog = log.New()
	SlowLog   = log.New()

	server          *http.Server
	reqInfoData     = ReqInfoData{Data: make(map[string]*utils.ReqInfo)}
	enableStdLogOut bool
)

func Init() error {
	AccessLog.SetFormatter(utils.NewLogFormatterWithStdout("sea-db-access", utils.AccessLog, option.General.LogToStdout))
	SlowLog.SetFormatter(utils.NewLogFormatterWithStdout("sea-db-access", utils.AccessLog, option.General.LogToStdout))
	enableStdLogOut = option.General.LogToStdout

	initReadQueryQuota()
	server = newServer()
	go serve()

	return nil
}

func Shutdown() {
	stopAllQueryReq()
	server.Shutdown(context.Background())
}

func serve() {
	err := server.ListenAndServe()
	if err != nil && err != http.ErrServerClosed {
		log.Error(fmt.Errorf("failed to serve http server: %w", err))
	}
}

func newServer() *http.Server {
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
const RequestStatusTimeout RequestStatus = "timeout"
const RequestStatusRateLimited RequestStatus = "rate-limited"

func (fn appHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var (
		start         = time.Now()
		requestStatus = RequestStatusFailed

		user *utils.UserInfo
		err  error
	)

	outputAccessLog := true

	if fn.name != "PING" {
		inFlightRequestNum.WithLabelValues(fn.name, r.Method).Inc()
		defer inFlightRequestNum.WithLabelValues(fn.name, r.Method).Dec()

		baseIDOrName := mux.Vars(r)["dtable-uuid"]

		token := r.Header.Get("Authorization")

		uuid, ok := resolveBaseName(w, r, token, baseIDOrName)
		if !ok {
			logAccessInfo(start, r, user, baseIDOrName, fn.name, requestStatus)
			return
		}
		if uuid != "" {
			mux.Vars(r)["dtable-uuid"] = uuid
		}

		switch fn.name {
		case "CREATE BASE",
			"IMPORT BASE":
			// No need to check the base owner before creating a new base,
			// since all users are allowed to create bases.
			user, err = auth.Verify(r.Context(), token, "", false)
		case "QUERY MULTI BASE",
			"BEGIN TXN",
			"COMMIT TXN",
			"ROLLBACK TXN",
			"CREATE METABASE",
			"GET TOTAL STATS",
			"LIST BASE STATS",
			"GET BASE INFO",
			"GET BASE METADATA",
			"DELETE BASE",
			"UPDATE BASE ROW COUNT",
			"UPDATE BASE OWNER",
			"UPDATE BASE ID",
			"UPDATE BASE NAME",
			"REQUEST INFO",
			"STOP REQUESTS",
			"QUERY ADD INDEX TASK",
			"LIST ALL INDEX TASKS",
			"METRICS",
			"ADD USER",
			"UPDATE USER",
			"DELETE USER",
			"LIST USERS",
			"GET BASE LIST",
			"ADD API KEY",
			"DELETE API KEY",
			"GET API KEYS",
			"GET JWT TOKEN":
			user, err = auth.Verify(r.Context(), token, uuid, false)
		default:
			user, err = auth.Verify(r.Context(), token, uuid, true)
		}
		defer func() {
			if outputAccessLog {
				logAccessInfo(start, r, user, uuid, fn.name, requestStatus)
			}
		}()
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			if auth.IsInvalidAPIKey(err) {
				w.Write([]byte(`{"error_message":"invalid api key"}`))
				return
			}
			w.Write([]byte(`{"error_message":"permission denied"}`))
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

	// Support setting request timeouts to prevent a single request from consuming excessive resources.
	if option.General.RequestTimeout > 0 {
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(option.General.RequestTimeout)*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
	}

	// The access log is printed when the SQL is executed, so there's no need to print it again here.
	if fn.name == "EXEC SQL" {
		outputAccessLog = false
	}

	appErr := fn.fn(w, r)
	if appErr == nil {
		requestStatus = RequestStatusSuccess
		return
	}
	switch {
	case errors.Is(appErr.Error, context.Canceled):
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"error_message":"request canceled"}`))
		requestStatus = RequestStatusCanceled
		return
	case errors.Is(appErr.Error, context.DeadlineExceeded):
		w.WriteHeader(http.StatusRequestTimeout)
		w.Write([]byte(`{"error_message":"request timeout"}`))
		requestStatus = RequestStatusTimeout
		return
	}

	if appErr.Code/100 == 5 {
		log.Errorf("%v %v: %v", r.Method, r.URL.Path, appErr.Error.Error())
	}

	w.WriteHeader(appErr.Code)
	errMsg := appErr.Message
	if !sonic.Valid([]byte(appErr.Message)) {
		errMsg = fmt.Sprintf("{\"error_message\":%q}", appErr.Message)
	}
	fmt.Fprintln(w, errMsg)
}

func resolveBaseName(w http.ResponseWriter, r *http.Request, token, baseIDOrName string) (string, bool) {
	if baseIDOrName == "" {
		return "", true
	}

	if baseIDOrName == "template" {
		user, err := auth.Verify(r.Context(), token, "", false)
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			if auth.IsInvalidAPIKey(err) {
				w.Write([]byte(`{"error_message":"invalid api key"}`))
				return "", false
			}
			w.Write([]byte(`{"error_message":"permission denied"}`))
			return "", false
		}
		tplInfo, err := metabase.GetDefaultTemplateByUser(r.Context(), user.UserName)
		if err != nil {
			log.Errorf("failed to get template base id by user %s: %v", user.UserName, err)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error_message":"internal server error"}`))
			return "", false
		}

		return tplInfo.ID, true
	}

	if genuuid.Validate(baseIDOrName) == nil {
		return baseIDOrName, true
	} else {
		baseID, err := metabase.GetBaseIDByName(r.Context(), baseIDOrName)
		if err != nil {
			if errors.Is(err, metabase.ErrBaseNameNotFound) {
				w.WriteHeader(http.StatusNotFound)
				w.Write([]byte(`{"error_message":"base not found"}`))
				return "", false
			}
			log.Errorf("failed to get base id by name %s: %v", baseIDOrName, err)
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte(`{"error_message":"internal server error"}`))
			return "", false
		}

		return baseID, true
	}
}

func NewHTTPRouter() *mux.Router {
	r := mux.NewRouter()

	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/query{stash:\/?}`).Handler(newAppHandler("EXEC SQL", queryBaseCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/rows{stash:\/?}`).Handler(newAppHandler("INSERT ROWS", insertRowsCB))
	r.Methods("PUT").Path(`/api/v1/{dtable-uuid:[^/]+}/rows{stash:\/?}`).Handler(newAppHandler("UPDATE ROWS", updateRowsCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/rows{stash:\/?}`).Handler(newAppHandler("DELETE ROWS", deleteRowsCB))
	r.Methods("POST").Path(`/api/v1/query-multi-bases{stash:\/?}`).Handler(newAppHandler("QUERY MULTI BASE", queryMultiBasesCB))

	// for transaction APIs
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/txn/begin{stash:\/?}`).Handler(newAppHandler("BEGIN TXN", beginTxnCB))
	r.Methods("POST").Path(`/api/v1/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/txn/exec{stash:\/?}`).Handler(newAppHandler("EXEC SQL", execTxnCB))
	r.Methods("POST").Path(`/api/v1/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/txn/commit{stash:\/?}`).Handler(newAppHandler("COMMIT TXN", commitTxnCB))
	r.Methods("POST").Path(`/api/v1/{txn-id:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/txn/rollback{stash:\/?}`).Handler(newAppHandler("ROLLBACK TXN", rollBackTxnCB))

	r.Methods("POST").Path(`/api/v1/metabase{stash:\/?}`).Handler(newAppHandler("CREATE METABASE", createMetabaseCB))
	r.Methods("GET").Path(`/api/v1/stats{stash:\/?}`).Handler(newReadOnlyAppHandler("GET TOTAL STATS", statsCB))
	r.Methods("GET").Path(`/api/v1/bases{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST BASE STATS", statsBaseCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[\da-z]{8}-[\da-z]{4}-[\da-z]{4}-[\da-z]{4}-[\da-z]{12}}/base{stash:\/?}`).Handler(newAppHandler("CREATE BASE", createBaseCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/base-info{stash:\/?}`).Handler(newReadOnlyAppHandler("GET BASE INFO", statsOneBaseCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/metadata{stash:\/?}`).Handler(newReadOnlyAppHandler("GET BASE METADATA", getMetadataCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/base{stash:\/?}`).Handler(newAppHandler("DELETE BASE", deleteBaseCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/base/update-row-count{stash:\/?}`).Handler(newAppHandler("UPDATE BASE ROW COUNT", updateBaseRowCountCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/base/update-base-owner{stash:\/?}`).Handler(newAppHandler("UPDATE BASE OWNER", updateBaseOwnerCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/base/update-base-id{stash:\/?}`).Handler(newAppHandler("UPDATE BASE ID", updateBaseIDCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/base/update-base-name{stash:\/?}`).Handler(newAppHandler("UPDATE BASE NAME", updateBaseNameCB))

	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/tables{stash:\/?}`).Handler(newAppHandler("CREATE TABLE", createTableCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/tables{stash:\/?}`).Handler(newAppHandler("DELETE TABLE", deleteTableCB))
	r.Methods("PUT").Path(`/api/v1/{dtable-uuid:[^/]+}/tables{stash:\/?}`).Handler(newAppHandler("UPDATE TABLE", updateTableCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/automation-rules{stash:\/?}`).Handler(newAppHandler("CREATE AUTOMATION RULE", automationRulesCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/automation-rules{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST AUTOMATION RULES", automationRulesCB))
	r.Methods("PUT").Path(`/api/v1/{dtable-uuid:[^/]+}/automation-rules{stash:\/?}`).Handler(newAppHandler("UPDATE AUTOMATION RULE", automationRulesCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/automation-rules{stash:\/?}`).Handler(newAppHandler("DELETE AUTOMATION RULE", automationRulesCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/tables/update-row-count{stash:\/?}`).Handler(newAppHandler("UPDATE TABLE ROW COUNT", updateRowCountCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/columns{stash:\/?}`).Handler(newAppHandler("CREATE COLUMN", createColumnCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/columns{stash:\/?}`).Handler(newAppHandler("DELETE COLUMN", deleteColumnCB))
	r.Methods("PUT").Path(`/api/v1/{dtable-uuid:[^/]+}/columns{stash:\/?}`).Handler(newAppHandler("UPDATE COLUMN", updateColumnCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/columns/copy{stash:\/?}`).Handler(newAppHandler("COPY COLUMN", copyColumnCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/column-options{stash:\/?}`).Handler(newAppHandler("CREATE COLUMN OPTION", createColumnOptionCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/column-options{stash:\/?}`).Handler(newAppHandler("DELETE COLUMN OPTION", deleteColumnOptionCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/column-options/task{stash:\/?}`).Handler(newReadOnlyAppHandler("QUERY DELETE COLUMN OPTION TASK", queryDeleteColumnOptionTaskCB))
	r.Methods("PUT").Path(`/api/v1/{dtable-uuid:[^/]+}/column-options{stash:\/?}`).Handler(newAppHandler("UPDATE COLUMN OPTION", updateColumnOptionCB))

	r.Methods("Get").Path(`/api/v1/requests{stash:\/?}`).Handler(newReadOnlyAppHandler("REQUEST INFO", requestInfoCB))
	r.Methods("POST").Path(`/api/v1/stop-requests{stash:\/?}`).Handler(newAppHandler("STOP REQUESTS", stopRequestsCB))

	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/index/task{stash:\/?}`).Handler(newReadOnlyAppHandler("QUERY ADD INDEX TASK", queryAddIndexTaskCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/index/tasks{stash:\/?}`).Handler(newReadOnlyAppHandler("LIST ALL INDEX TASKS", listAllIndexTaskCB))
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/index{stash:\/?}`).Handler(newAppHandler("ADD INDEX", addIndexCB))
	r.Methods("DELETE").Path(`/api/v1/{dtable-uuid:[^/]+}/index{stash:\/?}`).Handler(newAppHandler("DELETE INDEX", deleteIndexCB))

	r.Methods("Get").Path(`/api/v1/metrics{stash:\/?}`).Handler(newReadOnlyAppHandler("METRICS", metricsCB))

	// user management
	r.Methods("POST").Path(`/api/v1/users{stash:\/?}`).Handler(newAppHandler("ADD USER", addUserCB))
	r.Methods("PUT").Path(`/api/v1/users{stash:\/?}`).Handler(newAppHandler("UPDATE USER", updateUserCB))
	r.Methods("DELETE").Path(`/api/v1/users{stash:\/?}`).Handler(newAppHandler("DELETE USER", deleteUserCB))
	r.Methods("GET").Path(`/api/v1/users{stash:\/?}`).Handler(newAppHandler("LIST USERS", listUsersCB))
	r.Methods("GET").Path(`/api/v1/users/bases{stash:\/?}`).Handler(newAppHandler("GET BASE LIST", getBaseListCB))

	// api key management
	r.Methods("POST").Path(`/api/v1/users/api_keys{stash:\/?}`).Handler(newAppHandler("ADD API KEY", addAPIKeyCB))
	r.Methods("DELETE").Path(`/api/v1/users/api_keys{stash:\/?}`).Handler(newAppHandler("DELETE API KEY", deleteAPIKeyCB))
	r.Methods("GET").Path(`/api/v1/users/api_keys{stash:\/?}`).Handler(newAppHandler("GET API KEYS", getAPIKeysCB))

	// jwt token
	r.Methods("POST").Path(`/api/v1/{dtable-uuid:[^/]+}/jwt-token{stash:\/?}`).Handler(newAppHandler("GET JWT TOKEN", getJWTTokenCB))

	// base import and export
	r.Methods("POST").Path(`/api/v1/import{stash:\/?}`).Handler(newAppHandler("IMPORT BASE", importBaseCB))
	r.Methods("GET").Path(`/api/v1/{dtable-uuid:[^/]+}/export{stash:\/?}`).Handler(newReadOnlyAppHandler("EXPORT BASE", exportBaseCB))

	r.Path(`/ping{stash:\/?}`).Handler(newAppHandler("PING", pingCB))

	registerMetric(r)

	if option.General.QueryPerMinuteLimit > 0 {
		qpmMdInit()
		r.Use(qpmLimitMiddleware)
	}

	r.Use(setHeaderMiddleware, reqIDMiddleware, checkClusterMiddleware)

	utils.RegisterProf(option.Profile.EnableProfiling, option.Profile.ProfPassword, r)

	return r
}

func stopAllQueryReq() {
	reqInfoData.mux.Lock()
	reqMWCancel()
	for _, req := range reqInfoData.Data {
		req.Cancel()
	}
	reqInfoData.mux.Unlock()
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
	data, _ := sonic.Marshal(x)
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
