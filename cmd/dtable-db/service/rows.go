package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/engine/optimizer"
	"github.com/seafileltd/dtable-db/engine/parser"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

func listRowsCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	vars := r.URL.Query()
	jwtToken := utils.GetAuthorizationToken(r.Header)
	if jwtToken == "" {
		jwtToken = utils.GetAuthorizationTokenFromQuery(r.URL.Query())
	}
	var err error
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	tableName := vars.Get("table_name")
	tableId := vars.Get("table_id")

	var startVal = 0
	var limitVal = 1000
	startStr := vars.Get("start")
	if startStr != "" {
		startVal, err = strconv.Atoi(startStr)
		if err != nil {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "invalid start value",
			}
		}
	}
	limitStr := vars.Get("limit")
	if limitStr != "" {
		limitVal, err = strconv.Atoi(limitStr)
		if err != nil {
			return &appError{
				Code:    http.StatusBadRequest,
				Message: "invalid limit value",
			}
		}
	}
	queryReq := QueryRequest{convertDateColumn: false, ServerOnly: false, ConvertKeys: false, convertLink: false}
	queryReq.convertLink = strings.ToLower(vars.Get("convert_link_id")) == "false"
	queryReq.ConvertKeys = strings.ToLower(vars.Get("convert_keys")) == "true"
	queryReq.convertDateColumn = strings.ToLower(vars.Get("convert_date")) == "true"

	err = reqInfoFromContext(user.UserName, uuid, "LIST ROWS", r)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "request info from context",
			Code:    http.StatusInternalServerError,
		}
	}

	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrNeedRedirectLeader) {
			return redirectRequest(rsp, r)
		} else if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	bases := &optimizer.Bases{
		KV: map[string]*basemanager.Base{
			uuid: kvBase,
		},
	}
	defer closeAllBases(bases)

	kvTable, appErr := getTableByIdOrName(kvBase, tableId, tableName)
	if appErr != nil {
		return appErr
	}

	queryReq.Sql = genListRowsSql(kvTable.Name, startVal, limitVal)

	node, err := parser.Parse(queryReq.Sql)
	if err != nil {
		return &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	queryReq.Node = node

	_, data, redirect, err := RunQuery(r.Context(), bases, jwtToken, user.UserName, &queryReq, true, nil)
	if err != nil {
		if errors.Is(err, optimizer.ErrExecCostExceeded) {
			return &appError{
				Message: err.Error(),
				Code:    http.StatusBadRequest,
			}
		}
		var perr *optimizer.PlanError
		if errors.As(err, &perr) {
			log.Infof("failed to run query %q in base %s by user %s: %v\n%s", queryReq.Sql, uuid, user.UserName, err, perr.Explain)
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if redirect {
		return redirectRequest(rsp, r)
	}

	writeRowsResult(rsp, data)

	return nil
}

func genListRowsSql(tableName string, start, limit int) string {
	cases := make([]string, 0, 2)
	cases = append(cases, fmt.Sprintf("SELECT * FROM `%s`", tableName))

	if limit <= 0 || limit >= 1000 {
		limit = 1000
	}
	if start < 0 {
		start = 0
	}
	limitCase := fmt.Sprintf("LIMIT %d, %d", start, limit)
	cases = append(cases, limitCase)

	return strings.Join(cases, " ")
}

func writeRowsResult(writer http.ResponseWriter, data []byte) {
	writer.Write([]byte("{\"rows\":"))
	if len(data) > 0 {
		writer.Write(data)
	} else {
		writer.Write([]byte("null"))
	}
	writer.Write([]byte("}"))
}

func getRowByIdCB(rsp http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	vars := r.URL.Query()
	jwtToken := utils.GetAuthorizationToken(r.Header)
	if jwtToken == "" {
		jwtToken = utils.GetAuthorizationTokenFromQuery(r.URL.Query())
	}
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	rowId := mux.Vars(r)["row_id"]
	tableName := vars.Get("table_name")
	tableId := vars.Get("table_id")
	queryReq := QueryRequest{convertDateColumn: false, ServerOnly: false, ConvertKeys: false, convertLink: false}
	queryReq.convertLink = strings.ToLower(vars.Get("convert_link_id")) == "false"
	queryReq.ConvertKeys = strings.ToLower(vars.Get("convert_keys")) == "true"
	queryReq.convertDateColumn = strings.ToLower(vars.Get("convert_date")) == "true"

	baseIDMap := map[string]struct{}{
		uuid: {},
	}
	bases, redirect, err := openAllBases(baseIDMap)
	defer closeAllBases(bases)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return &appError{
				Error:   err,
				Message: "base not found",
				Code:    http.StatusNotFound,
			}
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if redirect {
		return redirectRequest(rsp, r)
	}
	kvBase := bases.KV[uuid]
	var appErr *appError
	queryReq.Sql, appErr = genGetRowSql(kvBase, rowId, tableId, tableName)
	if appErr != nil {
		return appErr
	}

	node, err := parser.Parse(queryReq.Sql)
	if err != nil {
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	queryReq.Node = node

	_, data, redirect, err := RunQuery(r.Context(), bases, jwtToken, user.UserName, &queryReq, true, nil)
	if err != nil {
		var perr *optimizer.PlanError
		if errors.As(err, &perr) {
			log.Infof("failed to run query %q in base %s by user %s: %v\n%s", queryReq.Sql, uuid, user.UserName, err, perr.Explain)
		}
		return &appError{
			Error:   err,
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	if redirect {
		return redirectRequest(rsp, r)
	}
	var rows []interface{}
	err = json.Unmarshal(data, &rows)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}
	if len(rows) == 0 {
		return &appError{
			Error:   err,
			Message: "row _id not exits",
			Code:    http.StatusNotFound,
		}
	}
	row, _ := json.Marshal(rows[0])
	_, _ = rsp.Write(row)
	return nil
}

func genGetRowSql(base *basemanager.Base, rowId string, tableId, tableName string) (string, *appError) {
	table, appErr := getTableByIdOrName(base, tableId, tableName)
	if appErr != nil {
		return "", appErr
	}
	SQL := fmt.Sprintf("SELECT * FROM `%s` WHERE `_id` = '%s' LIMIT 1;", table.Name, rowId)
	return SQL, nil
}

type InsertRowsRequest struct {
	TableId   string         `json:"table_id"`
	TableName string         `json:"table_name"`
	Rows      []sqltypes.Row `json:"rows"`
}

type InsertRowsResponse struct {
	RowCount int `json:"inserted_row_count"`
}

func insertRowsCB(w http.ResponseWriter, r *http.Request) *appError {
	uuid := mux.Vars(r)["dtable-uuid"]
	jwtToken := utils.GetAuthorizationToken(r.Header)
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)

	if !replica.AmLeader() {
		return redirectRequest(w, r)
	}
	applyDefault := strings.ToUpper(r.URL.Query().Get("apply_default")) == "TRUE"
	req := InsertRowsRequest{}
	rsp := InsertRowsResponse{}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		err = fmt.Errorf("failed to read request body: %w", err)
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
	err = json.Unmarshal(body, &req)
	if err != nil {
		err = fmt.Errorf("failed to unmarshal json: %w", err)
		return &appError{Error: err, Message: "invalid request: failed to parse json", Code: http.StatusBadRequest}
	}

	count, appErr := insertRows(r.Context(), user.UserName, uuid, req.TableId, req.TableName, jwtToken, req.Rows, applyDefault)
	if appErr != nil {
		return appErr
	}

	rsp.RowCount = count
	w.Write(encodeJSON(rsp))
	return nil
}

func insertRows(ctx context.Context, uid, uuid, tableId, tableName, jwtToken string, rows []sqltypes.Row, applyDefault bool) (int, *appError) {
	wg, err := partition.CheckPartitionLock(uuid)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to check partition lock: %w", err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	} else if wg != nil {
		defer wg.Done()
	}
	kvBase, err := basemanager.GetBase(uuid, false)
	if err != nil {
		if errors.Is(err, basemanager.ErrBaseNotExist) {
			return 0, &appError{
				Error:   err,
				Message: "base not found in big data storage",
				Code:    http.StatusNotFound,
			}
		}
		return 0, &appError{
			Error:   fmt.Errorf("failed to get base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	defer kvBase.Close(false)
	kvTable, appErr := getTableByIdOrName(kvBase, tableId, tableName)
	if appErr != nil {
		return 0, appErr
	}
	rows, err = checkInsertingRows(kvTable, rows, applyDefault)
	if err != nil {
		return 0, &appError{
			Message: err.Error(),
			Code:    http.StatusBadRequest,
		}
	}
	err = kvTable.Insert(ctx, rows, uid, nil)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to insert rows to base %s: %w", uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}
	err = metabase.UpdateBaseStats(uuid, tableName)
	if err != nil {
		return 0, &appError{
			Error:   fmt.Errorf("failed to update base stats for table %s in base %s: %w", tableName, uuid, err),
			Message: "internal server error",
			Code:    http.StatusInternalServerError,
		}
	}

	return len(rows), nil
}

func checkInsertingRows(table *basemanager.Table, rows []sqltypes.Row, applyDefault bool) ([]sqltypes.Row, error) {
	var newRows []sqltypes.Row
	defaultMap := make(map[string]interface{})
	if applyDefault {
		for _, col := range table.Columns {
			if data, ok := col.Data.(map[string]interface{}); ok {
				if data["enable_fill_default_value"] == true {
					defaultMap[col.Name] = data["default_value"]
				}
			}
		}
	}

	for i, row := range rows {
		newRow := make(sqltypes.Row)

		if applyDefault && len(defaultMap) > 0 {
			for key, v := range defaultMap {
				if !row.Exist(key) {
					row.Set(key, v)
				}
			}
		}

		for key, val := range row {
			// check columns
			col, ok := table.ColumnsByName[key]
			if !ok {
				continue
			}
			if !col.CanInsert(true) {
				err := fmt.Errorf("row[%d]: not allowed to update column %s", i, key)
				return nil, err
			}
			val, err := convertValue(col, val, true)
			if err != nil {
				err := fmt.Errorf("row[%d]: %s", i, err)
				return nil, err
			}
			newRow[col.Key] = val
		}

		newRows = append(newRows, newRow)
	}
	return newRows, nil
}

func convertValue(col *sqltypes.Column, val interface{}, convertOptions bool) (interface{}, error) {
	v, err := basemanager.ConvertValue(col, val, convertOptions)
	if err != nil {
		return nil, fmt.Errorf("column %s has %s", col.Key, err)
	}

	if v == nil {
		return nil, nil
	}

	valid := false
	switch col.Kind {
	case sqltypes.KindFloat, sqltypes.KindDuration:
		if _, ok := v.(float64); ok {
			valid = true
		}
	case sqltypes.KindString:
		if _, ok := v.(string); ok {
			valid = true
		}
	case sqltypes.KindTime:
		if _, ok := v.(time.Time); ok {
			valid = true
		}
	case sqltypes.KindSlice:
		if _, ok := v.([]interface{}); ok {
			valid = true
		} else if _, ok = v.([]string); ok {
			valid = true
		}
	case sqltypes.KindBool:
		if _, ok := v.(bool); ok {
			valid = true
		}
	case sqltypes.KindOther:
		if _, ok := v.(map[string]interface{}); ok {
			valid = true
		}
	}

	if !valid {
		return nil, fmt.Errorf("column %s has invalid value", col.Key)
	}
	return v, nil
}
