package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"unicode/utf8"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/formula"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

type automationRuleListResponse struct {
	Rules []basemanager.AutomationRule `json:"rules"`
}

func automationRulesCB(w http.ResponseWriter, r *http.Request) *appError {
	baseID := mux.Vars(r)["dtable-uuid"]
	if baseID == utils.MetabaseUUID {
		return &appError{Message: "automation rules are not supported in metabase", Code: http.StatusForbidden}
	}
	tableID, tableName, rule, err := readAutomationRuleRequest(r)
	if err != nil {
		return &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}
	}

	base, err := basemanager.GetBase(baseID, false)
	if err != nil {
		return automationRuleAppError(err)
	}
	defer base.Close()
	if base.IsTemplate() {
		return &appError{Message: "automation rules are not supported in template bases", Code: http.StatusForbidden}
	}

	table, appErr := getTableByIdOrName(base, tableID, tableName, true)
	if appErr != nil {
		if appErr.Code == http.StatusNotFound {
			appErr.Message = "table not found"
		}
		return appErr
	}
	user := r.Context().Value(utils.UserInfoKey).(*utils.UserInfo)
	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	rule.TableID = table.Id
	var response any
	switch r.Method {
	case http.MethodGet:
		rules, err := table.ReadAutomationRuleSnapshot()
		if err != nil {
			return automationRuleAppError(err)
		}
		response = automationRuleListResponse{Rules: rules}
	case http.MethodPost, http.MethodPut:
		_, validationErr := compileAutomationRule(table, rule)
		if validationErr != nil && (r.Method == http.MethodPost || rule.Enabled) {
			return &appError{Error: validationErr, Message: validationErr.Error(), Code: http.StatusBadRequest}
		}
		if r.Method == http.MethodPost {
			err = table.CreateAutomationRule(&rule)
		} else {
			// A stale rule may still be disabled if its conditions haven't changed.
			err = table.UpdateAutomationRule(rule, validationErr != nil)
			if errors.Is(err, basemanager.ErrAutomationRuleConditionsChanged) {
				return &appError{Error: validationErr, Message: validationErr.Error(), Code: http.StatusBadRequest}
			}
		}
		if err != nil {
			return automationRuleAppError(err)
		}
		response = rule
	case http.MethodDelete:
		if err := table.DeleteAutomationRule(rule.RuleID); err != nil {
			return automationRuleAppError(err)
		}
		response = map[string]bool{"success": true}
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(response); err != nil {
		return automationRuleAppError(err)
	}
	return nil
}

func readAutomationRuleRequest(r *http.Request) (string, string, basemanager.AutomationRule, error) {
	var tableID, tableName string
	var rule basemanager.AutomationRule
	if r.Method == http.MethodGet {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return "", "", rule, errors.New("invalid query parameters")
		}
		if len(query["table_id"]) > 1 || len(query["table_name"]) > 1 {
			return "", "", rule, errors.New("table_id and table_name cannot be repeated")
		}
		tableID, tableName = query.Get("table_id"), query.Get("table_name")
		if query.Has("table_id") && tableID == "" {
			return "", "", rule, errors.New("invalid table_id")
		}
		if query.Has("table_name") && tableName == "" {
			return "", "", rule, errors.New("invalid table_name")
		}
	} else {
		var req struct {
			basemanager.AutomationRule
			TableID   json.RawMessage `json:"table_id"`
			TableName json.RawMessage `json:"table_name"`
			Enabled   *bool           `json:"enabled"`
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return "", "", rule, fmt.Errorf("failed to read automation rule request: %w", err)
		}
		if !utf8.Valid(body) || json.Unmarshal(body, &req) != nil {
			return "", "", rule, errors.New("invalid automation rule request JSON")
		}
		if req.TableID != nil && (json.Unmarshal(req.TableID, &tableID) != nil || tableID == "") {
			return "", "", rule, errors.New("invalid table_id")
		}
		if req.TableName != nil && (json.Unmarshal(req.TableName, &tableName) != nil || tableName == "") {
			return "", "", rule, errors.New("invalid table_name")
		}
		rule = req.AutomationRule
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			if req.Enabled == nil {
				return "", "", rule, errors.New("enabled must be a boolean")
			}
			rule.Enabled = *req.Enabled
			if err := rule.Validate(); err != nil {
				return "", "", rule, err
			}
		}
	}
	if (tableID == "") == (tableName == "") {
		return "", "", rule, errors.New("provide exactly one of table_id and table_name")
	}
	return tableID, tableName, rule, nil
}

func automationRuleAppError(err error) *appError {
	switch {
	case errors.Is(err, basemanager.ErrInvalidAutomationRuleID), errors.Is(err, basemanager.ErrAutomationRuleValueLimit):
		return &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}
	case errors.Is(err, basemanager.ErrBaseNotExist):
		return &appError{Error: err, Message: "base not found", Code: http.StatusNotFound}
	case errors.Is(err, basemanager.ErrAutomationRuleNotExist):
		return &appError{Error: err, Message: "automation rule not found", Code: http.StatusNotFound}
	case kv.IsTxConflict(err):
		return &appError{Error: err, Message: "conflict with another transaction", Code: http.StatusConflict}
	default:
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
}

var addAutomationTask = worker.AddAutomationTask

func compileAutomationRule(table *basemanager.Table, rule basemanager.AutomationRule) (func(sqltypes.SQLRow) bool, error) {
	seen := make(map[string]bool, len(rule.ColumnKeys))
	for _, key := range rule.ColumnKeys {
		if column := table.ColumnsByKey[key]; column == nil || !column.CanUpdate() {
			return nil, fmt.Errorf("invalid column_keys entry %q", key)
		}
		if seen[key] {
			return nil, fmt.Errorf("duplicate column_keys entry %q", key)
		}
		seen[key] = true
	}
	if len(rule.Filters) == 0 {
		return func(sqltypes.SQLRow) bool { return true }, nil
	}
	condition, params, columns, err := formula.BuildAutomationCondition(table, rule)
	if err != nil {
		return nil, err
	}
	filter, err := optimizer.CompileTablePredicate(table, columns, condition, params)
	if err != nil {
		return nil, err
	}
	var chunked []string
	for _, column := range columns {
		if column.NeedChunk() {
			chunked = append(chunked, column.Key)
		}
	}
	return func(row sqltypes.SQLRow) bool {
		for _, key := range chunked {
			// A missing external chunk leaves a true placeholder, not a column value.
			if row.Get(key) == true {
				log.Warnf("missing chunk for automation rule %s column %s", rule.RuleID, key)
				return false
			}
		}
		kind, value, err := filter.Eval(row)
		if err != nil {
			log.Warnf("failed to evaluate automation rule %s", rule.RuleID)
			return false
		}
		return kind == sqltypes.KindBool && value == true
	}, nil
}

func insertOperation(replace bool) string {
	if replace {
		return "replace"
	}
	return "insert"
}

func prepareAutomationTask(ctx context.Context, table *basemanager.Table, tx kv.Txn, operation string) (context.Context, *basemanager.AutomationTask) {
	if option.Redis.Host == "" || tx != nil || table.Base.ID == utils.MetabaseUUID || table.Base.IsTemplate() {
		return ctx, nil
	}
	rules, err := table.ReadAutomationRuleSnapshot()
	if err != nil {
		log.Warnf("failed to read automation rules for base %s table %s: %v", table.Base.ID, table.Id, err)
		return ctx, nil
	}

	task := &basemanager.AutomationTask{BaseID: table.Base.ID, TableID: table.Id}
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		if err := rule.Validate(); err != nil {
			log.Warnf("invalid automation rule %s in base %s table %s: %v", rule.RuleID, table.Base.ID, table.Id, err)
			continue
		}
		// REPLACE may insert some rows and update others in the same write.
		events := rule.Events
		if operation != "replace" {
			if !slices.Contains(events, operation) {
				continue
			}
			events = []string{operation}
		}
		match, err := compileAutomationRule(table, rule)
		if err != nil {
			// Planner errors may contain filter values.
			log.Warnf("invalid filter or schema for automation rule %s in base %s table %s", rule.RuleID, table.Base.ID, table.Id)
			continue
		}
		for _, event := range events {
			task.Triggers = append(task.Triggers, basemanager.AutomationTrigger{
				RuleID: rule.RuleID, Event: event, ColumnKeys: rule.ColumnKeys, Match: match,
			})
		}
	}
	if len(task.Triggers) == 0 {
		return ctx, nil
	}
	return basemanager.WithAutomationTask(ctx, task), task
}

func enqueueAutomationTask(task *basemanager.AutomationTask) {
	if task == nil {
		return
	}
	task.Triggers = slices.DeleteFunc(task.Triggers, func(trigger basemanager.AutomationTrigger) bool {
		return len(trigger.RowPKs) == 0
	})
	// The worker only publishes IDs. Release predicates and their captured metadata.
	for i := range task.Triggers {
		task.Triggers[i].Match = nil
		task.Triggers[i].ColumnKeys = nil
	}
	if len(task.Triggers) != 0 {
		addAutomationTask(task)
	}
}
