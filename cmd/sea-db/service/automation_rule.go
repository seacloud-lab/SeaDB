package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
	"github.com/seafileltd/sea-db/utils"

	"github.com/gorilla/mux"
	log "github.com/sirupsen/logrus"
)

type automationRuleRequest struct {
	TableID   json.RawMessage `json:"table_id"`
	TableName json.RawMessage `json:"table_name"`
	RuleID    string          `json:"rule_id"`
	Enabled   *bool           `json:"enabled"`
	basemanager.AutomationRuleDefinition
}

type automationRuleListResponse struct {
	Rules []basemanager.AutomationRule `json:"rules"`
}

type automationRuleStore interface {
	CreateAutomationRule(*basemanager.Table, basemanager.AutomationRuleDefinition) (basemanager.AutomationRule, error)
	ReadAutomationRuleSnapshot(string) ([]basemanager.AutomationRule, error)
	UpdateAutomationRule(*basemanager.Table, string, basemanager.AutomationRuleDefinition, func(basemanager.AutomationRuleDefinition) (bool, error)) (basemanager.AutomationRule, error)
	DeleteAutomationRule(string, string) error
}

func automationRulesCB(w http.ResponseWriter, r *http.Request) *appError {
	baseID := mux.Vars(r)["dtable-uuid"]
	if baseID == utils.MetabaseUUID {
		return &appError{Message: "automation rules are not supported in metabase", Code: http.StatusForbidden}
	}
	tableID, tableName, req, err := readAutomationRuleRequest(r)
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
	return serveAutomationRuleRequest(w, r.Method, user, table, req, base)
}

func serveAutomationRuleRequest(w http.ResponseWriter, method string, user *utils.UserInfo, table *basemanager.Table, req automationRuleRequest, store automationRuleStore) *appError {
	if !user.CanManageTableSchema(table.Name) {
		return &appError{Message: "permission denied", Code: http.StatusForbidden}
	}

	definition := req.AutomationRuleDefinition
	validateDefinition := func() error {
		rule := basemanager.AutomationRule{TableID: table.Id, RuleID: req.RuleID, AutomationRuleDefinition: definition}
		if _, err := compileAutomationRule(table, rule); err != nil {
			return automationRuleValidationError{err}
		}
		return nil
	}
	if method == http.MethodPost || (method == http.MethodPut && definition.Enabled) {
		if err := validateDefinition(); err != nil {
			return automationRuleAppError(err)
		}
	}

	var response any
	var err error
	switch method {
	case http.MethodPost:
		response, err = store.CreateAutomationRule(table, definition)
	case http.MethodGet:
		var rules []basemanager.AutomationRule
		rules, err = store.ReadAutomationRuleSnapshot(table.Id)
		response = automationRuleListResponse{Rules: rules}
	case http.MethodPut:
		var validateCurrent func(basemanager.AutomationRuleDefinition) (bool, error)
		if !definition.Enabled {
			validateCurrent = func(current basemanager.AutomationRuleDefinition) (bool, error) {
				if slices.Equal(current.ColumnKeys, definition.ColumnKeys) && current.FilterConjunction == definition.FilterConjunction &&
					sameAutomationFilters(current.Filters, definition.Filters) {
					return false, nil
				}
				return true, validateDefinition()
			}
		}
		response, err = store.UpdateAutomationRule(table, req.RuleID, definition, validateCurrent)
	case http.MethodDelete:
		err = store.DeleteAutomationRule(table.Id, req.RuleID)
		response = map[string]bool{"success": true}
	}
	if err != nil {
		return automationRuleAppError(err)
	}

	data, err := json.Marshal(response)
	if err != nil {
		return automationRuleAppError(err)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
	return nil
}

func readAutomationRuleRequest(r *http.Request) (string, string, automationRuleRequest, error) {
	var tableID, tableName string
	var req automationRuleRequest
	var hasID, hasName bool
	if r.Method == http.MethodGet {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			return "", "", req, errors.New("invalid query parameters")
		}
		ids, names := query["table_id"], query["table_name"]
		if len(ids) > 1 || len(names) > 1 {
			return "", "", req, errors.New("table_id and table_name cannot be repeated")
		}
		hasID, hasName = len(ids) == 1, len(names) == 1
		tableID, tableName = query.Get("table_id"), query.Get("table_name")
	} else {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return "", "", req, fmt.Errorf("failed to read automation rule request: %w", err)
		}
		if !utf8.Valid(body) || json.Unmarshal(body, &req) != nil {
			return "", "", req, errors.New("invalid automation rule request JSON")
		}
		hasID, hasName = req.TableID != nil, req.TableName != nil
		if hasID {
			if err := json.Unmarshal(req.TableID, &tableID); err != nil || tableID == "" {
				return "", "", req, basemanager.ErrInvalidAutomationTableID
			}
		}
		if hasName {
			if err := json.Unmarshal(req.TableName, &tableName); err != nil || tableName == "" {
				return "", "", req, errors.New("invalid table_name")
			}
		}
	}
	if hasID == hasName {
		return "", "", req, errors.New("provide exactly one of table_id and table_name")
	}
	if hasID {
		if err := basemanager.ValidateAutomationRuleTableID(tableID); err != nil {
			return "", "", req, err
		}
	} else if tableName == "" {
		return "", "", req, errors.New("invalid table_name")
	}

	if r.Method == http.MethodPut || r.Method == http.MethodDelete {
		if err := basemanager.ValidateAutomationRuleID(req.RuleID); err != nil {
			return "", "", req, err
		}
	}
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		if req.Enabled == nil {
			return "", "", req, errors.New("enabled must be a boolean")
		}
		req.AutomationRuleDefinition.Enabled = *req.Enabled
		if err := req.AutomationRuleDefinition.Validate(); err != nil {
			return "", "", req, err
		}
	}
	return tableID, tableName, req, nil
}

func sameAutomationFilters(left, right []basemanager.AutomationFilter) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i].ColumnKey != right[i].ColumnKey || left[i].FilterPredicate != right[i].FilterPredicate ||
			left[i].FilterTermModifier != right[i].FilterTermModifier || !sameAutomationFilterTerms(left[i].FilterTerm, right[i].FilterTerm) {
			return false
		}
	}
	return true
}

func sameAutomationFilterTerms(left, right json.RawMessage) bool {
	if bytes.Equal(left, right) {
		return true
	}
	if len(left) == 0 || len(right) == 0 {
		return false
	}
	decode := func(raw json.RawMessage) (any, error) {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var term any
		err := decoder.Decode(&term)
		return term, err
	}
	leftTerm, err := decode(left)
	if err != nil {
		return false
	}
	rightTerm, err := decode(right)
	if err != nil {
		return false
	}
	leftNumber, leftNumeric := leftTerm.(json.Number)
	rightNumber, rightNumeric := rightTerm.(json.Number)
	if leftNumeric && rightNumeric {
		leftNegative, leftDigits, leftScale := normalizeAutomationFilterNumber(leftNumber)
		rightNegative, rightDigits, rightScale := normalizeAutomationFilterNumber(rightNumber)
		return leftNegative == rightNegative && leftDigits == rightDigits && leftScale.Cmp(rightScale) == 0
	}
	return reflect.DeepEqual(leftTerm, rightTerm)
}

// normalizeAutomationFilterNumber keeps the decimal scale separate so large
// exponents do not expand the digits. The JSON decoder validates the number.
func normalizeAutomationFilterNumber(number json.Number) (bool, string, *big.Int) {
	mantissa, negative := strings.CutPrefix(number.String(), "-")
	var exponent string
	if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
		mantissa, exponent = mantissa[:i], mantissa[i+1:]
	}
	integer, fraction, _ := strings.Cut(mantissa, ".")
	digits := strings.TrimLeft(integer+fraction, "0")
	scale := new(big.Int)
	if digits == "" {
		return false, "", scale
	}
	if exponent != "" {
		scale.SetString(exponent, 10)
	}
	significant := strings.TrimRight(digits, "0")
	scale.Add(scale, big.NewInt(int64(len(digits)-len(significant)-len(fraction))))
	return negative, significant, scale
}

type automationRuleValidationError struct{ error }

func (err automationRuleValidationError) Unwrap() error { return err.error }

func automationRuleAppError(err error) *appError {
	var validationErr automationRuleValidationError
	switch {
	case errors.As(err, &validationErr):
		return &appError{Error: validationErr.error, Message: validationErr.Error(), Code: http.StatusBadRequest}
	case errors.Is(err, basemanager.ErrInvalidAutomationTableID), errors.Is(err, basemanager.ErrInvalidAutomationRuleID), errors.Is(err, basemanager.ErrAutomationRuleValueLimit):
		return &appError{Error: err, Message: err.Error(), Code: http.StatusBadRequest}
	case errors.Is(err, basemanager.ErrBaseNotExist):
		return &appError{Error: err, Message: "base not found", Code: http.StatusNotFound}
	case errors.Is(err, basemanager.ErrTableNotExist):
		return &appError{Error: err, Message: "table not found", Code: http.StatusNotFound}
	case errors.Is(err, basemanager.ErrAutomationRuleNotExist):
		return &appError{Error: err, Message: "automation rule not found", Code: http.StatusNotFound}
	case errors.Is(err, basemanager.ErrAutomationRuleSchemaChanged):
		return &appError{Error: err, Message: basemanager.ErrAutomationRuleSchemaChanged.Error(), Code: http.StatusConflict}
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
	filter, columns, err := optimizer.CompileAutomationRuleFilter(table, rule)
	if err != nil {
		return nil, err
	}
	chunked := slices.DeleteFunc(columns, func(key string) bool {
		return !table.ColumnsByKey[key].NeedChunk()
	})
	return func(row sqltypes.SQLRow) bool {
		if filter == nil {
			return true
		}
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

func prepareAutomationTask(ctx context.Context, table *basemanager.Table, tx kv.Txn) (context.Context, *basemanager.AutomationTask) {
	if option.Redis.Host == "" || tx != nil || table.Base.ID == utils.MetabaseUUID || table.Base.IsTemplate() {
		return ctx, nil
	}
	rules, err := table.Base.ReadAutomationRuleSnapshot(table.Id)
	if err != nil {
		log.Warnf("failed to read automation rules for base %s table %s: %v", table.Base.ID, table.Id, err)
		return ctx, nil
	}

	task := basemanager.AutomationTask{Remaining: worker.AutomationQueueCapacity}
	for _, rule := range rules {
		if !rule.Enabled {
			continue
		}
		match, err := compileAutomationRule(table, rule)
		if err != nil {
			// Planner errors may contain filter values.
			log.Warnf("invalid filter or schema for automation rule %s in base %s table %s", rule.RuleID, table.Base.ID, table.Id)
			continue
		}
		for _, event := range rule.Events {
			task.Triggers = append(task.Triggers, basemanager.AutomationTrigger{
				AutomationBatch: basemanager.AutomationBatch{BaseID: table.Base.ID, TableID: table.Id, RuleID: rule.RuleID, Event: event},
				ColumnKeys:      rule.ColumnKeys, Match: match,
			})
		}
	}
	if len(task.Triggers) == 0 {
		return ctx, nil
	}
	return basemanager.WithAutomationTask(ctx, &task), &task
}

func enqueueAutomationTask(task *basemanager.AutomationTask) {
	if task == nil {
		return
	}
	if task.Dropped > 0 {
		trigger := task.Triggers[0]
		log.Warnf("automation task capacity reached for base %s table %s: dropped %d row events", trigger.BaseID, trigger.TableID, task.Dropped)
	}
	var batches []basemanager.AutomationBatch
	for _, trigger := range task.Triggers {
		if len(trigger.RowPKs) != 0 {
			batches = append(batches, trigger.AutomationBatch)
		}
	}
	if len(batches) != 0 {
		addAutomationTask(batches)
	}
}
