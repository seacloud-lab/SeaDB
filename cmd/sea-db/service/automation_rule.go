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

	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser/ast"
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
	compileFilter := func() error {
		rule := basemanager.AutomationRule{TableID: table.Id, RuleID: req.RuleID, AutomationRuleDefinition: definition}
		if _, _, err := optimizer.CompileAutomationRuleFilter(table, rule); err != nil {
			return automationRuleFilterError{err}
		}
		return nil
	}
	if method == http.MethodPost || (method == http.MethodPut && definition.Enabled) {
		if err := compileFilter(); err != nil {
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
				if current.FilterConjunction == definition.FilterConjunction && sameAutomationFilters(current.Filters, definition.Filters) {
					return false, nil
				}
				return true, compileFilter()
			}
		}
		response, err = store.UpdateAutomationRule(table, req.RuleID, definition, validateCurrent)
	case http.MethodDelete:
		err = store.DeleteAutomationRule(table.Id, req.RuleID)
		response = map[string]bool{"success": true}
	}
	if err != nil {
		if (method == http.MethodPost || method == http.MethodPut) && (errors.Is(err, kv.ErrCrossBaseReadBusy) || kv.IsTxConflict(err)) {
			return &appError{Error: err, Message: "conflict with another transaction", Code: http.StatusConflict}
		}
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

type automationRuleFilterError struct{ error }

func (err automationRuleFilterError) Unwrap() error { return err.error }

func automationRuleAppError(err error) *appError {
	var filterErr automationRuleFilterError
	switch {
	case errors.As(err, &filterErr):
		return &appError{Error: filterErr.error, Message: filterErr.Error(), Code: http.StatusBadRequest}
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
	default:
		return &appError{Error: err, Message: "internal server error", Code: http.StatusInternalServerError}
	}
}

const (
	automationInsert = "insert"
	automationUpdate = "update"
)

var automationPublisher func([]basemanager.AutomationBatch)

// ConfigureAutomationPublisher must be called before serving requests. The
// publisher receives confirmed batches and must enqueue them without blocking.
func ConfigureAutomationPublisher(publish func([]basemanager.AutomationBatch)) {
	automationPublisher = publish
}

func withAutomationObserver(ctx context.Context, table *basemanager.Table, events ...string) context.Context {
	return loadAutomationObserver(ctx, table, automationPublisher, events...)
}

func prepareSQLAutomationObserver(ctx context.Context, table *basemanager.Table, events ...string) (context.Context, func()) {
	publish := automationPublisher
	if publish == nil {
		return ctx, nil
	}

	// The optimizer stores this context on the write operator. Bind the observer
	// only after planning and authorization succeed, before execution starts.
	planContext := &struct{ context.Context }{ctx}
	return planContext, func() {
		planContext.Context = loadAutomationObserver(ctx, table, publish, events...)
	}
}

func loadAutomationObserver(ctx context.Context, table *basemanager.Table, publish func([]basemanager.AutomationBatch), events ...string) context.Context {
	if publish == nil || table.Base.ID == utils.MetabaseUUID || table.Base.IsTemplate() {
		return ctx
	}
	rules, err := table.Base.ReadAutomationRuleSnapshot(table.Id)
	if err != nil {
		log.Warnf("failed to load automation rules for base %s table %s: %v", table.Base.ID, table.Id, err)
		return ctx
	}
	observer := compileAutomationObserver(table, rules, publish, events)
	if observer == nil {
		return ctx
	}
	return basemanager.WithAutomationRowObserver(ctx, observer)
}

type compiledAutomationRule struct {
	id      string
	check   ast.ExprNode
	columns []string
}

func compileAutomationObserver(table *basemanager.Table, rules []basemanager.AutomationRule, publish func([]basemanager.AutomationBatch), events []string) *basemanager.AutomationRowObserver {
	rulesByEvent := make(map[string][]compiledAutomationRule, len(events))
	columnsByEvent := make(map[string][]string, len(events))
	for _, rule := range rules {
		if !rule.Enabled || !slices.ContainsFunc(events, func(event string) bool { return slices.Contains(rule.Events, event) }) {
			continue
		}
		check, columns, err := optimizer.CompileAutomationRuleFilter(table, rule)
		if err != nil {
			// Planner errors can include filter values.
			log.Warnf("failed to compile automation rule %s for base %s table %s: invalid filter or incompatible table schema", rule.RuleID, table.Base.ID, table.Id)
			continue
		}
		compiled := compiledAutomationRule{id: rule.RuleID, check: check, columns: columns}
		for _, event := range events {
			if !slices.Contains(rule.Events, event) {
				continue
			}
			rulesByEvent[event] = append(rulesByEvent[event], compiled)
			for _, key := range columns {
				if !slices.Contains(columnsByEvent[event], key) {
					columnsByEvent[event] = append(columnsByEvent[event], key)
				}
			}
		}
	}
	if len(rulesByEvent) == 0 {
		return nil
	}

	baseID, tableID := table.Base.ID, table.Id
	return &basemanager.AutomationRowObserver{
		RefColumns: func(event string) []string { return columnsByEvent[event] },
		Match: func(event string, row sqltypes.SQLRow) []string {
			var ids []string
			for _, rule := range rulesByEvent[event] {
				// A failed read is not SQL NULL. Storage has already logged the column error.
				if _, err := row.GetColumns(rule.columns); err != nil {
					continue
				}
				if rule.check == nil {
					ids = append(ids, rule.id)
					continue
				}
				kind, value, err := rule.check.Eval(row)
				if err != nil {
					log.Warnf("failed to evaluate automation rule %s for base %s table %s event %s", rule.id, baseID, tableID, event)
					continue
				}
				if matched, _ := value.(bool); kind == sqltypes.KindBool && matched {
					ids = append(ids, rule.id)
				}
			}
			return ids
		},
		OnCommit: publish,
	}
}
