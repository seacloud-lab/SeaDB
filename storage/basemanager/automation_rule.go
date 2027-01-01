package basemanager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"slices"
	"time"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/google/uuid"
)

// FoundationDB limits each value to 100,000 bytes.
const automationRuleValueLimit = 100_000

var (
	ErrAutomationRuleNotExist          = errors.New("automation rule not found")
	ErrInvalidAutomationRuleID         = errors.New("invalid rule_id")
	ErrAutomationRuleConditionsChanged = errors.New("automation rule conditions changed")
	ErrAutomationRuleValueLimit        = fmt.Errorf("automation rule exceeds the %d byte value limit", automationRuleValueLimit)
)

type AutomationRule struct {
	TableID           string             `json:"table_id"`
	RuleID            string             `json:"rule_id,omitempty"`
	Name              string             `json:"name"`
	Enabled           bool               `json:"enabled"`
	Events            []string           `json:"events"`
	ColumnKeys        []string           `json:"column_keys,omitempty"`
	FilterConjunction string             `json:"filter_conjunction"`
	Filters           []AutomationFilter `json:"filters"`
}

type AutomationFilter struct {
	ColumnKey          string          `json:"column_key"`
	FilterPredicate    string          `json:"filter_predicate"`
	FilterTerm         json.RawMessage `json:"filter_term,omitempty"`
	FilterTermModifier string          `json:"filter_term_modifier,omitempty"`
}

func (rule AutomationRule) Validate() error {
	if rule.Name == "" {
		return errors.New("name must not be empty")
	}
	if len(rule.Events) == 0 {
		return errors.New("events must not be empty")
	}
	seen := make(map[string]bool, len(rule.Events))
	for _, event := range rule.Events {
		if event != "insert" && event != "update" {
			return fmt.Errorf("invalid event %q", event)
		}
		if seen[event] {
			return fmt.Errorf("duplicate event %q", event)
		}
		seen[event] = true
	}
	if rule.FilterConjunction != "and" && rule.FilterConjunction != "or" {
		return errors.New(`filter_conjunction must be "and" or "or"`)
	}
	if rule.Filters == nil {
		return errors.New("filters must be an array")
	}
	return nil
}

func automationRuleKey(ruleID string) ([]byte, error) {
	id, err := uuid.Parse(ruleID)
	if err != nil || id.String() != ruleID {
		return nil, ErrInvalidAutomationRuleID
	}
	return append([]byte{autoRuleKeyFlag}, id[:]...), nil
}

func (rule AutomationRule) encode() ([]byte, error) {
	rule.RuleID = "" // Stored in the key.
	value, err := json.Marshal(rule)
	if err != nil {
		return nil, err
	}
	// Reserve one byte to disable an enabled rule ("false" is longer than "true").
	if len(value) > automationRuleValueLimit || (rule.Enabled && len(value) == automationRuleValueLimit) {
		return nil, ErrAutomationRuleValueLimit
	}
	return value, nil
}

func (table *Table) CreateAutomationRule(rule *AutomationRule) error {
	id, err := uuid.NewRandom()
	if err != nil {
		return err
	}
	rule.TableID = table.Id
	rule.RuleID = id.String()
	value, err := rule.encode()
	if err != nil {
		return err
	}
	return table.Base.kv.Set(append([]byte{autoRuleKeyFlag}, id[:]...), value)
}

func (table *Table) readAutomationRule(tx kv.Txn, key []byte) (AutomationRule, error) {
	var rule AutomationRule
	value, found, err := tx.Get(key)
	if err != nil {
		return rule, err
	}
	if !found {
		return rule, ErrAutomationRuleNotExist
	}
	if err := json.Unmarshal(value, &rule); err != nil {
		return rule, err
	}
	if rule.TableID != table.Id {
		return AutomationRule{}, ErrAutomationRuleNotExist
	}
	return rule, nil
}

func (rule AutomationRule) sameConditions(other AutomationRule) bool {
	return slices.Equal(rule.ColumnKeys, other.ColumnKeys) && rule.FilterConjunction == other.FilterConjunction &&
		slices.EqualFunc(rule.Filters, other.Filters, func(a, b AutomationFilter) bool {
			return a.ColumnKey == b.ColumnKey && a.FilterPredicate == b.FilterPredicate &&
				a.FilterTermModifier == b.FilterTermModifier && sameAutomationFilterTerms(a.FilterTerm, b.FilterTerm)
		})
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
		a, okA := new(big.Rat).SetString(leftNumber.String())
		b, okB := new(big.Rat).SetString(rightNumber.String())
		return okA && okB && a.Cmp(b) == 0
	}
	return reflect.DeepEqual(leftTerm, rightTerm)
}

func (table *Table) UpdateAutomationRule(rule AutomationRule, requireSameConditions bool) error {
	key, err := automationRuleKey(rule.RuleID)
	if err != nil {
		return err
	}
	rule.TableID = table.Id
	value, err := rule.encode()
	if err != nil {
		return err
	}
	tx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer tx.Close()
	current, err := table.readAutomationRule(tx, key)
	if err != nil {
		return err
	}
	if requireSameConditions && !current.sameConditions(rule) {
		return ErrAutomationRuleConditionsChanged
	}
	tx.Set(key, value)
	return tx.Commit()
}

func (table *Table) DeleteAutomationRule(ruleID string) error {
	key, err := automationRuleKey(ruleID)
	if err != nil {
		return err
	}
	tx, err := table.Base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer tx.Close()
	if _, err := table.readAutomationRule(tx, key); err != nil {
		return err
	}
	tx.Delete(key)
	return tx.Commit()
}

func (table *Table) ReadAutomationRuleSnapshot() ([]AutomationRule, error) {
	tx, err := table.Base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer tx.Close()
	rules := make([]AutomationRule, 0)
	it := tx.Scan([]byte{autoRuleKeyFlag}, nil, false)
	for key, value := range it.Range() {
		var rule AutomationRule
		if err := json.Unmarshal(value, &rule); err != nil {
			return nil, err
		}
		if rule.TableID != table.Id {
			continue
		}
		id, err := uuid.FromBytes(key[1:])
		if err != nil {
			return nil, err
		}
		rule.RuleID = id.String()
		rules = append(rules, rule)
	}
	return rules, it.Error()
}

// Each request or statement matches at most this many candidate writes.
const automationCandidateLimit = 200

type AutomationTask struct {
	BaseID, TableID string
	Triggers        []AutomationTrigger
	candidates      int
}

type AutomationTrigger struct {
	RuleID, Event string
	RowPKs        []uint64
	ColumnKeys    []string
	Match         func(sqltypes.SQLRow) bool
}

type automationTaskKey struct{}

func WithAutomationTask(ctx context.Context, task *AutomationTask) context.Context {
	return context.WithValue(ctx, automationTaskKey{}, task)
}

func automationTask(ctx context.Context) *AutomationTask {
	task, _ := ctx.Value(automationTaskKey{}).(*AutomationTask)
	return task
}

type automationWrittenRow struct{ sqltypes.SQLRow }

func (row automationWrittenRow) Get(key string) any {
	value := row.SQLRow.Get(key)
	// The Unix epoch encodes as an empty protobuf Timestamp, which reads back as NULL.
	if t, ok := sqltypes.GetRealTime(value); ok {
		if t.Equal(time.Unix(0, 0)) {
			return nil
		}
		return t.Local()
	}
	return value
}

func (task *AutomationTask) addRow(pk uint64, oldRow, newRow sqltypes.SQLRow, values sqltypes.Row) {
	if task == nil || task.candidates >= automationCandidateLimit {
		return
	}
	event := "insert"
	if oldRow != nil {
		event = "update"
	}

	counted := false
	written := automationWrittenRow{newRow}
	for i := range task.Triggers {
		trigger := &task.Triggers[i]
		if trigger.Event != event || (event == "update" && !trigger.watches(values)) {
			continue
		}
		// Count a write once, before evaluating any of its matching rules.
		if !counted {
			task.candidates++
			counted = true
		}
		if trigger.Match(written) {
			trigger.RowPKs = append(trigger.RowPKs, pk)
		}
	}
}

func (trigger *AutomationTrigger) watches(values sqltypes.Row) bool {
	for _, key := range trigger.ColumnKeys {
		if _, ok := values[key]; ok {
			return true
		}
	}
	return len(trigger.ColumnKeys) == 0
}
