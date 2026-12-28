package basemanager

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/google/uuid"
)

// FoundationDB limits each value to 100,000 bytes.
const automationRuleValueLimit = 100_000

var (
	ErrAutomationRuleNotExist      = errors.New("automation rule not found")
	ErrInvalidAutomationRuleID     = errors.New("invalid rule_id")
	ErrInvalidAutomationTableID    = errors.New("invalid table_id")
	ErrAutomationRuleValueLimit    = fmt.Errorf("automation rule exceeds the %d byte value limit", automationRuleValueLimit)
	ErrAutomationRuleSchemaChanged = errors.New("table schema changed while saving automation rule")
)

type AutomationRule struct {
	TableID string `json:"table_id"`
	RuleID  string `json:"rule_id"`
	AutomationRuleDefinition
}

type AutomationRuleDefinition struct {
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

func (rule AutomationRuleDefinition) Validate() error {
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

// Both KV drivers prepend the configured namespace, a discriminator byte and
// a uint32 base key. FoundationDB has the smaller key limit (10,000 bytes).
const automationRuleKeyLimit = 10000
const automationRuleBasePrefixSize = 5
const automationRuleTablePrefixSize = 3

func ValidateAutomationRuleTableID(tableID string) error {
	if len(tableID) == 0 || len(tableID) > math.MaxUint16 ||
		len(option.Storage.KeyPrefix)+automationRuleBasePrefixSize+automationRuleTablePrefixSize+len(tableID)+len(uuid.UUID{}) > automationRuleKeyLimit {
		return ErrInvalidAutomationTableID
	}
	return nil
}

func automationRuleTablePrefix(tableID string) ([]byte, error) {
	if err := ValidateAutomationRuleTableID(tableID); err != nil {
		return nil, err
	}
	prefix := make([]byte, 1, automationRuleTablePrefixSize+len(tableID)+len(uuid.UUID{}))
	prefix[0] = autoRuleKeyFlag
	prefix = binary.BigEndian.AppendUint16(prefix, uint16(len(tableID)))
	return append(prefix, tableID...), nil
}

func parseAutomationRuleID(ruleID string) (uuid.UUID, error) {
	id, err := uuid.Parse(ruleID)
	if err != nil || id.String() != ruleID {
		return uuid.Nil, ErrInvalidAutomationRuleID
	}
	return id, nil
}

func ValidateAutomationRuleID(ruleID string) error {
	_, err := parseAutomationRuleID(ruleID)
	return err
}

// CreateAutomationRule saves a rule validated against the loaded table.
func (base *Base) CreateAutomationRule(table *Table, definition AutomationRuleDefinition) (AutomationRule, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return AutomationRule{}, err
	}
	rule := AutomationRule{TableID: table.Id, RuleID: id.String(), AutomationRuleDefinition: definition}
	if err := base.writeAutomationRule(table.Id, id, &definition, false, table, nil); err != nil {
		return AutomationRule{}, err
	}
	return rule, nil
}

// UpdateAutomationRule runs validateCurrent, if supplied, against the rule read
// in the write transaction. The callback reports whether it compiled the filter.
func (base *Base) UpdateAutomationRule(table *Table, ruleID string, definition AutomationRuleDefinition, validateCurrent func(AutomationRuleDefinition) (bool, error)) (AutomationRule, error) {
	id, err := parseAutomationRuleID(ruleID)
	if err != nil {
		return AutomationRule{}, err
	}
	if err := base.writeAutomationRule(table.Id, id, &definition, true, table, validateCurrent); err != nil {
		return AutomationRule{}, err
	}
	return AutomationRule{TableID: table.Id, RuleID: ruleID, AutomationRuleDefinition: definition}, nil
}

func (base *Base) DeleteAutomationRule(tableID, ruleID string) error {
	id, err := parseAutomationRuleID(ruleID)
	if err != nil {
		return err
	}
	return base.writeAutomationRule(tableID, id, nil, true, nil, nil)
}

func (base *Base) writeAutomationRule(tableID string, id uuid.UUID, definition *AutomationRuleDefinition, mustExist bool, table *Table, validateCurrent func(AutomationRuleDefinition) (bool, error)) error {
	prefix, err := automationRuleTablePrefix(tableID)
	if err != nil {
		return err
	}
	key := append(prefix, id[:]...)
	var value []byte
	if definition != nil {
		if err := definition.Validate(); err != nil {
			return err
		}
		value, err = json.Marshal(definition)
		if err != nil {
			return fmt.Errorf("failed to encode automation rule: %w", err)
		}
		if err := checkAutomationRuleValueLimit(value, definition.Enabled); err != nil {
			return err
		}
	}

	tx, err := base.kv.NewWTX()
	if err != nil {
		return err
	}
	defer tx.Close()

	tableValue, err := readAutomationRuleTable(tx, tableID)
	if err != nil {
		return err
	}
	needsSchemaCheck := table != nil
	if mustExist {
		current, exists, err := tx.Get(key)
		if err != nil {
			return err
		}
		if !exists {
			return ErrAutomationRuleNotExist
		}
		if validateCurrent != nil {
			rule, err := decodeAutomationRule(tableID, id[:], current)
			if err != nil {
				return err
			}
			needsSchemaCheck, err = validateCurrent(rule.AutomationRuleDefinition)
			if err != nil {
				return err
			}
		}
	}
	if needsSchemaCheck {
		if tableMetadataHash(tableValue) != table.Hash {
			return ErrAutomationRuleSchemaChanged
		}
		if table.IsBoundTable() {
			templateBase, err := base.getTemplateBase(table.TemplateBaseID)
			if err != nil {
				return err
			}
			key := append([]byte{tableKeyFlag}, table.TemplateTableID...)
			templateValue, found, err := templateBase.kv.Get(key)
			if err != nil {
				return err
			}
			if !found || tableMetadataHash(templateValue) != table.templateHash {
				return ErrAutomationRuleSchemaChanged
			}
		}
	}
	if definition == nil {
		tx.Delete(key)
	} else {
		tx.Set(key, value)
	}
	return tx.Commit()
}

func checkAutomationRuleValueLimit(value []byte, enabled bool) error {
	size := len(value)
	if enabled {
		// Leave room to disable the rule: JSON false is one byte longer than true.
		size += len("false") - len("true")
	}
	if size > automationRuleValueLimit {
		return ErrAutomationRuleValueLimit
	}
	return nil
}

// ReadAutomationRuleSnapshot uses a fresh read transaction instead of the
// caller's table cache or write transaction. A deleted table has no snapshot.
func (base *Base) ReadAutomationRuleSnapshot(tableID string) ([]AutomationRule, error) {
	prefix, err := automationRuleTablePrefix(tableID)
	if err != nil {
		return nil, err
	}
	tx, err := base.NewReadTx()
	if err != nil {
		return nil, err
	}
	defer tx.Close()

	if _, err := readAutomationRuleTable(tx, tableID); err != nil {
		return nil, err
	}
	rules := make([]AutomationRule, 0)
	it := tx.Scan(prefix, nil, false)
	for key, value := range it.Range() {
		rule, err := decodeAutomationRule(tableID, key[len(prefix):], value)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return rules, nil
}

func decodeAutomationRule(tableID string, idBytes, value []byte) (AutomationRule, error) {
	id, err := uuid.FromBytes(idBytes)
	if err != nil {
		return AutomationRule{}, fmt.Errorf("invalid automation rule key: %w", err)
	}
	rule := AutomationRule{TableID: tableID, RuleID: id.String()}
	if err := json.Unmarshal(value, &rule.AutomationRuleDefinition); err != nil {
		return AutomationRule{}, fmt.Errorf("failed to decode automation rule %s: %w", id, err)
	}
	return rule, nil
}

func readAutomationRuleTable(tx kv.Txn, tableID string) ([]byte, error) {
	value, exists, err := tx.Get(append([]byte{tableKeyFlag}, tableID...))
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrTableNotExist
	}
	var table struct {
		IsDeleted bool `json:"is_deleted"`
	}
	if err := json.Unmarshal(value, &table); err != nil {
		return nil, fmt.Errorf("failed to decode table metadata: %w", err)
	}
	if table.IsDeleted {
		return nil, ErrTableNotExist
	}
	return value, nil
}

type AutomationBatch struct {
	BaseID, TableID, RuleID, Event string
	RowPKs                         []uint64
}

// AutomationTask collects matches for one API request or SQL statement.
type AutomationTask struct {
	Triggers  []AutomationTrigger
	Remaining int
	Dropped   int
}

type AutomationTrigger struct {
	AutomationBatch
	ColumnKeys []string
	Match      func(sqltypes.SQLRow) bool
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
	if t, ok := value.(time.Time); ok && t.Equal(time.Unix(0, 0)) {
		return nil
	}
	return value
}

func (task *AutomationTask) addRow(pk uint64, oldRow, newRow sqltypes.SQLRow, values sqltypes.Row) {
	if task == nil {
		return
	}
	event := "insert"
	if oldRow != nil {
		event = "update"
	}

	var written sqltypes.SQLRow = automationWrittenRow{newRow}
	for i := range task.Triggers {
		trigger := &task.Triggers[i]
		if trigger.Event != event {
			continue
		}
		if oldRow != nil && !trigger.watchesChange(oldRow, written, values) {
			continue
		}
		if !trigger.Match(written) {
			continue
		}
		if task.Remaining == 0 {
			task.Dropped++
			continue
		}
		task.Remaining--
		trigger.RowPKs = append(trigger.RowPKs, pk)
	}
}

func (trigger *AutomationTrigger) watchesChange(oldRow, written sqltypes.SQLRow, values sqltypes.Row) bool {
	for _, key := range trigger.ColumnKeys {
		if _, ok := values[key]; !ok {
			continue
		}
		old := oldRow.Get(key)
		value := written.Get(key)
		if sqltypes.CompareAscNF(old, value) != 0 {
			return true
		}
		// SQL comparison can round large integers when comparing different list kinds.
		before, _ := old.(*sqltypes.SQLSlice)
		after, _ := value.(*sqltypes.SQLSlice)
		if before != nil && after != nil && len(before.Elements) != 0 && before.ElmtKind != after.ElmtKind {
			return true
		}
	}
	return len(trigger.ColumnKeys) == 0
}
