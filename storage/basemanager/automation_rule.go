package basemanager

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/storage/kv"

	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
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
			templateValue, found, release, err := kv.GetFromBase(tx, templateBase.kv, key)
			if release != nil {
				defer release()
			}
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
	tx, err := base.kv.NewFixedRTX()
	if err != nil {
		return nil, err
	}
	defer tx.Close()

	if err := checkAutomationRuleTable(tx, tableID); err != nil {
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
	slices.SortFunc(rules, func(a, b AutomationRule) int { return strings.Compare(a.RuleID, b.RuleID) })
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

func checkAutomationRuleTable(tx kv.Txn, tableID string) error {
	_, err := readAutomationRuleTable(tx, tableID)
	return err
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

const (
	automationBatchSize       = 200
	automationSegmentCapacity = 1000
)

type AutomationBatch struct {
	BaseID, TableID, RuleID, Event string
	RowPKs                         []uint64
}

// AutomationRowObserver is scoped to one request or SQL statement. Match must
// use GetColumns for each rule's referenced keys: a read error is not SQL NULL
// and must skip only rules that depend on the failed column. OnCommit receives
// only confirmed batches and must not block on publication.
type AutomationRowObserver struct {
	RefColumns func(event string) []string
	Match      func(event string, row sqltypes.SQLRow) []string
	OnCommit   func([]AutomationBatch)
}

type automationObserverKey struct{}

func WithAutomationRowObserver(ctx context.Context, observer *AutomationRowObserver) context.Context {
	return context.WithValue(ctx, automationObserverKey{}, observer)
}

func automationRowObserver(ctx context.Context) *AutomationRowObserver {
	observer, _ := ctx.Value(automationObserverKey{}).(*AutomationRowObserver)
	return observer
}

type automationReadRow struct {
	*sqltypes.KVRow
	readErrors map[string]error
}

func (row *automationReadRow) GetColumns(keys []string) ([]any, error) {
	for _, key := range keys {
		if err := row.readErrors[key]; err != nil {
			return nil, err
		}
	}
	return row.KVRow.GetColumns(keys)
}

func (row *automationReadRow) Get(key string) any {
	if err := row.readErrors[key]; err != nil {
		return err
	}
	return row.KVRow.Get(key)
}

func (row *automationReadRow) GetWithoutCache(key string) any { return row.Get(key) }
func (row *automationReadRow) Gets(_ int, key string) any     { return row.Get(key) }

// writtenChunks restricts reuse to the columns actually written. A nil map
// means the entire group was written by the insert or replacement.
func (table *Table) observeAutomationRow(wtx kv.WTX, observer *AutomationRowObserver, event string, pk uint64, rowVal []byte, group *ChunkGroup, writtenChunks map[string]struct{}) {
	if observer == nil {
		return
	}
	lifecycle, supported := wtx.(kv.SegmentPostCommitter)
	if !supported {
		return
	}
	if status, ok := wtx.(interface{ PendingWriteError() error }); ok && status.PendingWriteError() != nil {
		return
	}

	row := &automationReadRow{KVRow: sqltypes.NewKVRow(pk, rowVal, table.rowMeta)}
	for _, column := range observer.RefColumns(event) {
		values, err := row.KVRow.GetColumns([]string{column})
		if err == nil {
			value := values[0]
			if _, chunkable := table.rowMeta.ChunkedColumnIndex[column]; chunkable && value == true {
				var pending [][]byte
				_, changed := writtenChunks[column]
				if group != nil && (writtenChunks == nil || changed) {
					for _, chunk := range group.Chunks {
						if chunk.ColumnKey == column {
							pending = append(pending, chunk.Data)
						}
					}
				}
				value, err = table.readAutomationChunk(wtx, column, pk, pending)
			}
			if err == nil {
				row.Set(column, value)
			}
		}
		if err != nil {
			if row.readErrors == nil {
				row.readErrors = make(map[string]error)
			}
			row.readErrors[column] = fmt.Errorf("failed to read automation column %s: %w", column, err)
			log.Warnf("failed to read automation value for base %s table %s event %s column %s: %v", table.Base.ID, table.Id, event, column, err)
		}
	}

	rules := observer.Match(event, row)
	if len(rules) == 0 {
		return
	}
	segment := lifecycle.SegmentPostCommitState(func() (any, func()) {
		segment := new(automationSegment)
		return segment, segment.publish
	}).(*automationSegment)
	if dropped := segment.add(observer, table.Base.ID, table.Id, event, pk, rules); dropped > 0 {
		log.Warnf("automation transaction segment full for base %s table %s: dropped %d row events", table.Base.ID, table.Id, dropped)
	}
}

func (table *Table) readAutomationChunk(wtx kv.WTX, column string, pk uint64, pending [][]byte) (any, error) {
	if len(pending) == 0 {
		reader, ok := wtx.(kv.SegmentSnapshotReader)
		if !ok {
			return nil, fmt.Errorf("write transaction does not support snapshot reads")
		}
		chunks, err := reader.GetSnapshotPrefixValues([][]byte{makeChunkPrefixKey(table.Id, column, pk)})
		if err != nil {
			return nil, err
		}
		pending = chunks[0]
	}
	value, err := readChunks(table.rowSchema.Messages().ByName("Value"), pending)
	if err == nil && value == nil {
		return nil, fmt.Errorf("external chunks missing")
	}
	return value, err
}

type automationGroup struct {
	observer                       *AutomationRowObserver
	baseID, tableID, ruleID, event string
}

type automationRowEvent struct {
	group automationGroup
	pk    uint64
}

type automationSegment struct {
	events []automationRowEvent
}

func (segment *automationSegment) add(observer *AutomationRowObserver, baseID, tableID, event string, pk uint64, rules []string) int {
	count := min(len(rules), automationSegmentCapacity-len(segment.events))
	for _, rule := range rules[:count] {
		group := automationGroup{observer: observer, baseID: baseID, tableID: tableID, ruleID: rule, event: event}
		segment.events = append(segment.events, automationRowEvent{group: group, pk: pk})
	}
	return len(rules) - count
}

func (segment *automationSegment) publish() {
	var groups []automationGroup
	keysByGroup := make(map[automationGroup][]uint64)
	for _, item := range segment.events {
		if _, seen := keysByGroup[item.group]; !seen {
			groups = append(groups, item.group)
		}
		keysByGroup[item.group] = append(keysByGroup[item.group], item.pk)
	}
	segment.events = nil

	var observers []*AutomationRowObserver
	batchesByObserver := make(map[*AutomationRowObserver][]AutomationBatch)
	for _, group := range groups {
		if _, seen := batchesByObserver[group.observer]; !seen {
			observers = append(observers, group.observer)
		}
		for keys := range slices.Chunk(keysByGroup[group], automationBatchSize) {
			batch := AutomationBatch{BaseID: group.baseID, TableID: group.tableID, RuleID: group.ruleID, Event: group.event, RowPKs: keys}
			batchesByObserver[group.observer] = append(batchesByObserver[group.observer], batch)
		}
	}
	for _, observer := range observers {
		observer.OnCommit(batchesByObserver[observer])
	}
}
