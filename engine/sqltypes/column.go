package sqltypes

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var (
	ErrOptionNotExists = errors.New("option name does not exists")
)

const (
	KindDefault Kind = iota
	KindFloat
	KindDuration
	KindBool
	KindNULL
	KindString
	KindSlice
	KindTime
	KindLinkedRow
	KindOther
	KindError
)

// Column is metadata for a column
type Column struct {
	Key  string      `json:"key"`
	Name string      `json:"name"`
	Type string      `json:"type"`
	Data interface{} `json:"data"`
	Kind Kind        `json:"-"`
	// ElmtKind is only used for Slice columns. A special case is that, when slice elements are slices,
	// ElmtKind will be set to the ElmtKind of slices, to make Check() pass for IN, LIKE operations.
	ElmtKind     Kind              `json:"-"`
	OptionsByKey map[string]string `json:"-"`
}

func (column *Column) GetLinkInfo(tableID string) (string, string, string) {
	data, _ := column.Data.(map[string]interface{})
	t1ID, _ := data["table_id"].(string)
	t2ID, _ := data["other_table_id"].(string)
	columnKey, _ := data["display_column_key"].(string)
	linkID, _ := data["link_id"].(string)

	linkedTableID := t1ID

	// get linked table id by compare table_id and other_table_id.
	if tableID == t1ID {
		linkedTableID = t2ID
	}

	return linkedTableID, columnKey, linkID
}

// IsLinkedBack
// for self-link column, if IsLinkedBack is true, we use table1_table2_map, otherwise, we use table2_table1_map.
func (column *Column) IsLinkedBack() bool {
	data, _ := column.Data.(map[string]interface{})
	linkedBack, _ := data["is_linked_back"].(bool)
	return linkedBack
}

func (column *Column) OptionIDNameMap() map[string]string {
	return OptionIDNameMapFromData(column.Data)
}

type OptionItem struct {
	Name  string
	Order int
}

func OptionIDNameItemMap(data interface{}) map[string]OptionItem {
	dataMap, _ := data.(map[string]interface{})
	options, _ := dataMap["options"].([]interface{})
	optionMap := make(map[string]OptionItem)
	for i, option := range options {
		o, ok := option.(map[string]interface{})
		if !ok {
			continue
		}
		optionName, _ := o["name"].(string)
		id, _ := o["id"].(string)
		if id != "" && optionName != "" {
			optionMap[id] = OptionItem{
				Order: i,
				Name:  optionName,
			}
		}
	}

	return optionMap
}

func OptionIDNameMapFromData(data interface{}) map[string]string {
	dataMap, _ := data.(map[string]interface{})
	options, _ := dataMap["options"].([]interface{})
	optionMap := make(map[string]string, len(options))
	for _, option := range options {
		o, ok := option.(map[string]interface{})
		if !ok {
			continue
		}
		optionName, _ := o["name"].(string)
		id, _ := o["id"].(string)
		if id != "" && optionName != "" {
			optionMap[id] = optionName
		}
	}

	return optionMap
}

func (column *Column) OptionNameToID(name string) (string, error) {
	data, _ := column.Data.(map[string]interface{})
	// when the column is a link column, formula column or link-formula column, it may be linked to a single-select column,
	// in such case we need to convet the name to id.
	if column.Type == "link" || column.Type == "formula" || column.Type == "link-formula" {
		columnData, ok := column.Data.(map[string]interface{})
		if !ok {
			return name, nil
		}
		arrayData := columnData["array_data"]
		if arrayData == nil {
			return name, nil
		}
		arrayType := columnData["array_type"]
		if arrayType == nil {
			return name, nil
		}
		if arrayType != "single-select" && arrayType != "multiple-select" {
			return name, nil
		}
		data, _ = arrayData.(map[string]interface{})
	} else if column.Type != "single-select" && column.Type != "multiple-select" {
		// return name when the column is not single-select or multiple-select.
		return name, nil
	}

	options, _ := data["options"].([]interface{})
	for _, option := range options {
		o, ok := option.(map[string]interface{})
		if !ok {
			err := fmt.Errorf("invalid options format for column %s", column.Name)
			return "", err
		}
		optionName, _ := o["name"].(string)
		if optionName == name {
			id, _ := o["id"].(string)
			return id, nil
		}
	}

	err := fmt.Errorf("option %s does not exist: %w", name, ErrOptionNotExists)

	return "", err
}

func (column *Column) CanUpdate(allowCompositeColumn bool) bool {
	if column.Key == "_id" {
		return false
	}
	switch column.Type {
	case "formula", "link-formula", "auto-number", "button":
		return false
	case "image", "file", "geolocation":
		return allowCompositeColumn
	}
	return true
}

func (column *Column) CanInsert(allowCompositeColumn bool) bool {
	switch column.Key {
	case "_creator", "_ctime", "_last_modifier", "_mtime":
		return false
	}
	switch column.Type {
	case "formula", "link-formula", "button":
		return false
	case "image", "file", "geolocation":
		return allowCompositeColumn
	}
	return true
}

func (col *Column) NeedToIndex() bool {
	return NeedToIndex(col.Key, col.Type)
}

func NeedToIndex(colKey, colType string) bool {
	switch colKey {
	case "_id",
		"_creator",
		"_ctime",
		"_last_modifier",
		"_mtime":
		return true
	}
	switch colType {
	case "date",
		"text",
		"number",
		"single-select",
		"multiple-select",
		"collaborator":
		return true
	}
	return false
}

func (col *Column) HistogramType() string {
	return HistogramType(col.Type)
}

func HistogramType(colType string) string {
	switch colType {
	case "multiple-select",
		"collaborator":
		return "singleton"
	default:
		return "equi-height"
	}
}

func (column *Column) Copy() *Column {
	newColumn := new(Column)
	newColumn.Key = column.Key
	newColumn.Name = column.Name
	newColumn.Type = column.Type
	data, ok := column.Data.(map[string]interface{})
	if ok {
		newData := make(map[string]interface{})
		for k, v := range data {
			newData[k] = v
		}
		newColumn.Data = newData
	} else {
		newColumn.Data = column.Data
	}

	newColumn.Kind = column.Kind
	newColumn.ElmtKind = column.ElmtKind
	newColumn.OptionsByKey = column.OptionsByKey

	return newColumn
}

// FillColumnKind fills Kind and Element Kind for "easy" column types.
// Element kind for more complex column types, including formula, link-formula and link are filled later.
func (column *Column) FillColumnKind() {
	if column.Type == "multiple-select" {
		column.Kind = KindSlice
		column.ElmtKind = KindString
		column.OptionsByKey = column.OptionIDNameMap()
	} else if column.Type == "single-select" {
		column.Kind = KindString
		column.OptionsByKey = column.OptionIDNameMap()
	} else if column.Type == "image" || column.Type == "collaborator" {
		column.Kind = KindSlice
		column.ElmtKind = KindString
	} else if column.Type == "file" {
		column.Kind = KindSlice
		column.ElmtKind = KindOther
	} else if column.Type == "formula" || column.Type == "link-formula" {
		data, _ := column.Data.(map[string]interface{})
		resultType, ok := data["result_type"].(string)
		if ok {
			column.Kind = ResultTypeToKind(resultType)
		}
	} else {
		column.Kind = SeaTableTypeToKind(column.Type)
	}

	if column.ElmtKind == KindDefault && column.Kind != KindSlice {
		column.ElmtKind = column.Kind
	}
}

func (column *Column) RealColumnTypeAndData() (string, interface{}) {
	colRealType := column.Type
	colMetadata := column.Data
	if column.Type == "link" || column.Type == "formula" || column.Type == "link-formula" {
		data, _ := column.Data.(map[string]interface{})
		if arrayType, ok := data["array_type"]; ok {
			if arrayTypeStr, ok := arrayType.(string); ok {
				colRealType = arrayTypeStr
			}
		}
		if arrayData, ok := data["array_data"]; ok {
			colMetadata = arrayData
		}
	}

	return colRealType, colMetadata
}

func (column *Column) ToDuckDBType() string {
	switch column.Type {
	case "text":
		return "VARCHAR"
	case "number":
		return "DOUBLE"
	case "duration":
		return "INTEGER"
	case "long-text":
		return "VARCHAR"
	case "image":
		return "VARCHAR[]"
	case "single-select":
		return "VARCHAR"
	case "multiple-select":
		return "VARCHAR[]"
	case "checkbox":
		return "BOOLEAN"
	case "date":
		return "TIMESTAMPTZ"
	case "file":
		return "VARCHAR[]"
	case "collaborator":
		return "VARCHAR[]"
	case "url":
		return "VARCHAR"
	case "email":
		return "VARCHAR"
	case "geolocation":
		return "VARCHAR"
	case "creator":
		return "VARCHAR"
	case "ctime":
		return "TIMESTAMPTZ"
	case "last-modifier":
		return "VARCHAR"
	case "mtime":
		return "TIMESTAMPTZ"
	case "auto-number":
		return "VARCHAR"
	case "rate":
		return "INTEGER"
	case "digital-sign":
		return "VARCHAR"
	case "button":
		return "VARCHAR"
	case "department-single-select":
		return "INTEGER"
	}

	return ""
}

func (column *Column) IsDuckDBTypeMatch(v interface{}) bool {
	if v == nil {
		return true
	}
	switch column.Type {
	case "text":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "number":
		if _, ok := v.(float64); ok {
			return true
		}
		return false
	case "duration":
		if _, ok := v.(float64); ok {
			return true
		}
		return false
	case "long-text":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "image":
		if _, ok := v.(*SQLSlice); ok {
			return true
		}
		return false
	case "single-select":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "multiple-select":
		if _, ok := v.(*SQLSlice); ok {
			return true
		}
		return false
	case "checkbox":
		if _, ok := v.(bool); ok {
			return true
		}
		return false
	case "file":
		if _, ok := v.(*SQLSlice); ok {
			return true
		}
		return false
	case "collaborator":
		if _, ok := v.(*SQLSlice); ok {
			return true
		}
		return false
	case "url":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "email":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "geolocation":
		return true
	case "creator":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "last-modifier":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "auto-number":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "rate":
		if _, ok := v.(float64); ok {
			return true
		}
		return false
	case "digital-sign":
		return true
	case "button":
		if _, ok := v.(string); ok {
			return true
		}
		return false
	case "date", "ctime", "mtime":
		if _, ok := v.(time.Time); ok {
			return true
		}
		return false
	}
	return false
}

func (column *Column) GetTimeFormat() string {
	formatStr := ""
	_, realData := column.RealColumnTypeAndData()
	if mp, ok := realData.(map[string]interface{}); ok {
		if f, ok := mp["format"]; ok {
			formatStr = f.(string)
		}
	}
	if formatStr == "" {
		return "YYYY-MM-DD"
	}
	return formatStr
}

func (col *Column) DataBool(key string) bool {
	data, ok := col.Data.(map[string]any)
	if !ok {
		return false
	}
	value, ok := data[key].(bool)
	if !ok {
		return false
	}
	return value
}

// DataString returns the value from column data by given key.
func (col *Column) DataString(key string) string {
	data, ok := col.Data.(map[string]any)
	if !ok {
		return ""
	}
	value, ok := data[key].(string)
	if !ok {
		return ""
	}
	return value
}

// SQL column types
type Kind int

func (k *Kind) UnmarshalJSON(b []byte) error {
	strKind := ""
	err := json.Unmarshal(b, &strKind)
	if err != nil {
		return err
	}

	switch strKind {
	case "float":
		*k = KindFloat
	case "duration":
		*k = KindDuration
	case "bool":
		*k = KindBool
	case "string":
		*k = KindString
	case "null":
		*k = KindNULL
	case "slice":
		*k = KindSlice
	case "time":
		*k = KindTime
	case "linkedRow":
		*k = KindLinkedRow
	case "other":
		*k = KindOther
	case "error":
		*k = KindError
	default:
		return fmt.Errorf("unsupported string kind")
	}
	return nil
}

func (k *Kind) MarshalJSON() ([]byte, error) {
	switch *k {
	case KindFloat:
		return []byte(`"float"`), nil
	case KindDuration:
		return []byte(`"duration"`), nil
	case KindBool:
		return []byte(`"bool"`), nil
	case KindNULL:
		return []byte(`"null"`), nil
	case KindString:
		return []byte(`"string"`), nil
	case KindSlice:
		return []byte(`"slice"`), nil
	case KindTime:
		return []byte(`"time"`), nil
	case KindLinkedRow:
		return []byte(`"linkedRow"`), nil
	case KindOther:
		return []byte(`"other"`), nil
	case KindError:
		return []byte(`"error"`), nil
	}
	return nil, fmt.Errorf("unsupported kind")
}

func SeaTableTypeToKind(t string) Kind {
	columnKind := KindDefault
	switch t {
	case "text":
		columnKind = KindString
	case "number":
		columnKind = KindFloat
	case "duration":
		columnKind = KindDuration
	case "long-text":
		columnKind = KindString
	case "image":
		columnKind = KindSlice
	case "single-select":
		columnKind = KindString
	case "multiple-select":
		columnKind = KindSlice
	case "checkbox":
		columnKind = KindBool
	case "date":
		columnKind = KindTime
	case "file":
		columnKind = KindSlice
	case "collaborator":
		columnKind = KindSlice
	case "url":
		columnKind = KindString
	case "email":
		columnKind = KindString
	case "formula":
		columnKind = KindNULL
	case "link":
		columnKind = KindSlice
	case "link-formula":
		columnKind = KindNULL
	case "geolocation":
		columnKind = KindOther
	case "creator":
		columnKind = KindString
	case "ctime":
		columnKind = KindTime
	case "last-modifier":
		columnKind = KindString
	case "mtime":
		columnKind = KindTime
	case "auto-number":
		columnKind = KindString
	case "rate":
		columnKind = KindFloat
	case "digital-sign":
		columnKind = KindOther
	case "department-single-select":
		columnKind = KindFloat
	}

	return columnKind
}

func IsValidSeaTableType(t string) bool {
	switch t {
	case
		"text",
		"number",
		"image",
		"duration",
		"single-select",
		"multiple-select",
		"checkbox",
		"date",
		"file",
		"collaborator",
		"url",
		"email",
		"formula",
		"link",
		"link-formula",
		"geolocation",
		"creator",
		"ctime",
		"last-modifier",
		"mtime",
		"auto-number",
		"rate",
		"digital-sign",
		"department-single-select",
		"long-text":
		return true
	default:
		return false
	}
}

func KindToSeaTableType(kind Kind) string {
	columnType := "unknown"
	switch kind {
	case KindString:
		columnType = "text"
	case KindFloat:
		columnType = "number"
	case KindDuration:
		columnType = "duration"
	case KindTime:
		columnType = "date"
	case KindBool:
		columnType = "checkbox"
	case KindSlice:
		columnType = "array"
	}

	return columnType
}

func ResultTypeToKind(t string) Kind {
	columnKind := KindFloat
	switch t {
	case "number":
		columnKind = KindFloat
	case "duration":
		columnKind = KindDuration
	case "string":
		columnKind = KindString
	case "date":
		columnKind = KindTime
	case "bool":
		columnKind = KindBool
	case "array":
		columnKind = KindSlice
	}

	return columnKind
}

type QueryColumns struct {
	RefColumns    []string
	FilterColumns []string
}

func NewQueryColumns(refColumns, filterColumns []string) *QueryColumns {
	columns := new(QueryColumns)
	columns.RefColumns = refColumns
	columns.FilterColumns = filterColumns

	return columns
}

type Columns map[string]*Column

// OutputMetadata is the metadata for the output of a query.
type OutputMetadata struct {
	// Join statements will use the OutputColumn.ID instead of the
	// OutputColumn.Key/Name to identify the results.
	IsJoinStmt bool `json:"is_join_stmt"`

	// Columns is the list of columns in the output.
	Columns []OutputColumn `json:"columns"`
}

// OutputColumn is the metadata for a column in the output of a query.
type OutputColumn struct {
	ID        string      `json:"id"`
	Key       string      `json:"key"`
	Name      string      `json:"name"`
	Type      string      `json:"type"`
	Data      interface{} `json:"data"`
	TableID   string      `json:"table_id"`
	TableName string      `json:"table_name"`
	BaseID    string      `json:"base_id"`
}
