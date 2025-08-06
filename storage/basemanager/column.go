package basemanager

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

var (
	ErrColumnTypeNotSupported = fmt.Errorf("column type not supported")
)

// CreateColumn creates a new column named columnname in table.
func CreateColumn(baseID, tableId, columnName, columnType string, columnData map[string]any) (string, error) {
	ok := verifyColumnType(columnType)
	if !ok {
		return "", ErrColumnTypeNotSupported
	}
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return "", err
	}

	columnIds := map[string]struct{}{}
	for _, col := range table.Columns {
		columnIds[col.Key] = struct{}{}
	}

	columnKey := utils.Generator4LengthIdWithMap(columnIds)

	column := new(sqltypes.Column)
	column.Key = columnKey
	column.Name = columnName
	column.Type = columnType
	column.Data = columnData

	column.Kind = sqltypes.SeaTableTypeToKind(column.Type)
	column.FillColumnKind()
	table.Columns = append(table.Columns, column)

	if _, ok := table.ColumnsByKey[column.Key]; ok {
		return "", fmt.Errorf("columns %s already exist in table %s", column.Name, table.Name)
	}
	table.ColumnsByKey = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Key },
	)
	table.ColumnsByName = sliceToMap(table.Columns,
		func(col *sqltypes.Column) string { return col.Name },
	)

	err = table.rowSchema.addColumn(column)
	if err != nil {
		return "", err
	}

	err = table.SaveMetadata(true)
	if err != nil {
		return "", err
	}

	return columnKey, nil
}

func verifyColumnType(columnType string) bool {
	switch columnType {
	case "text", "number", "checkbox", "date", "single-select", "multiple-select":
		return true
	}
	return false
}

// DeleteColumn deletes an existing column in table.
func DeleteColumn(baseID, tableId, columnKey string) error {
	base, err := GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		if errors.Is(err, ErrTableNotExist) {
			return nil
		}
		return err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return nil
	}

	columns := table.Columns
	for i, col := range columns {
		if col.Key == columnKey {
			table.Columns = append(table.Columns[0:i], table.Columns[i+1:]...)
			break
		}
	}
	delete(table.ColumnsByKey, columnKey)
	delete(table.ColumnsByName, column.Name)

	err = table.rowSchema.delColumn(column)
	if err != nil {
		return err
	}

	err = table.SaveMetadata(true)
	if err != nil {
		return err
	}

	return nil
}

func CreateColumnOption(baseID, tableId, columnKey, optionName string) (string, error) {
	base, err := GetBase(baseID, false)
	if err != nil {
		return "", err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return "", err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return "", fmt.Errorf("no such column %s", columnKey)
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return "", fmt.Errorf("column is neither single-select nor multiple-select")
	}

	optionId, err := column.OptionNameToID(optionName)
	if err == nil {
		return optionId, nil
	} else if !errors.Is(err, sqltypes.ErrOptionNotExists) {
		return "", err
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		columnData = make(map[string]any)
	}

	var optionMaps []map[string]any
	optionIdMap := map[string]any{}
	options, _ := columnData["options"].([]any)
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			if id, _ := optMap["id"].(string); id != "" {
				optionIdMap[id] = struct{}{}
			}
			optionMaps = append(optionMaps, optMap)
		}
	}

	optionId = utils.Generator4LengthIdWithMap(optionIdMap)
	color := getRandomOptionColor(optionMaps)
	option := map[string]any{
		"id":         optionId,
		"name":       optionName,
		"color":      color.Color,
		"text_color": color.TextColor,
	}
	options = append(options, option)
	columnData["options"] = options
	column.Data = columnData

	err = table.SaveMetadata(false)
	if err != nil {
		return "", err
	}

	return optionId, nil
}

type OptionColor struct {
	Color       string
	BorderColor string
	TextColor   string
}

var (
	SelectOptionColors = []OptionColor{
		{Color: "#FFFCB5", BorderColor: "#E8E79D", TextColor: "#212529"},
		{Color: "#FFEAB6", BorderColor: "#ECD084", TextColor: "#212529"},
		{Color: "#FFD9C8", BorderColor: "#EFBAA3", TextColor: "#212529"},
		{Color: "#FFDDE5", BorderColor: "#EDC4C1", TextColor: "#212529"},
		{Color: "#FFD4FF", BorderColor: "#E6B6E6", TextColor: "#212529"},
		{Color: "#DAD7FF", BorderColor: "#C3BEEF", TextColor: "#212529"},
		{Color: "#DDFFE6", BorderColor: "#BBEBCD", TextColor: "#212529"},
		{Color: "#DEF7C4", BorderColor: "#C5EB9E", TextColor: "#212529"},
		{Color: "#D8FAFF", BorderColor: "#B4E4E9", TextColor: "#212529"},
		{Color: "#D7E8FF", BorderColor: "#BAD1E9", TextColor: "#212529"},
		{Color: "#B7CEF9", BorderColor: "#96B2E1", TextColor: "#212529"},
		{Color: "#E9E9E9", BorderColor: "#DADADA", TextColor: "#212529"},
		{Color: "#FBD44A", BorderColor: "#E5C142", TextColor: "#FFFFFF"},
		{Color: "#EAA775", BorderColor: "#D59361", TextColor: "#FFFFFF"},
		{Color: "#F4667C", BorderColor: "#DC556A", TextColor: "#FFFFFF"},
		{Color: "#DC82D2", BorderColor: "#D166C5", TextColor: "#FFFFFF"},
		{Color: "#9860E5", BorderColor: "#844BD2", TextColor: "#FFFFFF"},
		{Color: "#9F8CF1", BorderColor: "#8F75E2", TextColor: "#FFFFFF"},
		{Color: "#59CB74", BorderColor: "#4EB867", TextColor: "#FFFFFF"},
		{Color: "#ADDF84", BorderColor: "#9CCF72", TextColor: "#FFFFFF"},
		{Color: "#89D2EA", BorderColor: "#7BC0D6", TextColor: "#FFFFFF"},
		{Color: "#4ECCCB", BorderColor: "#45BAB9", TextColor: "#FFFFFF"},
		{Color: "#46A1FD", BorderColor: "#3C8FE4", TextColor: "#FFFFFF"},
		{Color: "#C2C2C2", BorderColor: "#ADADAD", TextColor: "#FFFFFF"},
	}
)

func getRandomOptionColor(options []map[string]any) OptionColor {
	defaultOptions := SelectOptionColors[12:24]
	colorIdx := int(math.Floor(rand.Float64() * float64(len(defaultOptions))))
	if len(options) == 0 {
		return defaultOptions[colorIdx]
	}

	// Avoid using the same color for adjacent labels
	adjacentOptions := options
	if len(adjacentOptions) > len(defaultOptions)-1 {
		adjacentOptions = adjacentOptions[len(adjacentOptions)-len(defaultOptions)+1:]
	}
	adjacentOptionsColorIdxArr := []int{}
	selectOptionColorObj := map[string]int{}
	for i, de := range defaultOptions {
		selectOptionColorObj[de.Color] = i
	}
	for _, adj := range adjacentOptions {
		color, _ := adj["color"].(string)
		optionColorIdx := selectOptionColorObj[color]
		adjacentOptionsColorIdxArr = append(adjacentOptionsColorIdxArr, optionColorIdx)
	}

	// eslint-disable-next-line
	for slices.Index(adjacentOptionsColorIdxArr, colorIdx) != -1 {
		colorIdx = int(math.Floor(rand.Float64() * float64(len(defaultOptions))))
	}
	if colorIdx < len(defaultOptions) && colorIdx >= 0 {
		return defaultOptions[colorIdx]
	}
	return defaultOptions[0]
}

func DeleteColumnOption(baseID, tableId, columnKey, optionId string) error {
	base, err := GetBase(baseID, false)
	if err != nil {
		return err
	}
	defer base.Close(false)

	base.updateMDMutex.Lock()
	defer base.updateMDMutex.Unlock()

	table, err := base.GetTableByID(tableId, true, nil)
	if err != nil {
		return err
	}

	column, ok := table.ColumnsByKey[columnKey]
	if !ok {
		return fmt.Errorf("no such column %s", columnKey)
	}

	if column.Type != "single-select" && column.Type != "multiple-select" {
		return fmt.Errorf("column is neither single-select nor multiple-select")
	}

	columnData, ok := column.Data.(map[string]any)
	if !ok {
		return nil
	}
	options, _ := columnData["options"].([]any)
	i := 0
	found := false
	for _, option := range options {
		if optMap, ok := option.(map[string]any); ok {
			if id, _ := optMap["id"].(string); id == optionId {
				found = true
				break
			}
		}
		i++
	}

	if !found {
		return nil
	}

	options = append(options[:i], options[i+1:]...)
	columnData["options"] = options

	err = table.SaveMetadata(false)
	if err != nil {
		return err
	}

	return nil
}

// toColumnKeys converts list from Columns to column keys
func toColumnKeys(columns []*sqltypes.Column) []string {
	keys := make([]string, len(columns))
	for i, col := range columns {
		keys[i] = col.Key
	}
	return keys
}

// sliceToMap converts a slice to a map with the key being defined by fn.
func sliceToMap[T any](items []T, fn func(t T) string) map[string]T {
	hash := make(map[string]T)
	for _, item := range items {
		hash[fn(item)] = item
	}
	return hash
}
