package command

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/jedib0t/go-pretty/v6/table"
	"github.com/seafileltd/sea-db/cmd/seadb-cli/api"
)

func writeQuery(writer io.Writer, response api.QueryResponse) error {
	results := bytes.TrimSpace(response.Results)
	if len(results) == 0 || bytes.Equal(results, []byte("null")) {
		return writeQueryStatus(writer, len(response.Metadata) > 0)
	}

	switch results[0] {
	case '[':
		return writeQueryRows(writer, response, results)
	case '{':
		return writeQueryObject(writer, results)
	default:
		return errors.New("query response contains an unsupported results value")
	}
}

func writeQueryRows(writer io.Writer, response api.QueryResponse, raw json.RawMessage) error {
	var results []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &results); err != nil {
		return fmt.Errorf("decode query rows: %w", err)
	}
	if len(results) == 0 {
		return writeQueryStatus(writer, len(response.Metadata) > 0)
	}
	if len(response.Metadata) == 0 {
		return errors.New("query response contains results without metadata")
	}

	header := make(table.Row, 0, len(response.Metadata))
	for _, column := range response.Metadata {
		header = append(header, queryColumnName(column))
	}

	rows := make([]table.Row, 0, len(results))
	for _, result := range results {
		row := make(table.Row, 0, len(response.Metadata))
		for _, column := range response.Metadata {
			value, err := formatJSONValue(result[queryColumnKey(column, response.IsJoinStmt)])
			if err != nil {
				return fmt.Errorf("format query column %q: %w", queryColumnName(column), err)
			}
			row = append(row, value)
		}
		rows = append(rows, row)
	}
	return writeTable(writer, header, rows)
}

func writeQueryObject(writer io.Writer, raw json.RawMessage) error {
	result := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &result); err != nil {
		return fmt.Errorf("decode query result: %w", err)
	}
	if len(result) == 0 {
		return writeQueryStatus(writer, false)
	}

	keys := make([]string, 0, len(result))
	for key := range result {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	header := make(table.Row, 0, len(keys))
	row := make(table.Row, 0, len(keys))
	for _, key := range keys {
		value, err := formatJSONValue(result[key])
		if err != nil {
			return fmt.Errorf("format query field %q: %w", key, err)
		}
		header = append(header, key)
		row = append(row, value)
	}
	return writeTable(writer, header, []table.Row{row})
}

func writeTable(writer io.Writer, header table.Row, rows []table.Row) error {
	tableWriter := table.NewWriter()
	tableWriter.AppendHeader(header)
	tableWriter.AppendRows(rows)
	tableWriter.SetStyle(table.StyleLight)
	_, err := fmt.Fprintln(writer, tableWriter.Render())
	return err
}

func writeQueryStatus(writer io.Writer, hasMetadata bool) error {
	message := "OK: query executed"
	if hasMetadata {
		message = "OK: query returned no rows"
	}
	_, err := fmt.Fprintln(writer, message)
	return err
}

func queryColumnName(column api.QueryColumn) string {
	if column.Name != "" {
		return column.Name
	}
	if column.Key != "" {
		return column.Key
	}
	return column.ID
}

func queryColumnKey(column api.QueryColumn, isJoinStmt bool) string {
	if isJoinStmt || column.Key == "" {
		return column.ID
	}
	return column.Key
}

func formatJSONValue(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return "NULL", nil
	}

	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return "", err
	}

	switch value := value.(type) {
	case string:
		return value, nil
	case json.Number:
		return value.String(), nil
	case bool:
		return fmt.Sprint(value), nil
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}
