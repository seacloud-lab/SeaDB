package command

import (
	"fmt"
	"io"

	"github.com/jedib0t/go-pretty/v6/table"
)

// WriteTable renders tabular command output with the shared CLI style.
func WriteTable(writer io.Writer, header table.Row, rows []table.Row) error {
	tableWriter := table.NewWriter()
	tableWriter.AppendHeader(header)
	tableWriter.AppendRows(rows)
	tableWriter.SetStyle(table.StyleLight)
	_, err := fmt.Fprintln(writer, tableWriter.Render())
	return err
}
