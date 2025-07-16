package test

import (
	"fmt"

	"github.com/seafileltd/dtable-db/engine/optimizer"
)

func getMetaData(sql string) {
	_, meta, err := execOnBase("metadata", sql, nil, optimizer.Flags{})
	if err != nil {
		fmt.Print("error: ", err)
		return
	}
	for _, col := range meta.Columns {
		fmt.Print(col.Type)
		data, _ := col.Data.(map[string]interface{})
		fmt.Print("|")
		fmt.Print(data["array_type"])
		fmt.Print("|")
		fmt.Print(data["array_data"])
	}
}

func Example_metadata_1() {
	sql := "select name from Table1"
	getMetaData(sql)
	// Unordered output:
	// text|<nil>|<nil>
}

func Example_metadata_2() {
	sql := "select multi from Table1"
	getMetaData(sql)
	// Unordered output:
	// multiple-select|<nil>|<nil>
}

func Example_metadata_3() {
	sql := "select formula1 from Table1"
	getMetaData(sql)
	// Unordered output:
	// formula|<nil>|<nil>
}

func Example_metadata_4() {
	sql := "select formula2 from Table1"
	getMetaData(sql)
	// Unordered output:
	// formula|<nil>|<nil>
}

func Example_metadata_5() {
	sql := "select formula3 from Table1"
	getMetaData(sql)
	// Unordered output:
	// formula|string|<nil>
}

func Example_metadata_12() {
	sql := "select cycle_formula from Table1"
	getMetaData(sql)
	// Unordered output:
	// formula|number|map[]
}
