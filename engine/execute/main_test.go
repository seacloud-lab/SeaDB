package execute

import (
	"fmt"
	"os"
	"testing"

	"github.com/seafileltd/sea-db/engine/sqltypes"
	"github.com/seafileltd/sea-db/utils"
)

const (
	RowSize  int = 18
	RowCount int = 10000
)

func TestMain(m *testing.M) {
	sortBufferDir = "../tmp/cache"
	if err := os.MkdirAll(sortBufferDir, os.ModeDir|os.ModePerm); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	exitCode := m.Run()
	os.RemoveAll(sortBufferDir)
	os.Exit(exitCode)
}

func sendValues(inputValues []int) utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		for _, val := range inputValues {
			row := sqltypes.Row{
				"n1": float64(val),
			}
			if !yield(row) {
				return nil
			}
		}
		return nil
	})
}

func sendMultiValues(inputValues []int) utils.Iter[sqltypes.SQLRow] {
	return utils.NewIter(func(yield func(sqltypes.SQLRow) bool) error {
		for _, val := range inputValues {
			row := sqltypes.Row{
				"n1": float64(uint8(val >> 8)),
				"n2": float64(uint8(val)),
			}
			if !yield(row) {
				return nil
			}
		}
		return nil
	})
}
