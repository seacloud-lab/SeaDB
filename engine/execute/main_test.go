package execute

import (
	"fmt"
	"os"
	"testing"

	"github.com/seafileltd/dtable-db/engine/sqltypes"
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

func sendValues(inputValues []int, ch chan sqltypes.SQLRow) {
	for _, num := range inputValues {
		n1 := float64(num)
		ch <- sqltypes.Row{"n1": n1}
	}
	close(ch)
}

func sendMultiValues(inputValues []int, ch chan sqltypes.SQLRow) {
	for _, num := range inputValues {
		n1 := float64(uint8(num >> 8))
		n2 := float64(uint8(num))
		ch <- sqltypes.Row{"n1": n1, "n2": n2}
	}
	close(ch)
}
