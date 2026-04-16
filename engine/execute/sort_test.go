package execute

import (
	"context"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
)

func TestPartialSort(tt *testing.T) {
	SortBufferThreshold = RowCount / 256 * RowSize * 2

	plan := &plan.SortOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}, {ColumnKey: "n2"}},
		SortPrefix: 1,
	}

	op := NewSortOp(plan, context.Background())

	var inputValues []int
	for i := 0; i < RowCount; i++ {
		n1 := rand.Intn(math.MaxUint8 + 1)
		inputValues = append(inputValues, n1)
	}
	sort.Ints(inputValues)
	for i := 0; i < RowCount; i++ {
		n1 := inputValues[i]
		n2 := rand.Intn(math.MaxUint8 + 1)
		inputValues[i] = n1<<8 | n2
	}
	op.SetInput(0, sendMultiValues(inputValues))

	var outputValues []int
	it := op.Output()
	for row := range it.Range() {
		n1 := int(row.Get("n1").(float64))
		n2 := int(row.Get("n2").(float64))
		outputValues = append(outputValues, n1<<8|n2)
	}
	if it.Error() != nil {
		tt.Fatal(it.Error())
	}

	sort.Ints(inputValues)
	sort.Ints(outputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong partial sort outputs")
	}
}

func TestSort(tt *testing.T) {
	SortBufferThreshold = RowCount / 2 * RowSize
	runSort(tt)
	SortBufferThreshold = RowCount * 2 * RowSize
	runSort(tt)
}

func runSort(tt *testing.T) {
	plan := &plan.SortOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 0,
	}

	op := NewSortOp(plan, context.Background())

	var inputValues []int
	for i := 0; i < RowCount; i++ {
		n1 := rand.Intn(math.MaxUint8 + 1)
		inputValues = append(inputValues, n1)
	}
	op.SetInput(0, sendValues(inputValues))

	var outputValues []int
	it := op.Output()
	for row := range it.Range() {
		n1 := int(row.Get("n1").(float64))
		outputValues = append(outputValues, n1)
	}
	if it.Error() != nil {
		tt.Fatal(it.Error())
	}

	sort.Ints(inputValues)
	sort.Ints(outputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong sort outputs")
	}
}
