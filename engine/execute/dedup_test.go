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

func TestFullSortedDedup(tt *testing.T) {
	plan := &plan.DedupOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 1,
	}

	op := NewDedupOp(plan, context.Background())

	var inputValues []int
	for i := 0; i < RowCount; i++ {
		n1 := rand.Intn(math.MaxUint8 + 1)
		inputValues = append(inputValues, n1)
	}
	sort.Ints(inputValues)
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

	sort.Ints(outputValues)
	inputValues = dedupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong full sorted deduplication outputs")
	}
}

func TestPartialSortedDedup(tt *testing.T) {
	SortBufferThreshold = RowCount / 256 * RowSize * 2

	plan := &plan.DedupOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}, {ColumnKey: "n2"}},
		SortPrefix: 1,
	}

	op := NewDedupOp(plan, context.Background())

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

	sort.Ints(outputValues)
	inputValues = dedupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong partial sorted deduplication outputs")
	}
}

func TestUnsortedDedup(tt *testing.T) {
	SortBufferThreshold = RowCount / 2 * RowSize
	runUnsortedDedup(tt)
	SortBufferThreshold = RowCount * 2 * RowSize
	runUnsortedDedup(tt)
}

func runUnsortedDedup(tt *testing.T) {
	plan := &plan.DedupOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 0,
	}

	op := NewDedupOp(plan, context.Background())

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

	sort.Ints(outputValues)
	inputValues = dedupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong unsorted deduplication outputs")
	}
}

func dedupAndSort(inputValues []int) []int {
	var values []int
	valueMap := make(map[int]struct{})
	for _, num := range inputValues {
		if _, ok := valueMap[num]; !ok {
			values = append(values, num)
			valueMap[num] = struct{}{}
		}
	}
	sort.Ints(values)
	return values
}
