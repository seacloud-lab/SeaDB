package execute

import (
	"context"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/seafileltd/dtable-db/engine/optimizer/plan"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

func TestFullSortedDedup(tt *testing.T) {
	plan := &plan.DedupOp{
		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 1,
	}

	var wg sync.WaitGroup
	op := NewDedupOp(plan, context.Background(), &wg)
	ch := make(chan sqltypes.SQLRow, chanBufSize)
	op.SetInput(0, ch)
	op.Start()

	var inputValues []int
	for i := 0; i < RowCount; i++ {
		n1 := rand.Intn(math.MaxUint8 + 1)
		inputValues = append(inputValues, n1)
	}
	sort.Ints(inputValues)
	go sendValues(inputValues, ch)

	var outputValues []int
	for row := range op.Output() {
		n1 := int(row.Get("n1").(float64))
		outputValues = append(outputValues, n1)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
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

	var wg sync.WaitGroup
	op := NewDedupOp(plan, context.Background(), &wg)
	ch := make(chan sqltypes.SQLRow, chanBufSize)
	op.SetInput(0, ch)
	op.Start()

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
	go sendMultiValues(inputValues, ch)

	var outputValues []int
	for row := range op.Output() {
		n1 := int(row.Get("n1").(float64))
		n2 := int(row.Get("n2").(float64))
		outputValues = append(outputValues, n1<<8|n2)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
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

	var wg sync.WaitGroup
	op := NewDedupOp(plan, context.Background(), &wg)
	ch := make(chan sqltypes.SQLRow)
	op.SetInput(0, ch)
	op.Start()

	var inputValues []int
	for i := 0; i < RowCount; i++ {
		n1 := rand.Intn(math.MaxUint8 + 1)
		inputValues = append(inputValues, n1)
	}
	go sendValues(inputValues, ch)

	var outputValues []int
	for row := range op.Output() {
		n1 := int(row.Get("n1").(float64))
		outputValues = append(outputValues, n1)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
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
