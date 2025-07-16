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
	"github.com/seafileltd/dtable-db/engine/parser/ast"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

func TestFullSortedGroup(tt *testing.T) {
	plan := &plan.SortGroupOp{
		GroupClause: &ast.GroupByClause{Items: &ast.ByList{List: []*ast.ByItem{
			{Expr: &ast.ColumnNameExpr{Table: "test", Name: "n1", Key: "n1"}},
		}}},

		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 1,

		AggFunctions: []ast.AggFuncNode{&ast.AggCountFuncExpr{WildCard: true}},
	}

	var wg sync.WaitGroup
	op := NewSortGroupOp(plan, context.Background(), &wg)
	ch := make(chan sqltypes.SQLRow)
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
		ct := int(row.Get("COUNT(*)").(float64))
		outputValues = append(outputValues, n1<<16|ct)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
	}

	sort.Ints(outputValues)
	inputValues = groupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong full sorted group outputs")
	}
}

func TestPartialSortedGroup(tt *testing.T) {
	SortBufferThreshold = RowCount / 256 * RowSize * 2

	plan := &plan.SortGroupOp{
		GroupClause: &ast.GroupByClause{Items: &ast.ByList{List: []*ast.ByItem{
			{Expr: &ast.ColumnNameExpr{Table: "test", Name: "n1", Key: "n1"}},
			{Expr: &ast.ColumnNameExpr{Table: "test", Name: "n2", Key: "n2"}},
		}}},

		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}, {ColumnKey: "n2"}},
		SortPrefix: 1,

		AggFunctions: []ast.AggFuncNode{&ast.AggCountFuncExpr{WildCard: true}},
	}

	var wg sync.WaitGroup
	op := NewSortGroupOp(plan, context.Background(), &wg)
	ch := make(chan sqltypes.SQLRow)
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
		ct := int(row.Get("COUNT(*)").(float64))
		outputValues = append(outputValues, n1<<24|n2<<16|ct)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
	}

	sort.Ints(outputValues)
	inputValues = groupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong partial sorted group outputs")
	}
}

func TestUnsortedGroup(tt *testing.T) {
	SortBufferThreshold = RowCount / 2 * RowSize
	runUnsortedGroup(tt)
	SortBufferThreshold = RowCount * 2 * RowSize
	runUnsortedGroup(tt)
}

func runUnsortedGroup(tt *testing.T) {
	plan := &plan.SortGroupOp{
		GroupClause: &ast.GroupByClause{Items: &ast.ByList{List: []*ast.ByItem{
			{Expr: &ast.ColumnNameExpr{Table: "test", Name: "n1", Key: "n1"}},
		}}},

		SortKeys:   []plan.SortKey{{ColumnKey: "n1"}},
		SortPrefix: 0,

		AggFunctions: []ast.AggFuncNode{&ast.AggCountFuncExpr{WildCard: true}},
	}

	var wg sync.WaitGroup
	op := NewSortGroupOp(plan, context.Background(), &wg)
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
		ct := int(row.Get("COUNT(*)").(float64))
		outputValues = append(outputValues, n1<<16|ct)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
	}

	sort.Ints(outputValues)
	inputValues = groupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong unsorted group outputs")
	}
}

func groupAndSort(inputValues []int) []int {
	valueMap := make(map[int]int)
	for _, num := range inputValues {
		valueMap[num]++
	}
	var values []int
	for num, count := range valueMap {
		values = append(values, num<<16|count)
	}
	sort.Ints(values)
	return values
}

func TestHashGroup(tt *testing.T) {
	plan := &plan.HashGroupOp{
		GroupClause: &ast.GroupByClause{Items: &ast.ByList{List: []*ast.ByItem{
			{Expr: &ast.ColumnNameExpr{Table: "test", Name: "n1", Key: "n1"}},
		}}},

		SortKeys:     []plan.SortKey{{ColumnKey: "n1"}},
		AggFunctions: []ast.AggFuncNode{&ast.AggCountFuncExpr{WildCard: true}},
	}

	var wg sync.WaitGroup
	op := NewHashGroupOp(plan, context.Background(), &wg)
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
		ct := int(row.Get("COUNT(*)").(float64))
		outputValues = append(outputValues, n1<<16|ct)
	}
	wg.Wait()
	if err := op.Error(); err != nil {
		tt.Fatal(err)
	}

	sort.Ints(outputValues)
	inputValues = groupAndSort(inputValues)
	if !reflect.DeepEqual(inputValues, outputValues) {
		tt.Error("wrong unsorted group outputs")
	}
}
