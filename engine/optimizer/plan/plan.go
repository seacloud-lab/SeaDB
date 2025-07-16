package plan

import (
	"bytes"
	"fmt"

	"github.com/seafileltd/dtable-db/engine/parser/ast"
	"github.com/seafileltd/dtable-db/engine/sqltypes"
)

// PlanNode is the node of a logical plan tree.
type PlanNode struct {
	Children []*PlanNode
	Cost     PlanCost
	Op       PlanOp

	// SortKeys stores current sort keys of the plan. It is used to compatible
	// with old planner, and only functions at searchAggregationPlans().
	SortKeys []SortKey
}

// PlanCost represents the cost of current plan tree. Cost of children should
// be included in the cost of parent, so there is no need to sum up recursively.
// StartUpCost is the cost after the first row is returned.
// OverallCost is the cost after all rows are returned.
// OutputRows is the max number of rows that will be returned.
type PlanCost struct {
	StartUpCost float64
	OverallCost float64
	OutputRows  float64
}

type PlanOp interface {
	explain(buf *bytes.Buffer)
}

func newPlanNode(op PlanOp) *PlanNode {
	return &PlanNode{Op: op}
}

func (node *PlanNode) AddChild(children ...*PlanNode) *PlanNode {
	for _, child := range children {
		if child != nil {
			node.Children = append(node.Children, child)
		}
	}
	return node
}

func (node *PlanNode) Explain() string {
	var buf bytes.Buffer
	node.explain(&buf, 0)
	return buf.String()
}

func (node *PlanNode) explain(buf *bytes.Buffer, indent int) {
	for i := 0; i < indent; i++ {
		buf.WriteString("  ")
	}
	if indent > 0 {
		buf.WriteString("-> ")
	}
	if node.Op != nil {
		node.Op.explain(buf)
	} else {
		buf.WriteString("nil")
	}
	fmt.Fprintf(buf, " (cost=%.2f..%.2f rows=%.0f)\n",
		node.Cost.StartUpCost,
		node.Cost.OverallCost,
		node.Cost.OutputRows,
	)
	for _, child := range node.Children {
		child.explain(buf, indent+1)
	}
}

type ResultOp struct {
	Rows []sqltypes.Row
}

func NewResultPlan(rows ...sqltypes.Row) *PlanNode {
	op := new(ResultOp)
	op.Rows = rows
	return newPlanNode(op)
}

func (op *ResultOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Result")
}

type TableScanOp struct {
	BaseID    string
	TableID   string
	TableName string
	JoinIndex int
	Filter    ast.ExprNode

	// DisableCalc is true if the current operator is a child of LinkScanOp.
	DisableCalc bool

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList     []*ast.SelectField
	DuckDBFormulas map[string]sqltypes.Row

	// In some cases, like when there is no group_op etc,
	// the offset can be processed directly by scan_op, which avoids calculate too many useless rows (formula).
	// When scan_op's offset is greater than 0, the optimization will be enabled.
	Offset int64
}

func NewTableScanPlan(joinIndex int, baseID, tableID, name string,
	filter ast.ExprNode) *PlanNode {
	op := new(TableScanOp)
	op.BaseID = baseID
	op.TableID = tableID
	op.TableName = name
	op.JoinIndex = joinIndex
	op.Filter = filter
	return newPlanNode(op)
}

func NewLinkTableScanPlan(joinIndex int, baseID, id, name string, filter ast.ExprNode) *PlanNode {
	op := new(TableScanOp)
	op.BaseID = baseID
	op.TableID = id
	op.TableName = name
	op.JoinIndex = joinIndex
	op.Filter = filter
	op.DisableCalc = true
	return newPlanNode(op)
}

func (op *TableScanOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Table Scan on %s", op.TableName)
}

type IndexScanOp struct {
	BaseID     string
	TableID    string
	TableName  string
	JoinIndex  int
	ColumnKey  string
	ColumnName string
	IndexID    string
	IndexQual  Qualifier
	Descending bool
	Filter     ast.ExprNode

	// DisableCalc is true if the current operator is a child of LinkScanOp.
	DisableCalc bool

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList     []*ast.SelectField
	DuckDBFormulas map[string]sqltypes.Row
}

func NewIndexScanPlan(joinIndex int, baseID, tableID, tableName, columnKey, columnName, indexID string, indexQual Qualifier, filter ast.ExprNode, condSelectivity float64) *PlanNode {
	op := new(IndexScanOp)
	op.BaseID = baseID
	op.TableID = tableID
	op.TableName = tableName
	op.JoinIndex = joinIndex
	op.ColumnKey = columnKey
	op.ColumnName = columnName
	op.IndexID = indexID
	op.IndexQual = indexQual
	op.Filter = filter
	return newPlanNode(op)
}

func NewLinkIndexScanPlan(joinIndex int, baseID, tableID, tableName, columnKey, columnName, indexID string, indexQual Qualifier) *PlanNode {
	op := new(IndexScanOp)
	op.BaseID = baseID
	op.TableID = tableID
	op.TableName = tableName
	op.JoinIndex = joinIndex
	op.ColumnKey = columnKey
	op.ColumnName = columnName
	op.IndexID = indexID
	op.IndexQual = indexQual
	op.DisableCalc = true
	return newPlanNode(op)
}

func (op *IndexScanOp) explain(buf *bytes.Buffer) {
	switch x := op.IndexQual.(type) {
	case *EqualQual:
		fmt.Fprintf(buf, "Index Scan on %s using %s = %v",
			op.TableName, op.ColumnName, x.Values,
		)
	case *RangeQual:
		var loInc, upInc string
		if x.LowerInc {
			loInc = "="
		}
		if x.UpperInc {
			upInc = "="
		}
		if x.Lower == nil && x.Upper == nil {
			fmt.Fprintf(buf, "Index Scan on %s using %s",
				op.TableName, op.ColumnName,
			)
		} else if x.Lower != nil && x.Upper == nil {
			fmt.Fprintf(buf, "Index Scan on %s using %s >%s %v",
				op.TableName, op.ColumnName, loInc, x.Lower,
			)
		} else if x.Lower == nil && x.Upper != nil {
			fmt.Fprintf(buf, "Index Scan on %s using %s <%s %v",
				op.TableName, op.ColumnName, upInc, x.Upper,
			)
		} else {
			fmt.Fprintf(buf, "Index Scan on %s using %v <%s %s <%s %v",
				op.TableName, x.Lower, loInc, op.ColumnName, upInc, x.Upper,
			)
		}
	case *LikeQual:
		fmt.Fprintf(buf, "Index Scan on %s using %s like %s%%",
			op.TableName, op.ColumnName, x.Value,
		)
	case *SliceQual:
		fmt.Fprintf(buf, "Index Scan on %s using %s = %v",
			op.TableName, op.ColumnName, x.Values,
		)
	}
}

type LinkScanOp struct {
	BaseID          string
	TableID         string
	TableName       string
	JoinIndex       int
	LinkedJoinIndex int
	LinkInfos       []LinkInfo
	Filter          ast.ExprNode

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList     []*ast.SelectField
	DuckDBFormulas map[string]sqltypes.Row
}

type TableStats struct {
	BaseID           string
	TableID          string
	Name             string
	RowCount         int64
	KVRowCount       int64
	LinksPerRow      float64
	LinkedRowsPerRow float64
}

type LinkStats struct {
	BaseID    string
	LinkID    string
	LinkCount int64
}

func NewLinkScanPlan(joinIndex, linkedJoinIndex int, baseID, tableID, tableName string, linkInfos []LinkInfo, filter ast.ExprNode) *PlanNode {
	op := new(LinkScanOp)
	op.BaseID = baseID
	op.TableID = tableID
	op.TableName = tableName
	op.JoinIndex = joinIndex
	op.LinkedJoinIndex = linkedJoinIndex
	op.LinkInfos = linkInfos
	op.Filter = filter
	return newPlanNode(op)
}

func (op *LinkScanOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Link Scan on %s", op.TableName)
}

type LoopJoinOp struct {
	OuterBaseID     string
	OuterTableID    string
	OuterTableName  string
	OuterJoinIndex  int
	OuterColumnKey  string
	OuterColumnName string
	InnerBaseID     string
	InnerTableID    string
	InnerTableName  string
	InnerJoinIndex  int
	InnerColumnKey  string
	InnerColumnName string

	// Filter conditions are spilt to two groups in JoinLoopOp:
	//  1. inner table filter, which contains filters of inner table.
	//  2. multi table filter, which contains the rest filters.
	// This enables formula evaluating optimization, which requires filters of
	// a single table.
	InnerTableFilter ast.ExprNode
	MultiTableFilter ast.ExprNode

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList     []*ast.SelectField
	DuckDBFormulas map[string]sqltypes.Row
}

func NewLoopJoinPlan(outerJoinIndex, innerJoinIndex int, outerBaseID, outerTableID, outerTableName, outerColumnKey, outerColumnName, innerBaseID, innerTableID, innerTableName, innerColumnKey, innerColumnName string, innerTableFilter, multiTableFilter ast.ExprNode) *PlanNode {
	op := new(LoopJoinOp)
	op.OuterBaseID = outerBaseID
	op.OuterTableID = outerTableID
	op.OuterTableName = outerTableName
	op.OuterJoinIndex = outerJoinIndex
	op.OuterColumnKey = outerColumnKey
	op.OuterColumnName = outerColumnName
	op.InnerBaseID = innerBaseID
	op.InnerTableID = innerTableID
	op.InnerTableName = innerTableName
	op.InnerJoinIndex = innerJoinIndex
	op.InnerColumnKey = innerColumnKey
	op.InnerColumnName = innerColumnName
	op.InnerTableFilter = innerTableFilter
	op.MultiTableFilter = multiTableFilter
	return newPlanNode(op)
}

func (op *LoopJoinOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Loop Join on %s.%s = %s.%s",
		op.OuterTableName,
		op.OuterColumnName,
		op.InnerTableName,
		op.InnerColumnName,
	)
}

type MergeJoinOp struct {
	OuterBaseID     string
	OuterTableID    string
	OuterTableName  string
	OuterJoinIndex  int
	OuterColumnKey  string
	OuterColumnName string
	InnerBaseID     string
	InnerTableID    string
	InnerTableName  string
	InnerJoinIndex  int
	InnerColumnKey  string
	InnerColumnName string
	Descending      bool

	Filter ast.ExprNode

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField
}

func NewMergeJoinPlan(outerJoinIndex, innerJoinIndex int, outerBaseID, outerTableID, outerTableName, outerColumnKey, outerColumnName, innerBaseID, innerTableID, innerTableName, innerColumnKey, innerColumnName string, filter ast.ExprNode) *PlanNode {
	op := new(MergeJoinOp)
	op.OuterBaseID = outerBaseID
	op.OuterTableID = outerTableID
	op.OuterTableName = outerTableName
	op.OuterJoinIndex = outerJoinIndex
	op.OuterColumnKey = outerColumnKey
	op.OuterColumnName = outerColumnName
	op.InnerBaseID = innerBaseID
	op.InnerTableID = innerTableID
	op.InnerTableName = innerTableName
	op.InnerJoinIndex = innerJoinIndex
	op.InnerColumnKey = innerColumnKey
	op.InnerColumnName = innerColumnName
	op.Filter = filter
	return newPlanNode(op)
}

func (op *MergeJoinOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Merge Join on %s.%s = %s.%s",
		op.OuterTableName,
		op.OuterColumnName,
		op.InnerTableName,
		op.InnerColumnName,
	)
}

type SortGroupOp struct {
	GroupClause  *ast.GroupByClause
	HavingClause *ast.HavingClause
	AggFunctions []ast.AggFuncNode
	SortKeys     []SortKey
	SortPrefix   int
	ForceInMem   bool
}

func NewSortGroupPlan(groupClause *ast.GroupByClause, havingClause *ast.HavingClause, aggFunctions []ast.AggFuncNode, sortKeys []SortKey, sortPrefix int) *PlanNode {
	op := new(SortGroupOp)
	op.GroupClause = groupClause
	op.HavingClause = havingClause
	op.AggFunctions = aggFunctions
	op.SortKeys = sortKeys
	op.SortPrefix = sortPrefix
	return newPlanNode(op)
}

func (op *SortGroupOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "SortGroup")
}

type HashGroupOp struct {
	GroupClause  *ast.GroupByClause
	HavingClause *ast.HavingClause
	AggFunctions []ast.AggFuncNode
	SortKeys     []SortKey
}

func NewHashGroupPlan(groupClause *ast.GroupByClause, havingClause *ast.HavingClause, aggFunctions []ast.AggFuncNode, sortKeys []SortKey) *PlanNode {
	op := new(HashGroupOp)
	op.GroupClause = groupClause
	op.HavingClause = havingClause
	op.AggFunctions = aggFunctions
	op.SortKeys = sortKeys
	return newPlanNode(op)
}

func (op *HashGroupOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "HashGroup")
}

// used for process aggs for group by multi-select and collaborator
type ExtendedField struct {
	Key  string
	Type string
	Expr ast.ExprNode
}

type MultiValueGroupOp struct {
	// The actual running execution column,
	//  in the case of multi value group,
	// if there is a AVG aggregation, it will contain additional SUN and COUNT expr for AVG calculation.
	ExtendedFields []ExtendedField
	// for multi-select and collaborator column, we will group by each single element,
	// so we stored the column's keys for processing
	MultiValueGroupKeys []string
	// AssistsAvgKeysMap
	// used for get sum and count value from DuckDB result.
	// the key is AvgExpr.Text(), the Value is the SumExpr and CountExpr's key.
	AssistsAvgKeysMap map[string][]string
}

func NewMultiValueGroupPlan(extendFields []ExtendedField, singleGroupKeys []string, assistsAvgKeysMap map[string][]string) *PlanNode {
	op := new(MultiValueGroupOp)
	op.ExtendedFields = extendFields
	op.MultiValueGroupKeys = singleGroupKeys
	op.AssistsAvgKeysMap = assistsAvgKeysMap
	return newPlanNode(op)
}

func (op *MultiValueGroupOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "MultiValueGroup")
}

type DedupOp struct {
	SortKeys   []SortKey
	SortPrefix int
	ForceInMem bool
}

func NewDedupPlan(sortKeys []SortKey, sortPrefix int) *PlanNode {
	op := new(DedupOp)
	op.SortKeys = sortKeys
	op.SortPrefix = sortPrefix
	return newPlanNode(op)
}

func (op *DedupOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Dedup")
}

type SortOp struct {
	SortKeys   []SortKey
	SortPrefix int
	ForceInMem bool
}

func NewSortPlan(sortKeys []SortKey, sortPrefix int) *PlanNode {
	op := new(SortOp)
	op.SortKeys = sortKeys
	op.SortPrefix = sortPrefix
	return newPlanNode(op)
}

func (op *SortOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Sort")
}

type LimitOp struct {
	Offset int64
	Count  int64
	Skip   bool
}

func NewLimitPlan(offset, count int64, skip bool) *PlanNode {
	op := new(LimitOp)
	op.Offset = offset
	op.Count = count
	op.Skip = skip
	return newPlanNode(op)
}

func (op *LimitOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Limit")
}

type SelectOp struct {
	Projections []*Projection
}

type Projection struct {
	// Key is the key used in the return kv pairs. It can be column key or
	// column name.
	Key string

	BaseID    string
	TableID   string
	JoinIndex int
	ColumnKey string

	IDToNames map[string]string

	IsMultiSelect bool

	// convert link row_id
	ProcessLink bool

	TimeFormat string

	ConvertUTC bool
}

func NewSelectPlan(projections []*Projection) *PlanNode {
	op := new(SelectOp)
	op.Projections = projections
	return newPlanNode(op)
}

func (op *SelectOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Select")
}

type ColumnInfo struct {
	TableID    string
	ColumnKey  string
	ColumnKind sqltypes.Kind
}

type LinkInfo struct {
	TableID      string
	LinkID       string
	IsLinkedBack bool
}

type SortKey struct {
	// To compatible with the old single table planner, TableName will only be
	// effective in the GroupOp/SortOp/DedupOp of a join query.
	BaseID    string
	TableID   string
	JoinIndex int
	ColumnKey string
	Reverse   bool
	SortMap   map[string]int
	// for multiple-select and collaborator, we will aggregate each of these elements individually.
	MultiValueGroup bool
}

type Qualifier interface{}

type EqualQual struct {
	Kind   sqltypes.Kind
	Values []interface{}
}

func NewEqualQual(kind sqltypes.Kind, values ...interface{}) *EqualQual {
	return &EqualQual{Kind: kind, Values: values}
}

type RangeQual struct {
	Kind     sqltypes.Kind
	Lower    interface{}
	LowerInc bool
	Upper    interface{}
	UpperInc bool
}

func NewRangeQual(kind sqltypes.Kind, lower, upper interface{}, lowerInc, upperInc bool) *RangeQual {
	return &RangeQual{
		Kind:     kind,
		Lower:    lower,
		LowerInc: lowerInc,
		Upper:    upper,
		UpperInc: upperInc,
	}
}

type LikeQual struct {
	Value string
}

func NewLikeQual(value string) *LikeQual {
	return &LikeQual{Value: value}
}

type SliceQual struct {
	Values []string
}

func NewSliceQual(values ...string) *SliceQual {
	return &SliceQual{Values: values}
}

type InsertOp struct {
	TableID string
	Rows    []sqltypes.Row
	KV      bool
	UID     string
	Token   string
}

func NewInsertPlan(tableID string, rows []sqltypes.Row, kv bool, uid, token string) *PlanNode {
	op := new(InsertOp)
	op.TableID = tableID
	op.Rows = rows
	op.KV = kv
	op.UID = uid
	op.Token = token
	return newPlanNode(op)
}

func (op *InsertOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Insert")
}

type UpdateOp struct {
	TableID string
	Row     sqltypes.Row
	UID     string
	Token   string
}

func NewUpdatePlan(tableID string, row sqltypes.Row, uid, token string) *PlanNode {
	op := new(UpdateOp)
	op.TableID = tableID
	op.Row = row
	op.UID = uid
	op.Token = token
	return newPlanNode(op)
}

func (op *UpdateOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Update")
}

type DeleteOp struct {
	TableID string
	Token   string
}

func NewDeletePlan(tableID string, token string) *PlanNode {
	op := new(DeleteOp)
	op.TableID = tableID
	op.Token = token
	return newPlanNode(op)
}

func (op *DeleteOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Delete")
}
