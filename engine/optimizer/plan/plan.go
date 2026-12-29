package plan

import (
	"bytes"
	"fmt"

	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
)

type JoinOpType string

const (
	JoinOpEqual JoinOpType = "equal"
	JoinOpIn    JoinOpType = "in"

	AutoLinkBatchSize = 100
)

// PlanNode is the node of a logical plan tree.
type PlanNode struct {
	Children []*PlanNode
	Cost     PlanCost
	Op       PlanOp

	// SortKeys stores current sort keys of the plan. It is used to compatible
	// with old planner, and only functions at searchAggregationPlans().
	SortKeys []SortKey

	MemSize int64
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
	SizePerRow  float64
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
	AutoLinks []*AutoLinkPlan
	BaseID    string
	TableID   string
	TableName string
	JoinIndex int
	Filter    ast.ExprNode

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField

	// In some cases, like when there is no group_op etc,
	// the offset can be processed directly by scan_op, which avoids calculate too many useless rows (formula).
	// When scan_op's offset is greater than 0, the optimization will be enabled.
	Offset int64
}

// LinkFormula carries a resolved formula and its query-local linked-row predicate.
type LinkFormula struct {
	sqltypes.LinkFormulaInfo
	Filter        ast.ExprNode
	FilterColumns []string
}

// PreparedAutoLink groups the outputs requested from a single auto-link JOIN.
// Unlike sqltypes.AutoLinkInfo, these flags and formulas are query-specific.
type PreparedAutoLink struct {
	*sqltypes.AutoLinkInfo
	// ComputeAutoLink is true if the source auto-link column itself is referenced.
	ComputeAutoLink bool
	// LinkFormulas contains only the referenced formulas using this auto-link.
	LinkFormulas []LinkFormula
}

type AutoLinkPlan struct {
	// ComputeAutoLink controls whether to generate and refill the auto-link
	// column itself. It is false when only its link-formula columns are referenced;
	// the JOIN still runs to compute LinkFormulas.
	ComputeAutoLink       bool
	LinkFormulas          []LinkFormula
	JoinPlan              *PlanNode
	HashJoinBuildScanPlan *PlanNode
	ColumnKey             string
	OtherTableID          string
	OtherTableName        string
	DstMatchColumnKeys    []string
	DisplayColumnKey      string
	DisplayColumnName     string
	DisplayColumnKind     sqltypes.Kind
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

func (op *TableScanOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Table Scan on %s", op.TableName)
}

type IndexScanOp struct {
	AutoLinks   []*AutoLinkPlan
	BaseID      string
	TableID     string
	TableName   string
	IndexID     string
	Descending  bool
	ColumnKeys  []string
	ColumnNames []string
	IndexQuals  []Qualifier
	Filter      ast.ExprNode
	JoinIndex   int

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField
}

func NewIndexScanPlan(joinIndex int, baseID, tableID, tableName, indexID string, columnKeys, columnNames []string, indexQuals []Qualifier, filter ast.ExprNode) *PlanNode {
	op := new(IndexScanOp)
	op.BaseID = baseID
	op.TableID = tableID
	op.TableName = tableName
	op.JoinIndex = joinIndex
	op.ColumnKeys = columnKeys
	op.ColumnNames = columnNames
	op.IndexID = indexID
	op.IndexQuals = indexQuals
	op.Filter = filter
	return newPlanNode(op)
}

func (op *IndexScanOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Index Scan on %v with ", op.TableName)

	for i, qual := range op.IndexQuals {
		if i > 0 {
			buf.WriteString(" and ")
		}
		switch x := qual.(type) {
		case *EqualQual:
			fmt.Fprintf(buf, "%s = %v", op.ColumnNames[i], x.Values)
		case *RangeQual:
			var loInc, upInc string
			if x.LowerInc {
				loInc = "="
			}
			if x.UpperInc {
				upInc = "="
			}
			if x.Lower == nil && x.Upper == nil {
				fmt.Fprintf(buf, "%s", op.ColumnNames[i])
			} else if x.Lower != nil && x.Upper == nil {
				fmt.Fprintf(buf, "%s >%s %v", op.ColumnNames[i], loInc, x.Lower)
			} else if x.Lower == nil && x.Upper != nil {
				fmt.Fprintf(buf, "%s <%s %v", op.ColumnNames[i], upInc, x.Upper)
			} else {
				fmt.Fprintf(buf, "%v <%s %s <%s %v", x.Lower, loInc, op.ColumnNames[i], upInc, x.Upper)
			}
		case *LikeQual:
			fmt.Fprintf(buf, "%s like %s%%", op.ColumnNames[i], x.Value)
		case *SliceQual:
			fmt.Fprintf(buf, "%s = %v", op.ColumnNames[i], x.Values)
		}
	}
}

type TableStats struct {
	BaseID      string
	TableID     string
	Name        string
	RowCount    int64
	SizePerRow  float64
	SizePerItem map[string]float64
}

type LoopJoinOp struct {
	// Join columns are in index order, including for a single-column join.
	OuterColumnKeys  []string
	OuterColumnNames []string
	InnerColumnKeys  []string
	InnerColumnNames []string

	AutoLinks      []*AutoLinkPlan
	OuterBaseID    string
	OuterTableID   string
	OuterTableName string
	OuterJoinIndex int
	InnerBaseID    string
	InnerTableID   string
	InnerTableName string
	InnerJoinIndex int
	IndexID        string

	// Filter conditions are spilt to two groups in JoinLoopOp:
	//  1. inner table filter, which contains filters of inner table.
	//  2. multi table filter, which contains the rest filters.
	// This enables formula evaluating optimization, which requires filters of
	// a single table.
	InnerTableFilter ast.ExprNode
	MultiTableFilter ast.ExprNode

	// The OnFilter is used to check whether the outer table and the inner table match.
	// When used in a LEFT JOIN, if the OnFilter condition is not satisfied, it is treated
	// as having no matching row, which is fundamentally different from MultiTableFilter.
	OnFilter ast.ExprNode
	joinType ast.JoinType

	OpType JoinOpType

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField
}

func NewLoopJoinPlan(outerJoinIndex, innerJoinIndex int, outerBaseID, outerTableID, outerTableName, outerColumnKey, outerColumnName, innerBaseID, innerTableID, innerTableName, innerColumnKey, innerColumnName, indexID string, innerTableFilter, multiTableFilter ast.ExprNode, joinType ast.JoinType, onFilter ast.ExprNode, opType JoinOpType) *PlanNode {
	op := new(LoopJoinOp)
	op.OuterBaseID = outerBaseID
	op.OuterTableID = outerTableID
	op.OuterTableName = outerTableName
	op.OuterJoinIndex = outerJoinIndex
	op.OuterColumnKeys = []string{outerColumnKey}
	op.OuterColumnNames = []string{outerColumnName}
	op.InnerBaseID = innerBaseID
	op.InnerTableID = innerTableID
	op.InnerTableName = innerTableName
	op.InnerJoinIndex = innerJoinIndex
	op.InnerColumnKeys = []string{innerColumnKey}
	op.InnerColumnNames = []string{innerColumnName}
	op.IndexID = indexID
	op.InnerTableFilter = innerTableFilter
	op.MultiTableFilter = multiTableFilter
	op.joinType = joinType
	op.OnFilter = onFilter
	op.OpType = opType
	return newPlanNode(op)
}

func (op *LoopJoinOp) explain(buf *bytes.Buffer) {
	explainJoinKeys(buf, "Loop Join", op.OuterTableName, op.InnerTableName, op.OuterColumnNames, op.InnerColumnNames)
	fmt.Fprintf(buf, " with index %v", op.IndexID)
}

func (op *LoopJoinOp) IsLeftJoin() bool {
	return op.joinType == ast.LeftJoin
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

	// The OnFilter is used to check whether the outer table and the inner table match.
	// When used in a LEFT JOIN, if the OnFilter condition is not satisfied, it is treated
	// as having no matching row, which is fundamentally different from MultiTableFilter.
	OnFilter ast.ExprNode
	joinType ast.JoinType

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField
}

func NewMergeJoinPlan(outerJoinIndex, innerJoinIndex int, outerBaseID, outerTableID, outerTableName, outerColumnKey, outerColumnName, innerBaseID, innerTableID, innerTableName, innerColumnKey, innerColumnName string, filter ast.ExprNode, joinType ast.JoinType, onFilter ast.ExprNode) *PlanNode {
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
	op.joinType = joinType
	op.OnFilter = onFilter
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

func (op *MergeJoinOp) IsLeftJoin() bool {
	return op.joinType == ast.LeftJoin
}

type HashJoinOp struct {
	// Join keys, in matching order on both sides.
	OuterColumnKeys  []string
	OuterColumnNames []string
	InnerColumnKeys  []string
	InnerColumnNames []string

	OuterBaseID    string
	OuterTableID   string
	OuterTableName string
	OuterJoinIndex int
	InnerBaseID    string
	InnerTableID   string
	InnerTableName string
	InnerJoinIndex int

	Filter ast.ExprNode

	// The OnFilter is used to check whether the outer table and the inner table match.
	// When used in a LEFT JOIN, if the OnFilter condition is not satisfied, it is treated
	// as having no matching row, which is fundamentally different from MultiTableFilter.
	OnFilter ast.ExprNode
	joinType ast.JoinType

	OpType JoinOpType

	// SelectList is empty unless current operator is the root operator of a
	// JOIN tree.
	SelectList []*ast.SelectField
}

func NewHashJoinPlan(outerJoinIndex, innerJoinIndex int, outerBaseID, outerTableID, outerTableName, outerColumnKey, outerColumnName, innerBaseID, innerTableID, innerTableName, innerColumnKey, innerColumnName string, filter ast.ExprNode, joinType ast.JoinType, onFilter ast.ExprNode, opType JoinOpType) *PlanNode {
	op := new(HashJoinOp)
	op.OuterBaseID = outerBaseID
	op.OuterTableID = outerTableID
	op.OuterTableName = outerTableName
	op.OuterJoinIndex = outerJoinIndex
	op.InnerBaseID = innerBaseID
	op.InnerTableID = innerTableID
	op.InnerTableName = innerTableName
	op.InnerJoinIndex = innerJoinIndex
	op.OuterColumnKeys = []string{outerColumnKey}
	op.OuterColumnNames = []string{outerColumnName}
	op.InnerColumnKeys = []string{innerColumnKey}
	op.InnerColumnNames = []string{innerColumnName}
	op.Filter = filter
	op.joinType = joinType
	op.OnFilter = onFilter
	op.OpType = opType
	return newPlanNode(op)
}

func (op *HashJoinOp) explain(buf *bytes.Buffer) {
	explainJoinKeys(buf, "Hash Join", op.OuterTableName, op.InnerTableName, op.OuterColumnNames, op.InnerColumnNames)
}

func explainJoinKeys(buf *bytes.Buffer, algorithm, outerTable, innerTable string, outerNames, innerNames []string) {
	fmt.Fprintf(buf, "%s on ", algorithm)
	for i, name := range outerNames {
		if i > 0 {
			buf.WriteString(" AND ")
		}
		fmt.Fprintf(buf, "%s.%s = %s.%s", outerTable, name, innerTable, innerNames[i])
	}
}

func (op *HashJoinOp) IsLeftJoin() bool {
	return op.joinType == ast.LeftJoin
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

	TimeFormat string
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
	Replace bool
}

func NewInsertPlan(tableID string, rows []sqltypes.Row, kv bool, uid, token string, replace bool) *PlanNode {
	op := new(InsertOp)
	op.TableID = tableID
	op.Rows = rows
	op.KV = kv
	op.UID = uid
	op.Token = token
	op.Replace = replace
	return newPlanNode(op)
}

func (op *InsertOp) explain(buf *bytes.Buffer) {
	if op.Replace {
		fmt.Fprintf(buf, "Replace")
	} else {
		fmt.Fprintf(buf, "Insert")
	}
}

type UpdateOp struct {
	AutoLinks     []*AutoLinkPlan
	TableID       string
	TableName     string
	Filter        ast.ExprNode
	RefColumns    []string
	FilterColumns []string
	ReusedColumns map[string]int
	SetColumnKeys []string
	SetValues     []*ast.ValueExpr
	UID           string
	Token         string
}

func NewUpdatePlan(tableID string, filter ast.ExprNode, tableName string, refColumns, filterColumns []string, reusedColumns map[string]int, setColumnKeys []string, setValues []*ast.ValueExpr, uid, token string) *PlanNode {
	op := new(UpdateOp)
	op.TableID = tableID
	op.TableName = tableName
	op.Filter = filter
	op.RefColumns = refColumns
	op.FilterColumns = filterColumns
	op.ReusedColumns = reusedColumns
	op.SetColumnKeys = setColumnKeys
	op.SetValues = setValues
	op.UID = uid
	op.Token = token
	return newPlanNode(op)
}

func (op *UpdateOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Update")
}

type DeleteOp struct {
	AutoLinks     []*AutoLinkPlan
	TableID       string
	TableName     string
	Filter        ast.ExprNode
	RefColumns    []string
	FilterColumns []string
	ReusedColumns map[string]int
	Token         string
}

func NewDeletePlan(tableID string, filter ast.ExprNode, tableName string, refColumns, filterColumns []string, reusedColumns map[string]int, token string) *PlanNode {
	op := new(DeleteOp)
	op.TableID = tableID
	op.TableName = tableName
	op.Filter = filter
	op.RefColumns = refColumns
	op.FilterColumns = filterColumns
	op.ReusedColumns = reusedColumns
	op.Token = token
	return newPlanNode(op)
}

func (op *DeleteOp) explain(buf *bytes.Buffer) {
	fmt.Fprintf(buf, "Delete")
}
