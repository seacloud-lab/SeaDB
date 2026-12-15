package optimizer

import (
	"math"
	"reflect"
	"sort"

	"github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
)

// JoinPlans contains TableSet structures, which represent all basic tables of
// a query, as well as all possible intermediate join tables.
// For example, if there are 3 tables, the join tree is:
//
//	level 0: [t1], [t2], [t3]
//	level 1: [t1, t2], [t1, t3], [t2, t3]
//	level 2: [t1, t2, t3]
//
// The planner will use the JoinPlans to search all possible join paths.
type JoinPlans struct {
	levels [][]*TableSet
}

func (tree *JoinPlans) Height() int {
	return len(tree.levels)
}

func (tree *JoinPlans) Level(l int) []*TableSet {
	return tree.levels[l]
}

func (tree *JoinPlans) Get(level, index int) *TableSet {
	return tree.levels[level][index]
}

func (tree *JoinPlans) Set(level, index int, tableSet *TableSet) {
	for i := len(tree.levels); i <= level; i++ {
		tree.levels = append(tree.levels, []*TableSet{})
	}
	for j := len(tree.levels[level]); j <= index; j++ {
		tree.levels[level] = append(tree.levels[level], nil)
	}
	tree.levels[level][index] = tableSet
}

func (tree *JoinPlans) Find(elements ...*TableElement) (*TableSet, bool) {
	if len(elements) == 0 || len(elements) > tree.Height() {
		return nil, false
	}

	sort.Slice(elements, func(i, j int) bool {
		v1 := MakeTableKey(elements[i].baseID, elements[i].tableID)
		v2 := MakeTableKey(elements[j].baseID, elements[j].tableID)
		return v1 < v2
	})
	for _, tableSet := range tree.levels[len(elements)-1] {
		if reflect.DeepEqual(tableSet.tableElems, elements) {
			return tableSet, true
		}
	}

	return nil, false
}

type JoinTree struct {
	root *JoinNode
}

type JoinNode struct {
	joinType ast.JoinType

	left  *JoinNode
	right *JoinNode

	elements       []*TableElement
	onExpr         ast.ExprNode
	joinConditions []JoinCondition

	predicates           []ast.ExprNode
	plans                *PlanGroup
	tableRows            float64
	predicateSelectivity float64
	sizePerRow           float64
}

func (tree *JoinTree) Find(elements ...*TableElement) (*JoinNode, bool) {
	if len(elements) == 0 {
		return nil, false
	}

	sort.Slice(elements, func(i, j int) bool {
		v1 := MakeTableKey(elements[i].baseID, elements[i].tableID)
		v2 := MakeTableKey(elements[j].baseID, elements[j].tableID)
		return v1 < v2
	})

	// When pushing down WHERE conditions to LEFT JOIN, they are only pushed to the left branch.
	// This is because if they are pushed to the right branch, then when the condition
	// is not satisfied, the LEFT JOIN would still output the left-branch row with NULLs
	// on the right, whereas in reality this row should be filtered out.
	var dfs func(node *JoinNode) (*JoinNode, bool)
	dfs = func(node *JoinNode) (*JoinNode, bool) {
		if node == nil {
			return nil, false
		}

		if reflect.DeepEqual(node.elements, elements) {
			return node, true
		}

		// Always check left branch
		if n, ok := dfs(node.left); ok {
			return n, true
		}

		// Only INNER JOIN is allowed to search right branch
		if node.joinType == ast.InnerJoin {
			if n, ok := dfs(node.right); ok {
				return n, true
			}
		}

		return nil, false
	}

	return dfs(tree.root)
}

type TableSet struct {
	// tableElems is a sorted slice of table elements.
	tableElems []*TableElement

	// predicates store conditions from WHERE clause. They shall be connected
	// by AND operators.
	// Planner simply not push down predicates if there are more than one
	// table involved. So it will be empty unless the TableSet sits at the top
	// or bottom level of JoinPlans.
	predicates []ast.ExprNode

	// plans store best possible plans.
	plans *PlanGroup

	// tableRows is the number of rows in basic tables, or estimated number of
	// joint rows in join tables. It includes rows that do not satisfy the
	// predicates.
	tableRows float64

	// predicatesSelectivity is the selectivity of predicates.
	predicateSelectivity float64

	// sizePerRow is the size of per row in table set.
	sizePerRow float64

	// leftJoinTree is a left join tree structure created based on the JoinTable.
	// If leftJoinTree is not nil, then all other fields in TableSet are empty,
	// and tableElms contains only the first table of the left join as a representative.
	leftJoinTree *JoinTree
}

type TableElement struct {
	baseID  string
	tableID string
}

func newTableSet(elements ...*TableElement) *TableSet {
	sort.Slice(elements, func(i, j int) bool {
		v1 := MakeTableKey(elements[i].baseID, elements[i].tableID)
		v2 := MakeTableKey(elements[j].baseID, elements[j].tableID)
		return v1 < v2
	})
	tableSet := new(TableSet)
	tableSet.tableElems = elements
	tableSet.plans = newPlanGroup()
	return tableSet
}

type PlanGroup struct {
	startupItems []PlanGroupItem
	startupIndex map[string]int
	overallItems []PlanGroupItem
	overallIndex map[string]int
}

type PlanGroupItem struct {
	Key  string
	Plan *plan.PlanNode
}

func newPlanGroup() *PlanGroup {
	group := new(PlanGroup)
	group.startupIndex = make(map[string]int)
	group.overallIndex = make(map[string]int)
	return group
}

func (group *PlanGroup) GetSPlan(key string) *plan.PlanNode {
	i, ok := group.startupIndex[key]
	if !ok {
		return nil
	}
	return group.startupItems[i].Plan
}

func (group *PlanGroup) SetSPlan(key string, plan *plan.PlanNode) {
	item := PlanGroupItem{Key: key, Plan: plan}
	i, ok := group.startupIndex[key]
	if ok {
		group.startupItems[i] = item
		return
	}
	group.startupItems = append(group.startupItems, item)
	group.startupIndex[key] = len(group.startupItems) - 1
}

func (group *PlanGroup) GetOPlan(key string) *plan.PlanNode {
	i, ok := group.overallIndex[key]
	if !ok {
		return nil
	}
	return group.overallItems[i].Plan
}

func (group *PlanGroup) SetOPlan(key string, plan *plan.PlanNode) {
	item := PlanGroupItem{Key: key, Plan: plan}
	i, ok := group.overallIndex[key]
	if ok {
		group.overallItems[i] = item
		return
	}
	group.overallItems = append(group.overallItems, item)
	group.overallIndex[key] = len(group.overallItems) - 1
}

func (group *PlanGroup) SItems() []PlanGroupItem {
	return group.startupItems
}

func (group *PlanGroup) OItems() []PlanGroupItem {
	return group.overallItems
}

func (group *PlanGroup) Plans() []*plan.PlanNode {
	var plans []*plan.PlanNode
	for _, item := range group.startupItems {
		plans = append(plans, item.Plan)
	}
	for _, item := range group.overallItems {
		plans = append(plans, item.Plan)
	}
	return plans
}

func (group *PlanGroup) Size() int {
	var size int
	size += len(group.startupItems)
	size += len(group.overallItems)
	return size
}

func mixPredicates(items ...[]ast.ExprNode) ast.ExprNode {
	expr := new(ast.BoolExpr)
	expr.BoolOp = ast.AndExprType

	for _, item := range items {
		expr.Args = append(expr.Args, item...)
	}

	if len(expr.Args) == 0 {
		return nil
	} else if len(expr.Args) == 1 {
		return expr.Args[0]
	} else {
		return expr
	}
}

func costSorting(rows float64) float64 {
	if rows <= 1 {
		return 0
	}
	return rows * math.Log2(rows)
}

func costHash(rows float64) float64 {
	if rows <= 0 {
		return 0
	}
	return rows * HashGroupCost
}

func costBuffering(rows float64) float64 {
	if rows < 100000 {
		return 0
	}
	return BufferCost * float64(rows)
}

func costTableScan(stats *plan.TableStats) float64 {
	return float64(stats.RowCount) * (SeqGetCost + stats.SizePerRow/100*SeqIOCost)
}

func costIndexScan(indexID string, isPrimaryKey bool, stats *plan.TableStats, selectivity float64) float64 {
	if isPrimaryKey {
		return float64(stats.RowCount) * selectivity * (SeqGetCost + stats.SizePerRow/100*SeqIOCost)
	}
	return float64(stats.RowCount) * selectivity * (SeqGetCost + stats.SizePerItem[indexID]/100*SeqIOCost + RandGetCost + stats.SizePerRow/100*RandIOCost)
}

func costLoopJoins(qc *queryContext, outerPlan *plan.PlanNode, indexID string, isPrimaryKey bool, conds []*JoinCondition, tableStats map[string]*plan.TableStats) float64 {
	firstCond := conds[0]
	var (
		cardinality float64

		outerTableRowCount    = float64(tableStats[MakeTableKey(firstCond.Base1ID, firstCond.Table1ID)].RowCount)
		innerTableRowCount    = float64(tableStats[MakeTableKey(firstCond.Base2ID, firstCond.Table2ID)].RowCount)
		innerTableSizePerRow  = tableStats[MakeTableKey(firstCond.Base2ID, firstCond.Table2ID)].SizePerRow
		innerIndexSizePerItem = tableStats[MakeTableKey(firstCond.Base2ID, firstCond.Table2ID)].SizePerItem[indexID]
	)

	var joinsPerOuterRow float64 = 1
	var totalJoins float64 = outerPlan.Cost.OutputRows

	for _, cond := range conds {
		count := getElementsCount(qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
		cardinality1, ok1 := getCardinality(qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
		cardinality2, ok2 := getCardinality(qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)

		if !ok1 && !ok2 {
			cardinality = min(outerTableRowCount, innerTableRowCount)
		} else if ok1 && ok2 {
			cardinality = max(cardinality1, cardinality2)
		} else if ok1 {
			cardinality = cardinality1
		} else {
			cardinality = cardinality2
		}

		if cardinality > 0 {
			joinsPerOuterRow = joinsPerOuterRow * (innerTableRowCount / cardinality)
		}

		totalJoins = totalJoins * count * joinsPerOuterRow
	}

	// There is a special case that the inner table is small enough to fit in
	// memory, where the max number of KV lookups is limited to
	// innerTableRowCount.
	if innerTableRowCount < 1000 {
		totalJoins = min(totalJoins, innerTableRowCount)
	}

	if isPrimaryKey {
		overallCost := outerPlan.Cost.OverallCost + totalJoins*(RandGetCost+innerTableSizePerRow/100*RandIOCost)
		return overallCost
	} else {
		overallCost := outerPlan.Cost.OverallCost + totalJoins*(RandGetCost+innerIndexSizePerItem/100*RandIOCost+RandGetCost+innerTableSizePerRow/100*RandIOCost)
		return overallCost
	}
}

func contains(list []*TableElement, str string) bool {
	for _, item := range list {
		key := MakeTableKey(item.baseID, item.tableID)
		if key == str {
			return true
		}
	}
	return false
}

func containsString(list []string, str string) bool {
	for _, item := range list {
		if item == str {
			return true
		}
	}
	return false
}
