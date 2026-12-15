package optimizer

import (
	"errors"
	"fmt"
	"slices"
	"sort"

	formulaAST "github.com/seafileltd/sea-db/engine/formula/parser"
	plans "github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
)

var (
	SeqGetCost    float64
	RandGetCost   float64
	SeqIOCost     float64
	RandIOCost    float64
	BufferCost    float64
	HashGroupCost float64

	ErrExecCostExceeded       = errors.New("execution cost exceeded")
	ErrHashJoinMemoryExceeded = errors.New("hash join memory limit exceeded")

	// When the table is small, FoundationDB may estimate the table size randomly(tableSize = 0 or tableSize != 0), which can lead to different execution plans being chosen in the ci environment.
	// Therefore, in the ci environment, EstimateRowSize is set to true so that the row size is estimated only based on columns.
	EstimateRowSize = false
)

type SelectPlanner struct {
	qc   *queryContext
	stmt *ast.SelectStmt
	tree *JoinPlans

	tables     map[TableKey]*bm.Table
	tableStats map[string]*plans.TableStats

	// interestingOrders is a map from table ID to a list of column keys.
	interestingOrders map[string][]string

	totalMemSize int64

	onlyLoopJoin  bool
	onlyMergeJoin bool
	onlyHashJoin  bool
}

type TableKey struct {
	BaseID  string
	TableID string
}

type BuildJoinPlanFunc func(
	ts *TableSet,
	outerTable *TableSet,
	innerTable *TableSet,
	cond *JoinCondition,
)

func newPlanner(qc *queryContext, flags Flags) *SelectPlanner {
	planner := new(SelectPlanner)
	planner.qc = qc
	planner.tree = new(JoinPlans)
	planner.tableStats = make(map[string]*plans.TableStats)
	planner.tables = make(map[TableKey]*bm.Table)
	planner.onlyLoopJoin = flags.OnlyLoopJoin
	planner.onlyMergeJoin = flags.OnlyMergeJoin
	planner.onlyHashJoin = flags.OnlyHashJoin
	return planner
}

func (planner *SelectPlanner) buildSelectPlan(stmt *ast.SelectStmt) (*plans.PlanNode, error) {
	planner.stmt = stmt

	for _, kvBase := range planner.qc.bases.KV {
		if kvBase == nil {
			continue
		}
		rtx, err := kvBase.NewReadTx()
		if err != nil {
			return nil, fmt.Errorf("failed to start read tx: %w", err)
		}
		defer rtx.Close()
		planner.qc.txById[kvBase.ID] = rtx
	}

	err := planner.buildJoinPlans()
	if err != nil {
		return nil, fmt.Errorf("failed to build join tree: %w", err)
	}
	planner.preprocessPredicates()
	err = planner.attachStatistics()
	if err != nil {
		return nil, fmt.Errorf("failed to attach property and stats: %w", err)
	}
	planner.findInterestingSortOrders()

	node, ok := planner.optimizeCountingTable()
	if ok {
		return node, nil
	}

	planner.searchPrimitivePlans()
	planner.searchIntermediatePlans()
	plan, err := planner.searchAggregationPlans()
	if err != nil {
		hjMemTracker.Release(planner.totalMemSize)
		return nil, err
	}
	if err := planner.buildAutoLinkPlans(plan); err != nil {
		hjMemTracker.Release(planner.totalMemSize)
		return nil, fmt.Errorf("failed to build auto-link plans: %w", err)
	}
	plan.MemSize = planner.totalMemSize

	return plan, nil
}

// buildAutoLinkPlans attaches prepared subplans to source scans and loop-join
// inner tables. Each subplan consumes at most one batch of outer rows,
// so its cost does not include scanning the source table again.
func (planner *SelectPlanner) buildAutoLinkPlans(node *plans.PlanNode) error {
	for _, child := range node.Children {
		overallCost := child.Cost.OverallCost
		if err := planner.buildAutoLinkPlans(child); err != nil {
			return err
		}
		node.Cost.OverallCost = node.Cost.OverallCost + child.Cost.OverallCost - overallCost
	}

	var baseID, tableName string
	var autoLinkPlans *[]*plans.AutoLinkPlan
	// Scan results are shared by links on the same target within this operator;
	// each link still owns its own hash table.
	sharedScanMemory := make(map[string]bool)

	switch x := node.Op.(type) {
	case *plans.TableScanOp:
		baseID, tableName, autoLinkPlans = x.BaseID, x.TableName, &x.AutoLinks
	case *plans.IndexScanOp:
		baseID, tableName, autoLinkPlans = x.BaseID, x.TableName, &x.AutoLinks
	case *plans.LoopJoinOp:
		baseID, tableName, autoLinkPlans = x.InnerBaseID, x.InnerTableName, &x.AutoLinks
	default:
		return nil
	}

	uniqueScanPlans := make(map[string]*plans.PlanNode)

	for _, linkInfo := range planner.qc.autoLinks[MakeTableKey(baseID, tableName)] {
		base := planner.qc.bases.KV[baseID]
		table, err := base.GetTableByID(linkInfo.TableID, false, planner.qc.tx)
		if err != nil {
			return err
		}
		otherTable, err := base.GetTableByID(linkInfo.OtherTableID, false, planner.qc.tx)
		if err != nil {
			return err
		}
		matchConditions := linkInfo.MatchConditions

		innerStatsKey := MakeTableKey(baseID, otherTable.Id)
		innerStats := planner.tableStats[innerStatsKey]
		if innerStats == nil {
			rowCount, err := otherTable.RowCount()
			if err != nil {
				return err
			}

			innerStats = &plans.TableStats{BaseID: baseID, TableID: otherTable.Id, Name: otherTable.Name,
				RowCount: rowCount, SizePerItem: make(map[string]float64)}
			if stats, err := otherTable.GetTableStats(); err == nil && stats.RowCount > 0 {
				if !EstimateRowSize {
					innerStats.SizePerRow = float64(stats.TableSize) / float64(stats.RowCount)
				} else {
					innerStats.SizePerRow = estimateRowSizeByColumns(otherTable.Columns)
				}
				for indexID, size := range stats.IndexSize {
					innerStats.SizePerItem[indexID] = float64(size) / float64(stats.RowCount)
				}
			}
			planner.tableStats[innerStatsKey] = innerStats
		}

		outerStats := planner.tableStats[MakeTableKey(baseID, table.Id)]
		outputRows := min(float64(plans.AutoLinkBatchSize), float64(outerStats.RowCount), node.Cost.OutputRows)
		outerInputPlan := plans.NewResultPlan()
		outerInputPlan.Cost.OutputRows = outputRows

		dstScanPlan := plans.NewTableScanPlan(1, baseID, otherTable.Id, otherTable.Name, nil)
		dstScanPlan.Cost = plans.PlanCost{OverallCost: costTableScan(innerStats), OutputRows: float64(innerStats.RowCount), SizePerRow: innerStats.SizePerRow}

		linkPlanner := autoLinkJoinPlanner{
			planner:    planner,
			baseID:     baseID,
			srcTable:   table,
			dstTable:   otherTable,
			matches:    matchConditions,
			sourceRows: float64(outerStats.RowCount),
			outerInput: outerInputPlan,
			targetScan: dstScanPlan,
		}
		joinPlan, cheapestLoopPlan := linkPlanner.buildPlans()
		if _, usesHash := joinPlan.Op.(*plans.HashJoinOp); usesHash {
			// Retained KV rows include raw bytes and decoded/cache storage. Use
			// the same conservative factor as ordinary hash joins, plus row refs.
			cacheBytes := int64(float64(innerStats.RowCount) * innerStats.SizePerRow * 2)
			hashBytes := int64(float64(innerStats.RowCount) * innerStats.SizePerRow * 2)
			reservedBytes := hashBytes
			if !sharedScanMemory[otherTable.Id] {
				reservedBytes += cacheBytes
			}

			if hjMemTracker.CheckExceed(reservedBytes) {
				if cheapestLoopPlan == nil {
					return ErrHashJoinMemoryExceeded
				}
				joinPlan = cheapestLoopPlan
			} else {
				hjMemTracker.Consume(reservedBytes)
				planner.totalMemSize += reservedBytes
				joinPlan.MemSize = hashBytes
				sharedScanMemory[otherTable.Id] = true
			}
		}
		if _, ok := joinPlan.Op.(*plans.HashJoinOp); !ok {
			dstScanPlan = nil
		}

		if dstScanPlan != nil {
			uniqueScanPlans[otherTable.Id] = dstScanPlan
		}

		dstMatchColumnKeys := make([]string, len(matchConditions))
		for i, cond := range matchConditions {
			dstMatchColumnKeys[i] = cond.DstColumn.Key
		}

		autoLinkPlan := plans.AutoLinkPlan{
			ComputeAutoLink:       linkInfo.ComputeAutoLink,
			LinkFormulas:          linkInfo.LinkFormulas,
			JoinPlan:              joinPlan,
			HashJoinBuildScanPlan: dstScanPlan,
			ColumnKey:             linkInfo.ColumnKey,
			OtherTableID:          otherTable.Id,
			OtherTableName:        otherTable.Name,
			DstMatchColumnKeys:    dstMatchColumnKeys,
			DisplayColumnKey:      linkInfo.DisplayColumn.Key,
			DisplayColumnName:     linkInfo.DisplayColumn.Name,
			DisplayColumnKind:     linkInfo.DisplayColumn.Kind,
		}
		node.Cost.OverallCost += joinPlan.Cost.OverallCost
		*autoLinkPlans = append(*autoLinkPlans, &autoLinkPlan)
	}

	for _, scanPlan := range uniqueScanPlans {
		node.Cost.OverallCost += scanPlan.Cost.OverallCost
	}

	return nil
}

type autoLinkJoinPlanner struct {
	planner *SelectPlanner
	baseID  string

	srcTable   *bm.Table
	dstTable   *bm.Table
	matches    []sqltypes.AutoLinkMatch
	sourceRows float64
	outerInput *plans.PlanNode
	targetScan *plans.PlanNode

	conditions     []*JoinCondition
	joinOutputRows float64
}

func (link *autoLinkJoinPlanner) buildPlans() (joinPlan, loopPlan *plans.PlanNode) {
	link.conditions = make([]*JoinCondition, 0, len(link.matches))
	for _, match := range link.matches {
		cond := &JoinCondition{
			Base1ID: link.baseID, Table1ID: link.srcTable.Id, Table1Name: link.srcTable.Name,
			Column1Key: match.SrcColumn.Key, Column1Name: match.SrcColumn.Name,
			Base2ID: link.baseID, Table2ID: link.dstTable.Id, Table2Name: link.dstTable.Name,
			Column2Key: match.DstColumn.Key, Column2Name: match.DstColumn.Name,
			OpType: plans.JoinOpEqual,
		}
		if match.SrcColumn.Type == "list" || match.DstColumn.Type == "list" {
			cond.OpType = plans.JoinOpIn
			cond.ListColumnKey = match.SrcColumn.Key
			if match.DstColumn.Kind == sqltypes.KindSlice {
				cond.ListColumnKey = match.DstColumn.Key
			}
		}
		link.conditions = append(link.conditions, cond)
	}
	link.joinOutputRows = max(link.outerInput.Cost.OutputRows, link.estimateRows(link.conditions))

	joinPlan = link.buildCompositeHashPlan()
	loopPlan = link.buildCompositeLoopPlan()
	singleHash, singleLoop := link.buildSingleKeyPlans(joinPlan == nil)
	if joinPlan == nil {
		joinPlan = singleHash
	}
	// Prefer an eligible composite index when choosing the loop-join candidate.
	if loopPlan == nil {
		loopPlan = singleLoop
	}
	if loopPlan != nil && loopPlan.Cost.OverallCost < joinPlan.Cost.OverallCost {
		joinPlan = loopPlan
	}
	return joinPlan, loopPlan
}

func (link *autoLinkJoinPlanner) buildCompositeHashPlan() *plans.PlanNode {
	// A composite hash key requires scalar equality for every condition.
	if len(link.conditions) < 2 || slices.ContainsFunc(link.conditions, func(cond *JoinCondition) bool {
		return cond.OpType != plans.JoinOpEqual
	}) {
		return nil
	}

	var onFilter ast.ExprNode
	// EncodeValue stores timestamps at millisecond precision.
	if slices.ContainsFunc(link.matches, func(match sqltypes.AutoLinkMatch) bool {
		return match.DstColumn.Kind == sqltypes.KindTime
	}) {
		onFilter = buildAutoLinkOnFilter(link.baseID, link.srcTable, link.dstTable, link.matches, -1)
	}

	first := link.conditions[0]
	p := plans.NewHashJoinPlan(0, 1, first.Base1ID, first.Table1ID, first.Table1Name, first.Column1Key, first.Column1Name,
		first.Base2ID, first.Table2ID, first.Table2Name, first.Column2Key, first.Column2Name, nil, ast.LeftJoin, onFilter, plans.JoinOpEqual)
	op := p.Op.(*plans.HashJoinOp)
	op.OuterColumnKeys, op.OuterColumnNames, op.InnerColumnKeys, op.InnerColumnNames = autoLinkJoinColumns(link.conditions)
	width := float64(len(link.conditions))
	p.Cost.StartUpCost = link.targetScan.Cost.OverallCost + costHash(link.targetScan.Cost.OutputRows*width)
	p.Cost.OverallCost = p.Cost.StartUpCost + costHash(link.outerInput.Cost.OutputRows*width)
	p.Cost.OutputRows = link.joinOutputRows
	return p
}

func (link *autoLinkJoinPlanner) buildCompositeLoopPlan() *plans.PlanNode {
	var cheapest *plans.PlanNode
	_, _, columnKeys, _ := autoLinkJoinColumns(link.conditions)
	for _, index := range link.dstTable.GetIndexes(bm.IndexMatchContains, columnKeys...) {
		// A slice column can produce several index entries for the same row.
		if len(index.ColumnKeys) < 2 || slices.Contains(index.ColumnKinds, sqltypes.KindSlice) {
			continue
		}
		ordered := make([]*JoinCondition, 0, len(link.conditions))
		for _, key := range index.ColumnKeys {
			i := slices.IndexFunc(link.conditions, func(cond *JoinCondition) bool {
				return cond.Column2Key == key && cond.OpType == plans.JoinOpEqual
			})
			if i < 0 {
				break
			}
			ordered = append(ordered, link.conditions[i])
		}
		if len(ordered) < 2 {
			continue
		}
		first := ordered[0]
		onFilter := buildAutoLinkOnFilter(link.baseID, link.srcTable, link.dstTable, link.matches, -1)
		p := plans.NewLoopJoinPlan(0, 1, first.Base1ID, first.Table1ID, first.Table1Name, first.Column1Key, first.Column1Name,
			first.Base2ID, first.Table2ID, first.Table2Name, first.Column2Key, first.Column2Name, index.Id, nil, nil, ast.LeftJoin, onFilter, plans.JoinOpEqual)
		op := p.Op.(*plans.LoopJoinOp)
		op.OuterColumnKeys, op.OuterColumnNames, op.InnerColumnKeys, op.InnerColumnNames = autoLinkJoinColumns(ordered)
		p.Cost.OverallCost = costLoopJoins(link.planner.qc, link.outerInput, index.Id, index.IsPrimaryKey(), ordered, link.planner.tableStats)
		p.Cost.StartUpCost, p.Cost.OutputRows = p.Cost.OverallCost, link.joinOutputRows
		if cheapest == nil || p.Cost.OverallCost < cheapest.Cost.OverallCost {
			cheapest = p
		}
	}
	return cheapest
}

func (link *autoLinkJoinPlanner) buildSingleKeyPlans(buildHash bool) (hashPlan, loopPlan *plans.PlanNode) {
	for i, match := range link.matches {
		cond := link.conditions[i]
		onFilter := buildAutoLinkOnFilter(link.baseID, link.srcTable, link.dstTable, link.matches, i)
		var filterCost float64
		if onFilter != nil {
			filterCost = costHash(link.estimateRows(link.conditions[i : i+1]))
		}

		if buildHash {
			p := link.buildSingleKeyHashPlan(cond, onFilter, filterCost)
			if hashPlan == nil || p.Cost.OverallCost < hashPlan.Cost.OverallCost {
				hashPlan = p
			}
		}

		p := link.buildSingleKeyLoopPlan(match.DstColumn, cond, onFilter, filterCost)
		if p != nil && (loopPlan == nil || p.Cost.OverallCost < loopPlan.Cost.OverallCost) {
			loopPlan = p
		}
	}
	return hashPlan, loopPlan
}

func (link *autoLinkJoinPlanner) buildSingleKeyHashPlan(cond *JoinCondition, onFilter ast.ExprNode, filterCost float64) *plans.PlanNode {
	srcElementsCount := getElementsCount(link.planner.qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
	dstElementsCount := getElementsCount(link.planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)
	p := plans.NewHashJoinPlan(0, 1, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name,
		cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, nil, ast.LeftJoin, onFilter, cond.OpType)
	p.Cost.StartUpCost = link.targetScan.Cost.OverallCost + costHash(link.targetScan.Cost.OutputRows*dstElementsCount)
	p.Cost.OverallCost = p.Cost.StartUpCost + costHash(link.outerInput.Cost.OutputRows*srcElementsCount) + filterCost
	p.Cost.OutputRows = link.joinOutputRows
	return p
}

func (link *autoLinkJoinPlanner) buildSingleKeyLoopPlan(dstColumn *sqltypes.Column, cond *JoinCondition, onFilter ast.ExprNode, filterCost float64) *plans.PlanNode {
	kind := dstColumn.Kind
	if kind == sqltypes.KindSlice {
		kind = dstColumn.ElmtKind
	}
	// The single-key scan compares decoded index values before fetching rows.
	// Datetime index values lose sub-millisecond precision.
	if kind == sqltypes.KindTime {
		return nil
	}

	var cheapest *plans.PlanNode
	for _, index := range link.dstTable.GetIndexes(bm.IndexMatchExact, cond.Column2Key) {
		p := plans.NewLoopJoinPlan(0, 1, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name,
			cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, index.Id, nil, nil, ast.LeftJoin, onFilter, cond.OpType)
		p.Cost.OverallCost = costLoopJoins(link.planner.qc, link.outerInput, index.Id, index.IsPrimaryKey(), []*JoinCondition{cond}, link.planner.tableStats) + filterCost
		p.Cost.StartUpCost, p.Cost.OutputRows = p.Cost.OverallCost, link.joinOutputRows
		if cheapest == nil || p.Cost.OverallCost < cheapest.Cost.OverallCost {
			cheapest = p
		}
	}
	return cheapest
}

func (link *autoLinkJoinPlanner) estimateRows(conditions []*JoinCondition) float64 {
	return estimateAutoLinkJoinRows(link.planner.qc, link.outerInput.Cost.OutputRows, link.sourceRows, link.targetScan.Cost.OutputRows, conditions)
}

func autoLinkJoinColumns(conditions []*JoinCondition) (outerKeys, outerNames, innerKeys, innerNames []string) {
	for _, cond := range conditions {
		outerKeys = append(outerKeys, cond.Column1Key)
		outerNames = append(outerNames, cond.Column1Name)
		innerKeys = append(innerKeys, cond.Column2Key)
		innerNames = append(innerNames, cond.Column2Name)
	}
	return
}

// estimateAutoLinkJoinRows estimates matching pairs for one source batch.
func estimateAutoLinkJoinRows(qc *queryContext, batchRows, outerRows, innerRows float64, conditions []*JoinCondition) float64 {
	rows := batchRows * innerRows
	for _, cond := range conditions {
		outerCardinality, outerKnown := getCardinality(qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
		innerCardinality, innerKnown := getCardinality(qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)
		cardinality := max(outerCardinality, innerCardinality)
		if !outerKnown && !innerKnown {
			cardinality = min(outerRows, innerRows)
		}
		if cardinality > 0 {
			rows /= cardinality
		}
	}
	return rows
}

func buildAutoLinkOnFilter(baseID string, srcTable, dstTable *bm.Table, conditions []sqltypes.AutoLinkMatch, currPos int) ast.ExprNode {
	exprs := make([]ast.ExprNode, 0, len(conditions))
	for i, cond := range conditions {
		if i == currPos {
			continue
		}

		lExpr := &ast.ColumnNameExpr{
			BaseID:    baseID,
			TableID:   srcTable.Id,
			Table:     srcTable.Name,
			Name:      cond.SrcColumn.Name,
			Key:       cond.SrcColumn.Key,
			Type:      cond.SrcColumn.Type,
			Kind:      cond.SrcColumn.Kind,
			JoinIndex: 0,
		}
		rExpr := &ast.ColumnNameExpr{
			BaseID:    baseID,
			TableID:   dstTable.Id,
			Table:     dstTable.Name,
			Name:      cond.DstColumn.Name,
			Key:       cond.DstColumn.Key,
			Type:      cond.DstColumn.Type,
			Kind:      cond.DstColumn.Kind,
			JoinIndex: 1,
		}

		if cond.SrcColumn.Kind == sqltypes.KindSlice {
			exprs = append(exprs, &ast.PatternInExpr{Expr: rExpr, ListColumn: lExpr})
		} else if cond.DstColumn.Kind == sqltypes.KindSlice {
			exprs = append(exprs, &ast.PatternInExpr{Expr: lExpr, ListColumn: rExpr})
		} else {
			exprs = append(exprs, &ast.BinaryOpExpr{
				Op: ast.EQ,
				L:  lExpr,
				R:  rExpr,
			})
		}
	}
	return mixPredicates(exprs)
}

func (planner *SelectPlanner) buildJoinPlans() error {
	if planner.stmt.From == nil {
		return nil
	}

	// For the first level, we add the basic tables and join tables.
	index := 0
	for _, ref := range planner.stmt.From.Refs.List {
		switch x := ref.(type) {
		case *ast.TableRef:
			baseID := x.Name.Schema
			kvBase, ok := planner.qc.bases.KV[baseID]
			if !ok {
				return fmt.Errorf("failed to get base %s", x.Name.Schema)
			}
			table, err := kvBase.GetTableByName(x.Name.Name, false, nil)
			if err != nil {
				return fmt.Errorf("failed to get dc table %s: %w", x.Name.Name, err)
			}
			planner.tables[TableKey{BaseID: kvBase.ID, TableID: table.Id}] = table
			ts := newTableSet(&TableElement{kvBase.ID, table.Id})
			planner.tree.Set(0, index, ts)
			index++
		case *ast.JoinTable:
			err := planner.buildJoinTableSets(x, &index)
			if err != nil {
				return err
			}
		}
	}

	// For the rest levels, we need to add combinations of basic tables.
	n := len(planner.tree.Level(0))
	for i := 1; i < n; i++ {
		cbs := planner.combinations(0, n, i+1, nil, nil)

		for j, cb := range cbs {
			var elements []*TableElement
			for _, k := range cb {
				element := planner.tree.Get(0, k).tableElems[0]
				elements = append(elements, element)
			}
			planner.tree.Set(i, j, newTableSet(elements...))
		}
	}

	return nil
}

// buildJoinTableSets constructs TableSets from a JOIN AST node.
//
// The construction rule is:
//
//   - If joinNode represents a LEFT JOIN:
//
//   - The entire LEFT JOIN subtree is treated as a single TableSet
//
//   - buildLeftJoinNode is used to build a LeftJoinTree
//
//   - One TableSet is created to wrap the whole LEFT JOIN
//
//   - Otherwise (INNER JOIN or base table):
//
//   - No JoinTree is constructed here
//
//   - All child nodes are recursively traversed
//
//   - Each base table is built into an individual TableSet
//
// The generated TableSets are inserted into planner.tree in order,
// using the shared index pointer.
func (planner *SelectPlanner) buildJoinTableSets(joinNode ast.ResultSet, index *int) error {
	switch node := joinNode.(type) {
	case *ast.TableRef:
		baseID := node.Name.Schema
		base, ok := planner.qc.bases.KV[baseID]
		if !ok {
			return fmt.Errorf("failed to get base %s", node.Name.Schema)
		}
		table, err := base.GetTableByName(node.Name.Name, false, nil)
		if err != nil {
			return fmt.Errorf("failed to get dc table %s: %w", node.Name.Name, err)
		}
		planner.tables[TableKey{BaseID: base.ID, TableID: table.Id}] = table
		ts := newTableSet(&TableElement{base.ID, table.Id})
		planner.tree.Set(0, *index, ts)
		(*index)++
		return nil
	case *ast.JoinTable:
		if node.Type == ast.LeftJoin {
			root, err := planner.buildLeftJoinNode(joinNode)
			if err != nil {
				return err
			}
			if len(root.elements) < 2 {
				return fmt.Errorf("left join must contain at least two table elements")
			}

			ts := newTableSet(root.elements[0])
			ts.leftJoinTree = new(JoinTree)
			ts.leftJoinTree.root = root
			planner.tree.Set(0, *index, ts)
			(*index)++
			return nil
		}
		err := planner.buildJoinTableSets(node.Left, index)
		if err != nil {
			return err
		}
		err = planner.buildJoinTableSets(node.Right, index)
		if err != nil {
			return err
		}
	}

	return nil
}

// buildLeftJoinNode builds a JoinTree from a JoinTable node.
//
// This function is responsible for parsing JOIN statements like:
//
//	a left join b ON a.id = b.id left join c on c.id=b.id
//
// It recursively traverses the join AST and constructs a binary tree
// (JoinTree), where each internal node represents a JOIN
// operation and each leaf node represents a base table.
//
// The resulting tree node contains:
//   - left / right child nodes representing join operands
//   - elements: all tables involved in the subtree
//   - joinConditions: join conditions extracted from the ON clause
//
// Constraints enforced during construction:
//  1. Each JOIN must have valid ON conditions.
//  2. The final tree must contain at least two table elements.
//
// The returned TableSet contains the first table element as the base
// table and holds the constructed LeftJoinTree for later planning
// stages (e.g. predicate pushdown, join reordering restrictions).
func (planner *SelectPlanner) buildLeftJoinNode(joinNode ast.ResultSet) (*JoinNode, error) {
	if joinNode == nil {
		return nil, nil
	}

	root := new(JoinNode)
	switch node := joinNode.(type) {
	case *ast.TableRef:
		baseID := node.Name.Schema
		base, ok := planner.qc.bases.KV[baseID]
		if !ok {
			return nil, fmt.Errorf("failed to get base %s", node.Name.Schema)
		}
		table, err := base.GetTableByName(node.Name.Name, false, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to get dc table %s: %w", node.Name.Name, err)
		}
		planner.tables[TableKey{BaseID: base.ID, TableID: table.Id}] = table
		root.elements = []*TableElement{{base.ID, table.Id}}
		root.plans = newPlanGroup()
		root.joinType = ast.NoJoin
		return root, nil
	case *ast.JoinTable:
		var elements []*TableElement

		left, err := planner.buildLeftJoinNode(node.Left)
		if err != nil {
			return nil, err
		}
		root.left = left
		elements = append(elements, left.elements...)
		right, err := planner.buildLeftJoinNode(node.Right)
		if err != nil {
			return nil, err
		}
		root.right = right
		elements = append(elements, right.elements...)

		root.onExpr = node.On
		root.joinConditions = extractJoinConditions(planner.qc, node.On)
		if len(root.joinConditions) == 0 {
			return nil, fmt.Errorf("requires join condition on all referenced tables")
		}
		sort.Slice(elements, func(i, j int) bool {
			v1 := MakeTableKey(elements[i].baseID, elements[i].tableID)
			v2 := MakeTableKey(elements[j].baseID, elements[j].tableID)
			return v1 < v2
		})
		root.elements = elements
		root.plans = newPlanGroup()
		root.joinType = node.Type

		return root, nil
	}

	return nil, fmt.Errorf("invalid join node")
}

// combinations returns all combinations of n elements.
// For example, combinations(0, 3, 2, nil, nil) returns: [[0, 1], [0, 2], [1, 2]]
// The _start_ and _end_ parameter required to be 0 and n respectively.
// The _stack_ and _results_ parameter required to be nil.
// The _size_ parameter should between _start_ and _end_.
func (planner *SelectPlanner) combinations(start, end, size int, stack []int, results [][]int) [][]int {
	if size == 0 {
		return append(results, append([]int{}, stack...))
	}

	for i := start; i < end-size+1; i++ {
		stack = append(stack, i)
		results = planner.combinations(i+1, end, size-1, stack, results)
		stack = stack[:len(stack)-1]
	}

	return results
}

func (planner *SelectPlanner) preprocessPredicates() {
	if planner.stmt.From == nil && planner.stmt.Where == nil {
		return
	}
	if planner.stmt.Where != nil {
		node := eliminateParenthesesExpr(planner.stmt.Where)
		node = distributeNotOp(node)
		// Both normalization steps may return a different root expression.
		// Keep that root on the statement so UPDATE and DELETE revalidate rows
		// with the same normalized WHERE expression used for predicate
		// pushdown.
		planner.stmt.Where = node
		planner.pushdownPredicates(node)
	}

	if planner.stmt.From != nil {
		for _, ref := range planner.stmt.From.Refs.List {
			walkInnerJoinTables(ref, func(x *ast.JoinTable) error {
				node := eliminateParenthesesExpr(x.On)
				node = distributeNotOp(node)
				planner.pushdownPredicates(node)
				return nil
			})
		}
	}
}

func (planner *SelectPlanner) pushdownPredicates(node ast.ExprNode) {
	// Predicates are split by AND expressions, and leave others
	// (including OR expressions) as a whole.
	expr, ok := node.(*ast.BoolExpr)
	if ok && expr.BoolOp == ast.AndExprType {
		for _, arg := range expr.Args {
			planner.pushdownPredicates(arg)
		}
		return
	}

	var elements []*TableElement
	node.Walk(func(node formulaAST.Walkable) bool {
		switch expr := node.(type) {
		case *ast.ColumnNameExpr:
			elements = append(elements, &TableElement{expr.BaseID, expr.TableID})
		case *formulaAST.SQLColumnExpr:
			elements = append(elements, &TableElement{expr.BaseID, expr.TableID})
		}
		return true
	})

	ts, ok := planner.tree.Find(elements...)
	if !ok || ts.leftJoinTree != nil {
		planner.pushdownJoinPredicates(elements, node)
	} else if len(elements) != 1 {
		ts = planner.tree.Get(planner.tree.Height()-1, 0)
		ts.predicates = append(ts.predicates, node)
	} else {
		ts.predicates = append(ts.predicates, node)
	}
}

// pushdownJoinPredicates pushes the node down into the join tree.
func (planner *SelectPlanner) pushdownJoinPredicates(elements []*TableElement, node ast.ExprNode) {
	var leftJoinTree *JoinTree
	for _, ts := range planner.tree.Level(0) {
		if ts.leftJoinTree == nil {
			continue
		}

		if !containElements(ts.leftJoinTree.root.elements, elements) {
			continue
		}

		leftJoinTree = ts.leftJoinTree
		break
	}

	if leftJoinTree != nil {
		joinNode, ok := leftJoinTree.Find(elements...)
		if ok {
			joinNode.predicates = append(joinNode.predicates, node)
			return
		}
		root := leftJoinTree.root
		root.predicates = append(root.predicates, node)
		return
	} else {
		ts := planner.tree.Get(planner.tree.Height()-1, 0)
		// If the FROM list contains only a single LEFT JOIN and no other tables, then the LeftJoinTree will be at the top level.
		if ts.leftJoinTree == nil {
			ts.predicates = append(ts.predicates, node)
		} else {
			root := ts.leftJoinTree.root
			root.predicates = append(root.predicates, node)
		}
	}
}

// containElements checks whether all table elements in e2 are contained in e1.
func containElements(e1, e2 []*TableElement) bool {
	for _, element := range e2 {
		if !contains(e1, MakeTableKey(element.baseID, element.tableID)) {
			return false
		}
	}
	return true
}

func (planner *SelectPlanner) attachStatistics() error {
	for tableKey, table := range planner.tables {
		rowCount, err := table.RowCount()
		if err != nil {
			return err
		}
		stats, _ := table.GetTableStats()

		var tableStats plans.TableStats
		tableStats.BaseID = tableKey.BaseID
		tableStats.TableID = tableKey.TableID
		tableStats.Name = table.Name
		tableStats.RowCount = rowCount
		tableStats.SizePerItem = make(map[string]float64)
		if stats != nil && stats.RowCount > 0 {
			tableStats.SizePerRow = float64(stats.TableSize) / float64(stats.RowCount)
			for indexID, indexSize := range stats.IndexSize {
				tableStats.SizePerItem[indexID] = float64(indexSize) / float64(stats.RowCount)
			}
		}
		if tableStats.SizePerRow == 0 || EstimateRowSize {
			tableStats.SizePerRow = estimateRowSizeByColumns(table.Columns)
		}
		planner.tableStats[MakeTableKey(tableKey.BaseID, tableKey.TableID)] = &tableStats
	}

	if planner.tree.Height() == 0 {
		return nil
	}

	for _, ts := range planner.tree.Level(0) {
		if ts.leftJoinTree != nil {
			root := ts.leftJoinTree.root
			planner.calculateJoinRows(root)
			ts.tableRows = root.tableRows
			ts.predicateSelectivity = root.predicateSelectivity
			ts.sizePerRow = root.sizePerRow
			continue
		}
		element := ts.tableElems[0]
		ts.tableRows = float64(planner.tableStats[MakeTableKey(element.baseID, element.tableID)].RowCount)
		ts.predicateSelectivity = estimateSelectivity(planner.qc, mixPredicates(ts.predicates))
		ts.sizePerRow = planner.tableStats[MakeTableKey(element.baseID, element.tableID)].SizePerRow
	}

	for i := 1; i < planner.tree.Height(); i++ {
		for _, ts := range planner.tree.Level(i) {
			planner.calculateIntermediateRows(ts)
			ts.predicateSelectivity = 1.0
		}
	}

	return nil
}

func (planner *SelectPlanner) calculateJoinRows(root *JoinNode) {
	if root == nil {
		return
	}

	left := root.left
	right := root.right
	planner.calculateJoinRows(left)
	planner.calculateJoinRows(right)

	root.predicateSelectivity = estimateSelectivity(planner.qc, mixPredicates(root.predicates))
	if len(root.elements) > 1 {
		var rows float64
		leftRows := left.tableRows * left.predicateSelectivity
		sizePerRow := left.sizePerRow + right.sizePerRow
		if right.tableRows == 0 && root.joinType == ast.InnerJoin {
			rows = 0
		} else if right.tableRows == 0 {
			rows = leftRows
		} else {
			rows = leftRows * right.tableRows * right.predicateSelectivity
		}

		for _, cond := range root.joinConditions {
			if !contains(root.elements, MakeTableKey(cond.Base1ID, cond.Table1ID)) ||
				!contains(root.elements, MakeTableKey(cond.Base2ID, cond.Table2ID)) {
				continue
			}

			cardinality1, ok1 := getCardinality(planner.qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
			cardinality2, ok2 := getCardinality(planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)

			var cardinality float64
			if !ok1 && !ok2 {
				t1RowCount := planner.tableStats[MakeTableKey(cond.Base1ID, cond.Table1ID)].RowCount
				t2RowCount := planner.tableStats[MakeTableKey(cond.Base2ID, cond.Table2ID)].RowCount
				cardinality = float64(min(t1RowCount, t2RowCount))
			} else if ok1 && ok2 {
				cardinality = max(cardinality1, cardinality2)
			} else if ok1 {
				cardinality = cardinality1
			} else {
				cardinality = cardinality2
			}

			if cardinality != 0 {
				rows /= cardinality
			}
		}

		if root.joinType == ast.InnerJoin {
			root.tableRows = max(rows, 0)
		} else {
			root.tableRows = max(rows, leftRows)
		}
		root.sizePerRow = sizePerRow
	} else if len(root.elements) == 1 {
		element := root.elements[0]
		root.tableRows = float64(planner.tableStats[MakeTableKey(element.baseID, element.tableID)].RowCount)
		root.sizePerRow = float64(planner.tableStats[MakeTableKey(element.baseID, element.tableID)].SizePerRow)
	}
}

func (planner *SelectPlanner) calculateIntermediateRows(ts *TableSet) {
	var rows float64 = 1.0
	var sizePerRow float64

	for _, te := range ts.tableElems {
		t, _ := planner.tree.Find(te)
		rows *= t.tableRows * t.predicateSelectivity
		sizePerRow += t.sizePerRow
	}

	for _, cond := range planner.qc.joinConditions {
		if !contains(ts.tableElems, MakeTableKey(cond.Base1ID, cond.Table1ID)) ||
			!contains(ts.tableElems, MakeTableKey(cond.Base2ID, cond.Table2ID)) {
			continue
		}

		cardinality1, ok1 := getCardinality(planner.qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)
		cardinality2, ok2 := getCardinality(planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)

		var cardinality float64
		if !ok1 && !ok2 {
			t1RowCount := planner.tableStats[MakeTableKey(cond.Base1ID, cond.Table1ID)].RowCount
			t2RowCount := planner.tableStats[MakeTableKey(cond.Base2ID, cond.Table2ID)].RowCount
			cardinality = float64(min(t1RowCount, t2RowCount))
		} else if ok1 && ok2 {
			cardinality = max(cardinality1, cardinality2)
		} else if ok1 {
			cardinality = cardinality1
		} else {
			cardinality = cardinality2
		}

		if cardinality != 0 {
			rows /= cardinality
		}
	}

	ts.tableRows = max(rows, 0)
	ts.sizePerRow = sizePerRow
}

func (planner *SelectPlanner) findInterestingSortOrders() {
	orders := make(map[string][]string)

	for _, cond := range planner.qc.joinConditions {
		key1 := MakeTableKey(cond.Base1ID, cond.Table1ID)
		key2 := MakeTableKey(cond.Base2ID, cond.Table2ID)
		if !containsString(orders[key1], cond.Column1Key) {
			orders[key1] = append(orders[key1], cond.Column1Key)
		}
		if !containsString(orders[key2], cond.Column2Key) {
			orders[key2] = append(orders[key2], cond.Column2Key)
		}
	}

	if planner.stmt.Distinct {
		expr, ok := planner.qc.selectList[0].Expr.(*ast.ColumnNameExpr)
		if ok && expr.TableID != "" {
			key := MakeTableKey(expr.BaseID, expr.TableID)
			if !containsString(orders[key], expr.Key) {
				orders[key] = append(orders[key], expr.Key)
			}
		}
	}

	if planner.stmt.OrderBy != nil {
		expr, ok := planner.stmt.OrderBy.Items.List[0].Expr.(*ast.ColumnNameExpr)
		if ok && expr.TableID != "" {
			key := MakeTableKey(expr.BaseID, expr.TableID)
			if !containsString(orders[key], expr.Key) {
				orders[key] = append(orders[key], expr.Key)
			}
		}
	}

	planner.interestingOrders = orders
}

func (planner *SelectPlanner) optimizeCountingTable() (*plans.PlanNode, bool) {
	if len(planner.stmt.From.Refs.List) != 1 {
		return nil, false
	}
	if planner.stmt.Fields == nil {
		return nil, false
	}
	if len(planner.stmt.Fields.Fields) != 1 {
		return nil, false
	}
	expr, ok := planner.stmt.Fields.Fields[0].Expr.(*ast.AggCountFuncExpr)
	if !ok || !expr.WildCard {
		return nil, false
	}
	if planner.stmt.Where != nil ||
		planner.stmt.GroupBy != nil ||
		planner.stmt.Having != nil ||
		planner.stmt.OrderBy != nil {
		return nil, false
	}

	plan := plans.NewResultPlan(sqltypes.Row{
		"COUNT(*)": planner.tree.Get(0, 0).tableRows,
	})
	plan = plans.NewLimitPlan(
		planner.stmt.Limit.Offset,
		planner.stmt.Limit.Count,
		planner.stmt.Limit.Skip,
	).AddChild(plan)
	return plan, true
}

func (planner *SelectPlanner) searchPrimitivePlans() {
	if planner.tree.Height() < 1 {
		return
	}
	for _, ts := range planner.tree.Level(0) {
		if ts.leftJoinTree != nil {
			planner.buildLeftJoinScanPlans(ts)
		} else {
			planner.buildTableScanPlans(ts)
			planner.buildIndexScanPlans(ts)
		}
	}
}

func (planner *SelectPlanner) buildTableScanPlans(ts *TableSet) {
	var (
		baseID     = ts.tableElems[0].baseID
		tableID    = ts.tableElems[0].tableID
		tableKey   = MakeTableKey(baseID, tableID)
		stats      = planner.tableStats[tableKey]
		joinIndex  = planner.qc.tableJoinIndex[tableKey]
		predicates = mixPredicates(ts.predicates)
	)

	plan := plans.NewTableScanPlan(joinIndex, baseID, tableID, stats.Name, predicates)
	plan.Cost.StartUpCost = 0
	plan.Cost.OverallCost = costTableScan(stats)
	plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
	plan.Cost.SizePerRow = ts.sizePerRow

	ts.plans.SetSPlan("", plan)
	ts.plans.SetOPlan("", plan)
}

func (planner *SelectPlanner) buildIndexScanPlans(ts *TableSet) {
	var (
		baseID     = ts.tableElems[0].baseID
		tableID    = ts.tableElems[0].tableID
		tableKey   = MakeTableKey(baseID, tableID)
		stats      = planner.tableStats[tableKey]
		joinIndex  = planner.qc.tableJoinIndex[tableKey]
		predicates = mixPredicates(ts.predicates)
	)

	kvBase, ok := planner.qc.bases.KV[baseID]
	if !ok {
		return
	}
	table, err := kvBase.GetTableByID(tableID, false, planner.qc.txById[kvBase.ID])
	if err != nil {
		return
	}

	for _, columnKey := range planner.interestingOrders[tableKey] {
		column := table.ColumnsByKey[columnKey]
		// The index of KindSlice column or single-select column doesn't
		// produce a useful order.
		if column.Kind == sqltypes.KindSlice ||
			column.Type == "single-select" {
			continue
		}

		for _, index := range table.GetIndexes(bm.IndexMatchPrefix, columnKey) {
			quals := []plans.Qualifier{plans.NewRangeQual(column.Kind, nil, nil, false, false)}

			plan := plans.NewIndexScanPlan(joinIndex, baseID, table.Id, table.Name, index.Id, []string{column.Key}, []string{column.Name}, quals, predicates)
			plan.Cost.StartUpCost = 0
			plan.Cost.OverallCost = costIndexScan(index.Id, index.IsPrimaryKey(), stats, 1)
			plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
			plan.Cost.SizePerRow = ts.sizePerRow

			ts.plans.SetSPlan(MakeTableKey(baseID, tableID, columnKey), plan)
			ts.plans.SetOPlan(MakeTableKey(baseID, tableID, columnKey), plan)
		}
	}

	planner.searchConditionalPlans(ts, table)
}

func (planner *SelectPlanner) searchConditionalPlans(ts *TableSet, table *bm.Table) {
	conds := make(map[string]*columnConds)
	// In some cases, the where condition is directly the column name, such as "WHERE A"
	// A would be parsed as ast.ColumnNameExpr
	// if A is kindFloat it will be true only it not equal to 0, for this case, index doesn't work.
	// if A is kindBool, we won't create Index and Statistics for this type, so it should be tableScan.
	// Furthermore, conditions within an OR expression are not being considered.
	for _, node := range ts.predicates {
		switch x := node.(type) {
		case *ast.BinaryOpExpr:
			resolveBinaryExpr(x, conds)
		case *ast.BetweenExpr:
			resolveBetweenExpr(x, conds)
		case *ast.PatternInExpr:
			resolveInExpr(x, conds)
		case *ast.PatternLikeExpr:
			resolveLikeExpr(x, conds)
		case *ast.ExtendedSliceExpr:
			resolveSliceExpr(x, conds)
		}
	}

	for _, index := range table.Indexes {
		planner.matchConditionalPlans(ts, table, index, 0, conds, nil, 1)
	}
}

// matchConditionalPlans tries to match the conditions on the index columns.
// For multi-column indexes, it may match part of the columns.
func (planner *SelectPlanner) matchConditionalPlans(ts *TableSet, table *bm.Table, index *bm.Index, depth int, conds map[string]*columnConds, quals []plans.Qualifier, selectivities float64) {
	planner.buildConditionalPlans(ts, table, index, depth, conds, quals, selectivities)

	if len(index.ColumnKeys) == depth+1 {
		return
	}

	// Try to match the next column only when the current column has an
	// equality condition.
	columnKey := index.ColumnKeys[depth]
	cond, ok := conds[columnKey]
	stats, _ := table.GetColumnStats(columnKey)
	if ok && cond.hasEqual && stats != nil {
		quals = append(quals, plans.NewEqualQual(cond.eqKind, cond.eqValue))
		selectivities = selectivities * getValueSelectivity(cond.eqValue, stats)

		planner.matchConditionalPlans(ts, table, index, depth+1, conds, quals, selectivities)
	}
}

func (planner *SelectPlanner) buildConditionalPlans(ts *TableSet, table *bm.Table, index *bm.Index, depth int, conds map[string]*columnConds, quals []plans.Qualifier, selectivities float64) {
	var (
		baseID      = ts.tableElems[0].baseID
		tableKey    = MakeTableKey(baseID, table.Id)
		columnKey   = index.ColumnKeys[depth]
		tableStats  = planner.tableStats[tableKey]
		predicates  = mixPredicates(ts.predicates)
		joinIndex   = planner.qc.tableJoinIndex[tableKey]
		selectivity float64
		planKey     string
	)

	cond, ok := conds[columnKey]
	if !ok {
		return
	}
	columnStats, _ := table.GetColumnStats(columnKey)
	if columnStats == nil {
		return
	}

	switch {
	case cond.hasEqual:
		selectivities = selectivities * getValueSelectivity(cond.eqValue, columnStats)
		quals = append(quals, plans.NewEqualQual(cond.eqKind, cond.eqValue))

	case cond.hasEXACTLY || cond.hasALL:
		var values []string
		for _, value := range cond.exactlyValues {
			s := getValueSelectivity(value, columnStats)
			if len(values) == 0 || s < selectivity {
				values = []string{value}
				selectivity = s
			}
		}
		for _, value := range cond.allValues {
			s := getValueSelectivity(value, columnStats)
			if len(values) == 0 || s < selectivity {
				values = []string{value}
				selectivity = s
			}
		}
		selectivities = selectivities * selectivity
		quals = append(quals, plans.NewSliceQual(values...))

	case cond.hasIN:
		for _, value := range cond.inValues {
			selectivity += getValueSelectivity(value, columnStats)
		}
		selectivities = selectivities * selectivity
		quals = append(quals, plans.NewEqualQual(cond.inKind, cond.inValues...))

	case cond.hasANY:
		for _, value := range cond.anyValues {
			selectivity += getValueSelectivity(value, columnStats)
		}
		selectivities = selectivities * selectivity
		quals = append(quals, plans.NewSliceQual(cond.anyValues...))

	case cond.hasLIKE:
		selectivities = selectivities * getPrefixSelectivity(cond.likeValue, columnStats)
		quals = append(quals, plans.NewLikeQual(cond.likeValue))
		if depth == 0 {
			planKey = MakeTableKey(baseID, table.Id, columnKey)
		}

	case cond.hasLower || cond.hasUpper:
		kind := index.ColumnKinds[0]
		if kind != sqltypes.KindTime &&
			kind != sqltypes.KindFloat64 &&
			kind != sqltypes.KindFloat32 &&
			kind != sqltypes.KindInt &&
			kind != sqltypes.KindString {
			return
		}

		selectivities = selectivities * getRangeSelectivity(cond.loValue, cond.upValue, columnStats)
		quals = append(quals, plans.NewRangeQual(cond.rangeKind, cond.loValue, cond.upValue, cond.lowerInc, cond.upperInc))
		if depth == 0 {
			planKey = MakeTableKey(baseID, table.Id, columnKey)
		}
	}

	overallCost := costIndexScan(index.Id, index.IsPrimaryKey(), tableStats, selectivities)
	if ts.plans.GetOPlan(planKey) == nil || overallCost < ts.plans.GetOPlan(planKey).Cost.OverallCost {
		var names []string
		for _, colKey := range index.ColumnKeys {
			names = append(names, table.ColumnsByKey[colKey].Name)
		}

		plan := plans.NewIndexScanPlan(joinIndex, baseID, table.Id, table.Name, index.Id, index.ColumnKeys, names, quals, predicates)
		plan.Cost.StartUpCost = 0
		plan.Cost.OverallCost = overallCost
		plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity

		ts.plans.SetSPlan(planKey, plan)
		ts.plans.SetOPlan(planKey, plan)
	}
}

// buildLeftJoinScanPlans builds execution plans for LEFT JOIN based on the join tree.
func (planner *SelectPlanner) buildLeftJoinScanPlans(ts *TableSet) {
	root := ts.leftJoinTree.root
	planner.buildJoinNodePlans(root)

	if len(root.plans.OItems()) == 0 {
		return
	}

	var sItem PlanGroupItem
	var oItem PlanGroupItem

	for i, item := range root.plans.OItems() {
		if i == 0 {
			sItem = item
			oItem = item
			continue
		}
		if item.Plan.Cost.StartUpCost < sItem.Plan.Cost.StartUpCost {
			sItem = item
		}
		if item.Plan.Cost.OverallCost < oItem.Plan.Cost.OverallCost {
			oItem = item
		}
	}

	ts.plans.SetSPlan(sItem.Key, sItem.Plan)
	ts.plans.SetOPlan(oItem.Key, oItem.Plan)
}

func (planner *SelectPlanner) buildJoinNodePlans(root *JoinNode) {
	if root == nil {
		return
	}

	planner.buildJoinNodePlans(root.left)
	planner.buildJoinNodePlans(root.right)

	if len(root.elements) > 1 {
		if planner.onlyLoopJoin {
			planner.searchJoinNodeLoopJoinPlans(root)
		} else if planner.onlyMergeJoin {
			planner.searchJoinNodeMergeJoinPlans(root)
		} else if planner.onlyHashJoin {
			planner.searchJoinNodeHashJoinPlans(root)
		} else {
			planner.searchJoinNodeLoopJoinPlans(root)
			planner.searchJoinNodeMergeJoinPlans(root)
			planner.searchJoinNodeHashJoinPlans(root)
		}
	} else if len(root.elements) == 1 {
		// Build a TableSet to generate the execution plan for a single table.
		ts := new(TableSet)
		ts.tableElems = root.elements
		ts.predicates = root.predicates
		ts.plans = root.plans
		ts.tableRows = root.tableRows
		ts.predicateSelectivity = root.predicateSelectivity
		planner.buildTableScanPlans(ts)
		planner.buildIndexScanPlans(ts)
	}
}

func (planner *SelectPlanner) searchJoinNodeLoopJoinPlans(root *JoinNode) {
	for _, cond := range root.joinConditions {
		t1Key := MakeTableKey(cond.Base1ID, cond.Table1ID)
		t2Key := MakeTableKey(cond.Base2ID, cond.Table2ID)
		if !contains(root.elements, t1Key) ||
			!contains(root.elements, t2Key) {
			continue
		}

		if contains(root.left.elements, t1Key) && contains(root.right.elements, t2Key) {
			// do nothing
		} else if contains(root.right.elements, t1Key) && contains(root.left.elements, t2Key) {
			cond.SwapT1T2()
		} else {
			continue
		}

		if root.joinType == ast.LeftJoin && len(root.right.elements) == 1 {
			planner.buildJoinNodeLoopJoinPlans(root, root.left, root.right, &cond)
		} else if root.joinType == ast.InnerJoin {
			if len(root.right.elements) == 1 {
				planner.buildJoinNodeLoopJoinPlans(root, root.left, root.right, &cond)
			}
			if len(root.left.elements) == 1 {
				cond.SwapT1T2()
				planner.buildJoinNodeLoopJoinPlans(root, root.right, root.left, &cond)
			}
		}
	}
}

func (planner *SelectPlanner) buildJoinNodeLoopJoinPlans(root, outerTable, innerTable *JoinNode, cond *JoinCondition) {
	indexID, isPrimaryKey := checkJoinColumn(planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)
	if indexID == "" {
		return
	}

	outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
	innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

	for _, item := range outerTable.plans.OItems() {
		overallCost := costLoopJoins(planner.qc, item.Plan, indexID, isPrimaryKey, []*JoinCondition{cond}, planner.tableStats)

		plan := plans.NewLoopJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, indexID, nil, mixPredicates(root.predicates), root.joinType, root.onExpr, cond.OpType,
		).AddChild(item.Plan)
		plan.Cost.StartUpCost = item.Plan.Cost.StartUpCost
		plan.Cost.OverallCost = overallCost
		plan.Cost.OutputRows = root.tableRows * root.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := root.plans.GetSPlan(item.Key); p == nil || plan.Cost.StartUpCost < p.Cost.StartUpCost {
			root.plans.SetSPlan(item.Key, plan)
		}
		if p := root.plans.GetOPlan(item.Key); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			root.plans.SetOPlan(item.Key, plan)
		}
	}
}

func (planner *SelectPlanner) searchJoinNodeMergeJoinPlans(root *JoinNode) {
	for _, cond := range root.joinConditions {
		t1Key := MakeTableKey(cond.Base1ID, cond.Table1ID)
		t2Key := MakeTableKey(cond.Base2ID, cond.Table2ID)
		if !contains(root.elements, t1Key) ||
			!contains(root.elements, t2Key) {
			continue
		}

		if contains(root.left.elements, t1Key) && contains(root.right.elements, t2Key) {
			// do nothing
		} else if contains(root.right.elements, t1Key) && contains(root.left.elements, t2Key) {
			cond.SwapT1T2()
		} else {
			continue
		}
		planner.buildJoinNodeMergeJoinPlans(root, root.left, root.right, &cond, root.onExpr)
		if root.joinType == ast.InnerJoin {
			cond.SwapT1T2()
			planner.buildJoinNodeMergeJoinPlans(root, root.right, root.left, &cond, root.onExpr)
		}
	}
}

func (planner *SelectPlanner) buildJoinNodeMergeJoinPlans(root, outerTable, innerTable *JoinNode, cond *JoinCondition, onExpr ast.ExprNode) {
	var (
		key1 = MakeTableKey(cond.Base1ID, cond.Table1ID, cond.Column1Key)
		key2 = MakeTableKey(cond.Base2ID, cond.Table2ID, cond.Column2Key)

		// The splan1 and splan2 are the cheapest start-up cost plans for
		// innertable and outertable.
		// The oplan1 and oplan2 are the cheapest overall cost plans for
		// innertable and outertable.
		splan1 *plans.PlanNode
		oplan1 *plans.PlanNode
		splan2 *plans.PlanNode
		oplan2 *plans.PlanNode

		cheapest PlanGroupItem
	)

	// List columns cannot be used in merge join with regular columns.
	if cond.OpType == plans.JoinOpIn {
		return
	}

	for i, item := range outerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < cheapest.Plan.Cost.OverallCost {
			cheapest = item
		}
	}
	// If the cheapest plan is already sorted on the join column, we use it
	// directly. Otherwise, we add an explicit sort plan to sort it.
	if cheapest.Key == key1 {
		oplan1 = cheapest.Plan
	} else {
		sortKeys := []plans.SortKey{getSortKey(planner.qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)}

		plan := plans.NewSortPlan(sortKeys, 0).AddChild(cheapest.Plan)
		plan.Cost.StartUpCost = cheapest.Plan.Cost.OverallCost + costSorting(cheapest.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = plan.Cost.StartUpCost
		plan.Cost.OutputRows = cheapest.Plan.Cost.OutputRows
		plan.Cost.SizePerRow = outerTable.sizePerRow

		// If the presorted plan is cheaper than the explicit sort plan, we use
		// the presorted one.
		if p := outerTable.plans.GetOPlan(key1); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			oplan1 = plan
		} else {
			oplan1 = p
		}
	}

	// If the presorted start-up cost plan exists and is cheaper than the
	// explicit sort plan, we use the presorted one.
	if p := outerTable.plans.GetSPlan(key1); p == nil || oplan1.Cost.StartUpCost < p.Cost.StartUpCost {
		splan1 = oplan1
	} else {
		splan1 = p
	}

	// We do the same thing for innertable.
	for i, item := range innerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < cheapest.Plan.Cost.OverallCost {
			cheapest = item
		}
	}
	if cheapest.Key == key2 {
		oplan2 = cheapest.Plan
	} else {
		sortKeys := []plans.SortKey{getSortKey(planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)}

		plan := plans.NewSortPlan(sortKeys, 0).AddChild(cheapest.Plan)
		plan.Cost.StartUpCost = cheapest.Plan.Cost.OverallCost + costSorting(cheapest.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = plan.Cost.StartUpCost
		plan.Cost.OutputRows = cheapest.Plan.Cost.OutputRows
		plan.Cost.SizePerRow = innerTable.sizePerRow

		if p := innerTable.plans.GetOPlan(key2); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			oplan2 = plan
		} else {
			oplan2 = p
		}
	}

	if p := innerTable.plans.GetSPlan(key2); p == nil || oplan2.Cost.StartUpCost < p.Cost.StartUpCost {
		splan2 = oplan2
	} else {
		splan2 = p
	}

	startupCost := splan1.Cost.StartUpCost + splan2.Cost.StartUpCost
	overallCost := oplan1.Cost.OverallCost + oplan2.Cost.OverallCost
	for _, key := range []string{key1, key2} {
		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := root.plans.GetSPlan(key); p == nil || startupCost < p.Cost.StartUpCost {
			outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
			innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

			plan := plans.NewMergeJoinPlan(
				outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(root.predicates), root.joinType, onExpr,
			).AddChild(splan1, splan2)
			plan.Cost.StartUpCost = startupCost
			plan.Cost.OverallCost = splan1.Cost.OverallCost + splan2.Cost.OverallCost
			plan.Cost.OutputRows = root.tableRows * root.predicateSelectivity
			plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

			root.plans.SetSPlan(key, plan)
		}

		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := root.plans.GetOPlan(key); p == nil || overallCost < p.Cost.OverallCost {
			outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
			innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

			plan := plans.NewMergeJoinPlan(
				outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(root.predicates), root.joinType, onExpr,
			).AddChild(oplan1, oplan2)
			plan.Cost.StartUpCost = oplan1.Cost.StartUpCost + oplan2.Cost.StartUpCost
			plan.Cost.OverallCost = overallCost
			plan.Cost.OutputRows = root.tableRows * root.predicateSelectivity
			plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

			root.plans.SetOPlan(key, plan)
		}
	}
}

func (planner *SelectPlanner) searchJoinNodeHashJoinPlans(root *JoinNode) {
	for _, cond := range root.joinConditions {
		t1Key := MakeTableKey(cond.Base1ID, cond.Table1ID)
		t2Key := MakeTableKey(cond.Base2ID, cond.Table2ID)
		if !contains(root.elements, t1Key) ||
			!contains(root.elements, t2Key) {
			continue
		}

		if contains(root.left.elements, t1Key) && contains(root.right.elements, t2Key) {
			// do nothing
		} else if contains(root.right.elements, t1Key) && contains(root.left.elements, t2Key) {
			cond.SwapT1T2()
		} else {
			continue
		}
		planner.buildJoinNodeHashJoinPlans(root, root.left, root.right, &cond, root.onExpr)
	}
}

func (planner *SelectPlanner) buildJoinNodeHashJoinPlans(root, outerTable, innerTable *JoinNode, cond *JoinCondition, onExpr ast.ExprNode) {
	var (
		splan1 PlanGroupItem
		oplan1 PlanGroupItem
		splan2 PlanGroupItem
		oplan2 PlanGroupItem
	)

	for i, item := range outerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < oplan1.Plan.Cost.OverallCost {
			oplan1 = item
		}

		if i == 0 || item.Plan.Cost.StartUpCost < splan1.Plan.Cost.StartUpCost {
			splan1 = item
		}
	}

	for i, item := range innerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < oplan2.Plan.Cost.OverallCost {
			oplan2 = item
		}

		if i == 0 || item.Plan.Cost.StartUpCost < splan2.Plan.Cost.StartUpCost {
			splan2 = item
		}
	}

	// Choose the table with the smallest size to build the hash table.
	if oplan1.Plan.Cost.SizePerRow*oplan1.Plan.Cost.OutputRows < oplan2.Plan.Cost.SizePerRow*oplan2.Plan.Cost.OutputRows && root.joinType == ast.InnerJoin {
		oplan1, oplan2 = oplan2, oplan1
		splan1, splan2 = splan2, splan1
		cond.SwapT1T2()
	}

	// Only tables with regular columns are selected to build hash tables, because for list columns, the number of keys is usually small,
	// and building hash tables for them is inefficient.
	if cond.ListColumnKey != "" && cond.ListColumnKey == cond.Column2Key {
		if root.joinType == ast.InnerJoin {
			oplan1, oplan2 = oplan2, oplan1
			splan1, splan2 = splan2, splan1
			cond.SwapT1T2()
		} else {
			return
		}
	}

	splan2 = oplan2
	startupCost := splan1.Plan.Cost.StartUpCost + splan2.Plan.Cost.OverallCost + costHash(splan2.Plan.Cost.OutputRows)
	overallCost := oplan1.Plan.Cost.OverallCost + oplan2.Plan.Cost.OverallCost + costHash(oplan2.Plan.Cost.OutputRows)
	outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
	innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

	// The memSize is calculated based on the average size per row and the total output rows.
	// Since rows are stored in protocol buffer format and loaded into memory without format conversion,
	// the in-memory size is expected to be close to the on-disk size.
	// An extra factor (*2) is applied to account for GC overhead and runtime memory management.
	memSize := int64(oplan2.Plan.Cost.SizePerRow * oplan2.Plan.Cost.OutputRows * 2)
	if hjMemTracker.CheckExceed(memSize) {
		return
	}
	planner.totalMemSize += memSize
	hjMemTracker.Consume(memSize)
	if p := root.plans.GetSPlan(splan1.Key); p == nil || startupCost < p.Cost.StartUpCost {
		plan := plans.NewHashJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(root.predicates), root.joinType, onExpr, cond.OpType,
		).AddChild(splan1.Plan, splan2.Plan)
		plan.Cost.StartUpCost = startupCost
		plan.Cost.OverallCost = splan1.Plan.Cost.OverallCost + splan2.Plan.Cost.OverallCost + costHash(splan2.Plan.Cost.OutputRows)
		plan.Cost.OutputRows = root.tableRows * root.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		root.plans.SetSPlan(splan1.Key, plan)
	}

	if p := root.plans.GetOPlan(oplan1.Key); p == nil || overallCost < p.Cost.OverallCost {
		plan := plans.NewHashJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(root.predicates), root.joinType, onExpr, cond.OpType,
		).AddChild(oplan1.Plan, oplan2.Plan)
		plan.Cost.StartUpCost = oplan1.Plan.Cost.StartUpCost + oplan2.Plan.Cost.OverallCost + costHash(oplan2.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = overallCost
		plan.Cost.OutputRows = root.tableRows * root.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		root.plans.SetOPlan(oplan1.Key, plan)
	}
}

func (planner *SelectPlanner) searchIntermediatePlans() {
	for i := 1; i < planner.tree.Height(); i++ {
		for _, ts := range planner.tree.Level(i) {
			if planner.onlyLoopJoin {
				planner.searchLoopJoinPlans(ts)
			} else if planner.onlyMergeJoin {
				planner.searchJoinPlans(ts, planner.buildMergeJoinPlans)
			} else if planner.onlyHashJoin {
				planner.searchJoinPlans(ts, planner.buildHashJoinPlans)
			} else {
				planner.searchLoopJoinPlans(ts)
				planner.searchJoinPlans(ts, planner.buildMergeJoinPlans)
				planner.searchJoinPlans(ts, planner.buildHashJoinPlans)
			}
		}
	}
}

func (planner *SelectPlanner) searchLoopJoinPlans(ts *TableSet) {
	// We take each table from the table set as innertable, and check if it's
	// useful.
	for i, innerTableElem := range ts.tableElems {
		outerTableElems := append([]*TableElement(nil), ts.tableElems...)
		copy(outerTableElems[i:], outerTableElems[i+1:])
		outerTableElems = outerTableElems[:len(ts.tableElems)-1]
		outerTable, _ := planner.tree.Find(outerTableElems...)
		if outerTable.plans.Size() == 0 {
			continue
		}
		innerTable, _ := planner.tree.Find(innerTableElem)
		// left join can't be inner table
		if innerTable.leftJoinTree != nil {
			continue
		}

		// select the join condition that matches innertable and outertable
		for _, condition := range planner.qc.joinConditions {
			if condition.Base1ID+condition.Table1ID == innerTableElem.baseID+innerTableElem.tableID {
				condition.SwapT1T2()
			} else if condition.Base2ID+condition.Table2ID == innerTableElem.baseID+innerTableElem.tableID {
				// do nothing
			} else {
				continue
			}
			if !planner.joinContains(outerTableElems, MakeTableKey(condition.Base1ID, condition.Table1ID)) {
				continue
			}

			indexID, isPrimaryKey := checkJoinColumn(planner.qc, condition.Base2ID, condition.Table2ID, condition.Column2Key)
			if indexID == "" {
				continue
			}
			planner.buildLoopJoinPlans(ts, outerTable, innerTable, indexID, isPrimaryKey, &condition)
		}
	}
}

// joinContains checks whether elements contains the key. If not, it continues to check whether the key is contained in the left join tree.
func (planner *SelectPlanner) joinContains(elements []*TableElement, key string) bool {
	if contains(elements, key) {
		return true
	}
	for _, element := range elements {
		ts, _ := planner.tree.Find(element)
		if ts.leftJoinTree == nil {
			continue
		}
		if contains(ts.leftJoinTree.root.elements, key) {
			return true
		}
	}
	return false
}

func (planner *SelectPlanner) buildLoopJoinPlans(ts, outerTable, innerTable *TableSet, indexID string, isPrimaryKey bool, cond *JoinCondition) {
	outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
	innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

	// Presorting is not required for loop joins. So we only consider the
	// minimum overall-cost plans.
	for _, item := range outerTable.plans.OItems() {
		overallCost := costLoopJoins(planner.qc, item.Plan, indexID, isPrimaryKey, []*JoinCondition{cond}, planner.tableStats)

		plan := plans.NewLoopJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, indexID, mixPredicates(innerTable.predicates), mixPredicates(ts.predicates), ast.InnerJoin, nil, cond.OpType,
		).AddChild(item.Plan)
		plan.Cost.StartUpCost = item.Plan.Cost.StartUpCost
		plan.Cost.OverallCost = overallCost
		plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := ts.plans.GetSPlan(item.Key); p == nil || plan.Cost.StartUpCost < p.Cost.StartUpCost {
			ts.plans.SetSPlan(item.Key, plan)
		}
		if p := ts.plans.GetOPlan(item.Key); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			ts.plans.SetOPlan(item.Key, plan)
		}
	}
}

func (planner *SelectPlanner) searchJoinPlans(ts *TableSet, buildPlans BuildJoinPlanFunc) {
	// We generate a special list of combination numbers, that the n'th element
	// and the (len(cbs)-n-1)'th element are complementary. For example:
	// [[0], [1], [2], [0 1], [0 2], [1 2]] for a 3 table ts.
	var cbs [][]int
	for i := 1; i < len(ts.tableElems); i++ {
		cbs = planner.combinations(0, len(ts.tableElems), i, nil, cbs)
	}

	// Then, we pick up two complementary combinations and map them to
	// outerTableIDs and innerTableIDs respectively in each iteration.
	for i, j := 0, len(cbs)-1; i < j; i, j = i+1, j-1 {
		var outerTableElems []*TableElement
		for _, k := range cbs[i] {
			outerTableElems = append(outerTableElems, ts.tableElems[k])
		}
		outerTable, _ := planner.tree.Find(outerTableElems...)
		if outerTable.plans.Size() == 0 {
			continue
		}

		var innerTableElems []*TableElement
		for _, k := range cbs[j] {
			innerTableElems = append(innerTableElems, ts.tableElems[k])
		}
		innerTable, _ := planner.tree.Find(innerTableElems...)
		if innerTable.plans.Size() == 0 {
			continue
		}

		// select the join condition that matches innertable and outertable
		for _, condition := range planner.qc.joinConditions {
			if planner.joinContains(outerTableElems, MakeTableKey(condition.Base1ID, condition.Table1ID)) &&
				planner.joinContains(innerTableElems, MakeTableKey(condition.Base2ID, condition.Table2ID)) {
				// do nothing
			} else if planner.joinContains(outerTableElems, MakeTableKey(condition.Base2ID, condition.Table2ID)) &&
				planner.joinContains(innerTableElems, MakeTableKey(condition.Base1ID, condition.Table1ID)) {
				condition.SwapT1T2()
			} else {
				continue
			}

			buildPlans(ts, outerTable, innerTable, &condition)
		}
	}
}

func (planner *SelectPlanner) buildMergeJoinPlans(ts, outerTable, innerTable *TableSet, cond *JoinCondition) {
	var (
		key1 = MakeTableKey(cond.Base1ID, cond.Table1ID, cond.Column1Key)
		key2 = MakeTableKey(cond.Base2ID, cond.Table2ID, cond.Column2Key)

		// The splan1 and splan2 are the cheapest start-up cost plans for
		// innertable and outertable.
		// The oplan1 and oplan2 are the cheapest overall cost plans for
		// innertable and outertable.
		splan1 *plans.PlanNode
		oplan1 *plans.PlanNode
		splan2 *plans.PlanNode
		oplan2 *plans.PlanNode

		cheapest PlanGroupItem
	)

	// List columns cannot be used in merge join with regular columns.
	if cond.OpType == plans.JoinOpIn {
		return
	}

	for i, item := range outerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < cheapest.Plan.Cost.OverallCost {
			cheapest = item
		}
	}
	// If the cheapest plan is already sorted on the join column, we use it
	// directly. Otherwise, we add an explicit sort plan to sort it.
	if cheapest.Key == key1 {
		oplan1 = cheapest.Plan
	} else {
		sortKeys := []plans.SortKey{getSortKey(planner.qc, cond.Base1ID, cond.Table1ID, cond.Column1Key)}

		plan := plans.NewSortPlan(sortKeys, 0).AddChild(cheapest.Plan)
		plan.Cost.StartUpCost = cheapest.Plan.Cost.OverallCost + costSorting(cheapest.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = plan.Cost.StartUpCost
		plan.Cost.OutputRows = cheapest.Plan.Cost.OutputRows
		plan.Cost.SizePerRow = outerTable.sizePerRow

		// If the presorted plan is cheaper than the explicit sort plan, we use
		// the presorted one.
		if p := outerTable.plans.GetOPlan(key1); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			oplan1 = plan
		} else {
			oplan1 = p
		}
	}

	// If the presorted start-up cost plan exists and is cheaper than the
	// explicit sort plan, we use the presorted one.
	if p := outerTable.plans.GetSPlan(key1); p == nil || oplan1.Cost.StartUpCost < p.Cost.StartUpCost {
		splan1 = oplan1
	} else {
		splan1 = p
	}

	// We do the same thing for innertable.
	for i, item := range innerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < cheapest.Plan.Cost.OverallCost {
			cheapest = item
		}
	}
	if cheapest.Key == key2 {
		oplan2 = cheapest.Plan
	} else {
		sortKeys := []plans.SortKey{getSortKey(planner.qc, cond.Base2ID, cond.Table2ID, cond.Column2Key)}

		plan := plans.NewSortPlan(sortKeys, 0).AddChild(cheapest.Plan)
		plan.Cost.StartUpCost = cheapest.Plan.Cost.OverallCost + costSorting(cheapest.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = plan.Cost.StartUpCost
		plan.Cost.OutputRows = cheapest.Plan.Cost.OutputRows
		plan.Cost.SizePerRow = innerTable.sizePerRow

		if p := innerTable.plans.GetOPlan(key2); p == nil || plan.Cost.OverallCost < p.Cost.OverallCost {
			oplan2 = plan
		} else {
			oplan2 = p
		}
	}

	if p := innerTable.plans.GetSPlan(key2); p == nil || oplan2.Cost.StartUpCost < p.Cost.StartUpCost {
		splan2 = oplan2
	} else {
		splan2 = p
	}

	startupCost := splan1.Cost.StartUpCost + splan2.Cost.StartUpCost
	overallCost := oplan1.Cost.OverallCost + oplan2.Cost.OverallCost
	for _, key := range []string{key1, key2} {
		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := ts.plans.GetSPlan(key); p == nil || startupCost < p.Cost.StartUpCost {
			outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
			innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

			plan := plans.NewMergeJoinPlan(
				outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(ts.predicates), ast.InnerJoin, nil,
			).AddChild(splan1, splan2)
			plan.Cost.StartUpCost = startupCost
			plan.Cost.OverallCost = splan1.Cost.OverallCost + splan2.Cost.OverallCost
			plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
			plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

			ts.plans.SetSPlan(key, plan)
		}

		// The generated plan is compared with existing plan of same presorted
		// key, and the cheaper one is kept.
		if p := ts.plans.GetOPlan(key); p == nil || overallCost < p.Cost.OverallCost {
			outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
			innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

			plan := plans.NewMergeJoinPlan(
				outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(ts.predicates), ast.InnerJoin, nil,
			).AddChild(oplan1, oplan2)
			plan.Cost.StartUpCost = oplan1.Cost.StartUpCost + oplan2.Cost.StartUpCost
			plan.Cost.OverallCost = overallCost
			plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
			plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

			ts.plans.SetOPlan(key, plan)
		}
	}
}

func (planner *SelectPlanner) buildHashJoinPlans(ts, outerTable, innerTable *TableSet, cond *JoinCondition) {
	var (
		splan1 PlanGroupItem
		oplan1 PlanGroupItem
		splan2 PlanGroupItem
		oplan2 PlanGroupItem
	)

	for i, item := range outerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < oplan1.Plan.Cost.OverallCost {
			oplan1 = item
		}

		if i == 0 || item.Plan.Cost.StartUpCost < splan1.Plan.Cost.StartUpCost {
			splan1 = item
		}
	}

	for i, item := range innerTable.plans.OItems() {
		if i == 0 || item.Plan.Cost.OverallCost < oplan2.Plan.Cost.OverallCost {
			oplan2 = item
		}

		if i == 0 || item.Plan.Cost.StartUpCost < splan2.Plan.Cost.StartUpCost {
			splan2 = item
		}
	}

	// Choose the table with the smallest size to build the hash table.
	if oplan1.Plan.Cost.SizePerRow*oplan1.Plan.Cost.OutputRows < oplan2.Plan.Cost.SizePerRow*oplan2.Plan.Cost.OutputRows {
		oplan1, oplan2 = oplan2, oplan1
		splan1, splan2 = splan2, splan1
		cond.SwapT1T2()
	}

	// Only tables with regular columns are selected to build hash tables, because for list columns, the number of keys is usually small,
	// and building hash tables for them is inefficient.
	if cond.ListColumnKey != "" && cond.ListColumnKey == cond.Column2Key {
		oplan1, oplan2 = oplan2, oplan1
		splan1, splan2 = splan2, splan1
		cond.SwapT1T2()
	}

	splan2 = oplan2
	startupCost := splan1.Plan.Cost.StartUpCost + splan2.Plan.Cost.OverallCost + costHash(splan2.Plan.Cost.OutputRows)
	overallCost := oplan1.Plan.Cost.OverallCost + oplan2.Plan.Cost.OverallCost + costHash(oplan2.Plan.Cost.OutputRows)
	outerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base1ID, cond.Table1ID)]
	innerJoinIndex := planner.qc.tableJoinIndex[MakeTableKey(cond.Base2ID, cond.Table2ID)]

	memSize := int64(oplan2.Plan.Cost.SizePerRow * oplan2.Plan.Cost.OutputRows * 2)
	if hjMemTracker.CheckExceed(memSize) {
		return
	}
	planner.totalMemSize += memSize
	hjMemTracker.Consume(memSize)

	if p := ts.plans.GetSPlan(splan1.Key); p == nil || startupCost < p.Cost.StartUpCost {
		plan := plans.NewHashJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(ts.predicates), ast.InnerJoin, nil, cond.OpType,
		).AddChild(splan1.Plan, splan2.Plan)
		plan.Cost.StartUpCost = startupCost
		plan.Cost.OverallCost = splan1.Plan.Cost.OverallCost + splan2.Plan.Cost.OverallCost + costHash(splan2.Plan.Cost.OutputRows)
		plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		ts.plans.SetSPlan(splan1.Key, plan)
	}

	if p := ts.plans.GetOPlan(oplan1.Key); p == nil || overallCost < p.Cost.OverallCost {
		plan := plans.NewHashJoinPlan(
			outerJoinIndex, innerJoinIndex, cond.Base1ID, cond.Table1ID, cond.Table1Name, cond.Column1Key, cond.Column1Name, cond.Base2ID, cond.Table2ID, cond.Table2Name, cond.Column2Key, cond.Column2Name, mixPredicates(ts.predicates), ast.InnerJoin, nil, cond.OpType,
		).AddChild(oplan1.Plan, oplan2.Plan)
		plan.Cost.StartUpCost = oplan1.Plan.Cost.StartUpCost + oplan2.Plan.Cost.OverallCost + costHash(oplan2.Plan.Cost.OutputRows)
		plan.Cost.OverallCost = overallCost
		plan.Cost.OutputRows = ts.tableRows * ts.predicateSelectivity
		plan.Cost.SizePerRow = outerTable.sizePerRow + innerTable.sizePerRow

		ts.plans.SetOPlan(oplan1.Key, plan)
	}
}

func (planner *SelectPlanner) searchAggregationPlans() (*plans.PlanNode, error) {
	var group *PlanGroup
	if planner.tree.Height() > 0 {
		group = planner.tree.Get(planner.tree.Height()-1, 0).plans
	}
	if group == nil || group.Size() == 0 {
		return nil, fmt.Errorf("failed to get plans from join tree")
	}

	// Select list expressions should be evaluated after all joins have been
	// performed.
	for _, plan := range group.Plans() {
		switch x := plan.Op.(type) {
		case *plans.TableScanOp:
			x.SelectList = planner.qc.selectList
		case *plans.IndexScanOp:
			x.SelectList = planner.qc.selectList
		case *plans.LoopJoinOp:
			x.SelectList = planner.qc.selectList
		case *plans.MergeJoinOp:
			x.SelectList = planner.qc.selectList
		case *plans.HashJoinOp:
			x.SelectList = planner.qc.selectList
		default:
			return nil, fmt.Errorf("failed to set select list")
		}
	}

	group = planner.buildGroupPlan(group)
	group = planner.buildOrderPlan(group)
	group = planner.buildDedupPlan(group)
	plan := planner.buildLimitPlan(group)

	return plan, nil
}

func (planner *SelectPlanner) buildGroupPlan(group *PlanGroup) *PlanGroup {
	if planner.stmt.GroupBy == nil && len(planner.qc.aggFuncList) == 0 {
		return group
	}

	var (
		groupPlan *plans.PlanNode
	)

	sortKeys, _ := getSortKeysFromGroup(planner.qc, planner.stmt.GroupBy)
	cartesianProduct := getCartesianProduct(planner.qc, sortKeys)

	var (
		multiValueGroupKeys = make([]string, 0)
	)

	for _, k := range sortKeys {
		if k.MultiValueGroup {
			multiValueGroupKeys = append(multiValueGroupKeys, k.ColumnKey)
		}
	}

	if group.Size() > 0 {
		var (
			extendedFields    []plans.ExtendedField
			assistsAvgKeysMap map[string][]string
		)

		if len(multiValueGroupKeys) > 0 {
			extendedFields, assistsAvgKeysMap = checkExtendedFields(planner.qc, planner.qc.selectList)
		}

		var child *plans.PlanNode
		for _, item := range group.OItems() {
			if child == nil || child.Cost.OverallCost > item.Plan.Cost.OverallCost {
				child = item.Plan
			}
		}
		groupPlan = plans.NewHashGroupPlan(
			planner.stmt.GroupBy, planner.stmt.Having, planner.qc.aggFuncList, sortKeys,
		).AddChild(child)
		if planner.stmt.GroupBy == nil {
			groupPlan.Cost.StartUpCost = child.Cost.OverallCost
			groupPlan.Cost.OverallCost = child.Cost.OverallCost
			groupPlan.Cost.OutputRows = 1
		} else {
			groupPlan.Cost.StartUpCost = child.Cost.OverallCost + costHash(child.Cost.OutputRows)
			groupPlan.Cost.OverallCost = groupPlan.Cost.StartUpCost
			groupPlan.Cost.OutputRows = min(child.Cost.OutputRows, cartesianProduct)
		}
		if len(multiValueGroupKeys) > 0 {
			child := groupPlan
			groupPlan = plans.NewMultiValueGroupPlan(extendedFields, multiValueGroupKeys, assistsAvgKeysMap).AddChild(child)
			groupPlan.Cost.StartUpCost = child.Cost.OverallCost + costHash(child.Cost.OutputRows)
			groupPlan.Cost.OverallCost = groupPlan.Cost.StartUpCost
			// Theoretically, the multi-value group will expand the number of output rows,
			// but we simplify by assuming that the number of output rows is the same as the number of input rows.
			groupPlan.Cost.OutputRows = child.Cost.OutputRows
		}
	}

	group = newPlanGroup()

	group.SetSPlan("", groupPlan)
	group.SetOPlan("", groupPlan)

	return group
}

func (planner *SelectPlanner) buildDedupPlan(group *PlanGroup) *PlanGroup {
	if !planner.stmt.Distinct {
		return group
	}

	var (
		key   string
		splan *plans.PlanNode
		oplan *plans.PlanNode
	)

	sortKeys, exprs := getSortKeysFromDistinct(planner.qc, planner.qc.selectList)
	cartesianProduct := getCartesianProduct(planner.qc, sortKeys)
	if len(sortKeys) > 0 && sortKeys[0].TableID != "" {
		key = MakeTableKey(sortKeys[0].BaseID, sortKeys[0].TableID, sortKeys[0].ColumnKey)
	}

	if key != "" && group.GetSPlan(key) != nil {
		child := group.GetSPlan(key)
		sortPrefix := 1
		if len(child.SortKeys) != 0 {
			sortPrefix = commonSortPrefix(sortKeys, child.SortKeys, exprs)
		}

		// The sorting cost of extra sort keys is ignored, because we assumed
		// that the increasing sort will fit in memory and the cost is almost
		// zero.
		splan = plans.NewDedupPlan(sortKeys, sortPrefix).AddChild(child)
		splan.Cost.StartUpCost = child.Cost.StartUpCost
		splan.Cost.OverallCost = child.Cost.OverallCost
		splan.Cost.OutputRows = min(child.Cost.OutputRows, cartesianProduct)
		splan.SortKeys = sortKeys
	}

	if group.Size() > 0 {
		var child *plans.PlanNode
		for _, item := range group.OItems() {
			if child == nil || child.Cost.OverallCost > item.Plan.Cost.OverallCost {
				child = item.Plan
			}
		}
		oplan = plans.NewDedupPlan(sortKeys, 0).AddChild(child)
		oplan.Cost.StartUpCost = child.Cost.OverallCost + costSorting(child.Cost.OutputRows)
		oplan.Cost.OverallCost = oplan.Cost.StartUpCost + costBuffering(child.Cost.OutputRows)
		oplan.Cost.OutputRows = min(child.Cost.OutputRows, cartesianProduct)
		oplan.SortKeys = sortKeys
	}

	group = newPlanGroup()
	if splan != nil {
		group.SetSPlan(key, splan)
	} else {
		group.SetSPlan(key, oplan)
	}
	group.SetOPlan(key, oplan)

	return group
}

func (planner *SelectPlanner) buildOrderPlan(group *PlanGroup) *PlanGroup {
	if planner.stmt.OrderBy == nil {
		return group
	}

	var (
		key   string
		splan *plans.PlanNode
		oplan *plans.PlanNode
	)

	sortKeys, exprs := getSortKeysFromOrder(planner.qc, planner.stmt.OrderBy)
	if len(sortKeys) > 0 && sortKeys[0].TableID != "" {
		key = MakeTableKey(sortKeys[0].BaseID, sortKeys[0].TableID, sortKeys[0].ColumnKey)
	}

	if key != "" && group.GetSPlan(key) != nil {
		child := group.GetSPlan(key)
		sortPrefix := 1
		if len(child.SortKeys) != 0 {
			sortPrefix = commonSortPrefix(sortKeys, child.SortKeys, exprs)
		}

		// The sorting cost of extra sort keys is ignored, because we assumed
		// that the increasing sort will fit in memory and the cost is almost
		// zero.
		splan = plans.NewSortPlan(sortKeys, sortPrefix).AddChild(child)
		splan.Cost.StartUpCost = child.Cost.StartUpCost
		splan.Cost.OverallCost = child.Cost.OverallCost
		splan.Cost.OutputRows = child.Cost.OutputRows
		splan.SortKeys = sortKeys

		if sortKeys[0].Reverse {
			planner.setDescendings(child)
		}
	}

	if group.Size() > 0 {
		var child *plans.PlanNode
		for _, item := range group.OItems() {
			if child == nil || child.Cost.OverallCost > item.Plan.Cost.OverallCost {
				child = item.Plan
			}
		}
		oplan = plans.NewSortPlan(sortKeys, 0).AddChild(child)
		oplan.Cost.StartUpCost = child.Cost.OverallCost + costSorting(child.Cost.OutputRows)
		oplan.Cost.OverallCost = oplan.Cost.StartUpCost + costBuffering(child.Cost.OutputRows)
		oplan.Cost.OutputRows = child.Cost.OutputRows
		oplan.SortKeys = sortKeys
	}

	group = newPlanGroup()
	if splan != nil {
		group.SetSPlan(key, splan)
	} else {
		group.SetSPlan(key, oplan)
	}
	group.SetOPlan(key, oplan)

	return group
}

// setDescendings sets the descending flag for the plan tree.
// The reverse sort order is considered when searching for the sort plan.
// However, it's too late that sub-plans are already generated with presorted
// orders. So we must traverse the plan tree to set the descending flag.
func (planner *SelectPlanner) setDescendings(node *plans.PlanNode) {
	// A implicit problem is that how to ensure the sort order is based on the
	// same column while traversing the plan tree?
	// Since the plan node in parameter is retrieved from a presorted plan, it
	// should have the same sort key it is passed along the planner (i.e. one
	// that has different sort key will be gathered in the unsorted group).
	// Also the explicit sort plan is always generated if the required sort key
	// is not found in the plan group.

	switch x := node.Op.(type) {
	case *plans.SortOp:
		x.SortKeys[0].Reverse = true
	case *plans.MultiValueGroupOp:
		return
	case *plans.HashGroupOp:
		return
	case *plans.MergeJoinOp:
		x.Descending = true
		planner.setDescendings(node.Children[0])
		planner.setDescendings(node.Children[1])
	case *plans.HashJoinOp:
		planner.setDescendings(node.Children[0])
		planner.setDescendings(node.Children[1])
	case *plans.LoopJoinOp:
		planner.setDescendings(node.Children[0])
	case *plans.IndexScanOp:
		i := len(x.IndexQuals) - 1
		switch x.IndexQuals[i].(type) {
		case *plans.RangeQual:
			x.Descending = true
		case *plans.LikeQual:
			x.Descending = true
		}
		return
	case *plans.TableScanOp:
		return
	}
}

func (planner *SelectPlanner) buildLimitPlan(group *PlanGroup) *plans.PlanNode {
	var (
		bestPlan *plans.PlanNode
		bestCost float64
	)

	if planner.stmt.Limit == nil {
		for _, item := range group.OItems() {
			if bestPlan == nil || bestCost > item.Plan.Cost.OverallCost {
				bestPlan = item.Plan
			}
		}
		return bestPlan
	}

	for _, path := range group.Plans() {
		offset := planner.stmt.Limit.Offset
		count := planner.stmt.Limit.Count
		skip := planner.stmt.Limit.Skip

		// The offset optimization allows skipping rows in TableScanOp (instead
		// of LimitOp), which reduces the formula calculation cost of skipped
		// rows. It's effective when the child plan is a table scan and there's
		// no filter.
		if op, ok := path.Op.(*plans.TableScanOp); ok {
			if op.Filter == nil {
				op.Offset = offset
				offset = 0
			}
		}

		var startupScale float64
		outputRows := int64(path.Cost.OutputRows)
		if outputRows <= 0 {
			startupScale = 1.0
		} else if offset >= outputRows {
			startupScale = 1.0
		} else {
			startupScale = float64(offset) / path.Cost.OutputRows
		}
		startupCost := path.Cost.StartUpCost + (path.Cost.OverallCost-path.Cost.StartUpCost)*startupScale

		var overallScale float64
		if outputRows <= 0 {
			overallScale = 1.0
		} else if count+offset >= outputRows {
			overallScale = 1.0
		} else {
			overallScale = float64(count+offset) / path.Cost.OutputRows
		}
		overallCost := path.Cost.StartUpCost + (path.Cost.OverallCost-path.Cost.StartUpCost)*overallScale

		if bestPlan == nil || bestCost > overallCost {
			bestPlan = plans.NewLimitPlan(offset, count, skip).AddChild(path)
			bestPlan.Cost.StartUpCost = startupCost
			bestPlan.Cost.OverallCost = overallCost
			bestPlan.Cost.OutputRows = float64(min(count, max(outputRows-offset, 0)))
			bestCost = overallCost
		}
	}

	return bestPlan
}

type PlanError struct {
	Err     error
	Explain string
}

func (err *PlanError) Error() string {
	return err.Err.Error()
}

func (err *PlanError) Unwrap() error {
	return err.Err
}

func buildSelectPlan(qc *queryContext, stmt *ast.SelectStmt, flags Flags) (*plans.PlanNode, error) {
	planner := newPlanner(qc, flags)

	plan, err := planner.buildSelectPlan(stmt)
	if err != nil {
		return nil, err
	}

	final := plans.NewSelectPlan(qc.projections).AddChild(plan)
	final.Cost.StartUpCost = plan.Cost.OverallCost
	final.Cost.OverallCost = plan.Cost.OverallCost
	final.Cost.OutputRows = plan.Cost.OutputRows
	final.MemSize = planner.totalMemSize

	if SQLConfig.ExecCostHardLimit != 0 && final.Cost.OverallCost > SQLConfig.ExecCostHardLimit {
		hjMemTracker.Release(planner.totalMemSize)
		return final, &PlanError{Err: ErrExecCostExceeded, Explain: final.Explain()}
	}

	return final, nil
}

func buildInsertPlan(qc *queryContext, stmt *ast.InsertStmt, kv bool, uid, token string, replace bool) (*plans.PlanNode, error) {
	kvTable, err := qc.kvBase.GetTableByName(stmt.Table.Name.Name, false, qc.tx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table %v: %w", stmt.Table.Name.Name, err)
	}

	var rows []sqltypes.Row
	for _, tuple := range stmt.Insert.Values {
		row := make(sqltypes.Row)
		if !kv {
			for i, key := range stmt.Insert.ColumnKeys {
				if tuple.Values[i].K == sqltypes.KindNULL {
					continue
				}
				col := kvTable.ColumnsByKey[key]
				row[col.Name] = tuple.Values[i].V
			}
		} else {
			for i, key := range stmt.Insert.ColumnKeys {
				if tuple.Values[i].K == sqltypes.KindNULL {
					continue
				}
				row[key] = tuple.Values[i].V
			}
		}
		rows = append(rows, row)
	}

	plan := plans.NewInsertPlan(kvTable.Id, rows, kv, uid, token, replace)
	return plan, nil
}

func buildUpdatePlan(qc *queryContext, stmt *ast.UpdateStmt, uid, token string) (*plans.PlanNode, error) {
	subquery := new(ast.SelectStmt)
	subquery.From = &ast.TableRefsClause{Refs: &ast.TableRefs{List: []ast.ResultSet{&ast.TableRef{Name: &ast.TableName{Schema: qc.kvBase.ID, Name: stmt.Table.Name.Name}}}}}
	subquery.Where = stmt.Where

	planner := newPlanner(qc, Flags{})
	plan, err := planner.buildSelectPlan(subquery)
	if err != nil {
		return nil, err
	}

	kvTable, err := qc.kvBase.GetTableByName(stmt.Table.Name.Name, false, qc.tx)
	if err != nil {
		hjMemTracker.Release(planner.totalMemSize)
		return nil, fmt.Errorf("failed to get table %v: %w", stmt.Table.Name.Name, err)
	}
	autoLinkPlans := findAutoLinkPlans(plan)
	key := MakeTableKey(qc.kvBase.ID, stmt.Table.Name.Name)
	plan = plans.NewUpdatePlan(kvTable.Id, subquery.Where, stmt.Table.Name.Name, qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key], stmt.Set.ColumnKeys, stmt.Set.Values, uid, token).AddChild(plan)
	plan.MemSize = planner.totalMemSize

	updateOp, _ := plan.Op.(*plans.UpdateOp)
	updateOp.AutoLinks = autoLinkPlans

	return plan, nil
}

func findAutoLinkPlans(node *plans.PlanNode) []*plans.AutoLinkPlan {
	for _, child := range node.Children {
		autoLinkPlans := findAutoLinkPlans(child)
		if len(autoLinkPlans) > 0 {
			return autoLinkPlans
		}
	}

	switch x := node.Op.(type) {
	case *plans.TableScanOp:
		if len(x.AutoLinks) > 0 {
			return x.AutoLinks
		}
	case *plans.IndexScanOp:
		if len(x.AutoLinks) > 0 {
			return x.AutoLinks
		}
	case *plans.LoopJoinOp:
		if len(x.AutoLinks) > 0 {
			return x.AutoLinks
		}
	}

	return nil
}

func buildDeletePlan(qc *queryContext, stmt *ast.DeleteStmt, token string) (*plans.PlanNode, error) {
	subquery := new(ast.SelectStmt)
	subquery.From = &ast.TableRefsClause{Refs: &ast.TableRefs{List: []ast.ResultSet{&ast.TableRef{Name: &ast.TableName{Schema: qc.kvBase.ID, Name: stmt.Table.Name.Name}}}}}
	subquery.Where = stmt.Where

	planner := newPlanner(qc, Flags{})
	plan, err := planner.buildSelectPlan(subquery)
	if err != nil {
		return nil, err
	}

	kvTable, err := qc.kvBase.GetTableByName(stmt.Table.Name.Name, false, qc.tx)
	if err != nil {
		hjMemTracker.Release(planner.totalMemSize)
		return nil, fmt.Errorf("failed to get table %v: %w", stmt.Table.Name.Name, err)
	}
	autoLinkPlans := findAutoLinkPlans(plan)
	key := MakeTableKey(qc.kvBase.ID, stmt.Table.Name.Name)
	plan = plans.NewDeletePlan(kvTable.Id, subquery.Where, stmt.Table.Name.Name, qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key], token).AddChild(plan)
	plan.MemSize = planner.totalMemSize

	deleteOp, _ := plan.Op.(*plans.DeleteOp)
	deleteOp.AutoLinks = autoLinkPlans
	return plan, nil
}

func buildExplainPlan(qc *queryContext, stmt *ast.ExplainStmt) (*plans.PlanNode, error) {
	plan, err := buildSelectPlan(qc, stmt.Select, Flags{})
	if err != nil && !errors.Is(err, ErrExecCostExceeded) {
		return nil, err
	}
	hjMemTracker.Release(plan.MemSize)
	plan.MemSize = 0

	qc.metadata.Columns = []sqltypes.OutputColumn{{
		ID:   "0001",
		Key:  "0001",
		Name: "Plan",
		Type: "long-text",
	}}
	plan = plans.NewResultPlan(sqltypes.Row{
		"0001": plan.Explain(),
	})

	return plan, nil
}
