package optimizer

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	plans "github.com/seafileltd/sea-db/engine/optimizer/plan"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/storage/kv"
)

var (
	SQLConfig                option.SQLConfig
	hjMemTracker             *MemTracker
	ErrTablePermissionDenied = errors.New("no permission to access table")
)

func Init(config option.SQLConfig) {
	SQLConfig = config
	SeqGetCost = 1.0
	RandGetCost = 60.0
	SeqIOCost = 1.5
	RandIOCost = 4.0
	BufferCost = 0.2
	HashGroupCost = 0.002

	hjMemTracker = newHashJoinMemTracker()
}

func ReleaseHashJoinMemory(b int64) {
	if b == 0 {
		return
	}
	hjMemTracker.Release(b)
}

type Flags struct {
	ConvertKeys bool

	ConvertLink bool

	ConvertDate bool

	OnlyLoopJoin  bool
	OnlyMergeJoin bool
	OnlyHashJoin  bool
}

func NewBases() *bm.Bases {
	return bm.NewBases()
}

func MakeTableKey(elements ...string) string {
	return strings.Join(elements, ".")
}

// OptimizeSelectStmt checks the SELECT statement and returns a execute plan.
//
// A query context will be created first. It holds the bases, tables, and
// metadata of the query. It does not hold the original statement or parts of
// that.
// Checker will do the semantic checking of the statement. Also it fills the
// query context.
// Planner generates several logical plans from the SELECT statement and
// returns the best one.
// Finally, the physical plan is generated from the logical plan.
func OptimizeSelectStmt(ctx context.Context, stmt *ast.SelectStmt, params []interface{}, bases *bm.Bases, flags Flags, tx kv.Txn) (*sqltypes.OutputMetadata, *execute.ExecPlanNode, error) {
	qc := NewQueryContext(ctx, bases)
	qc.hasExplicitTxn = tx != nil
	err := CheckSelectStmt(qc, stmt, params, flags)
	if err != nil {
		return nil, nil, CheckError{err: err}
	}

	if qc.planCacheItem.Plan != nil {
		if !hjMemTracker.CheckExceed(qc.planCacheItem.Plan.MemSize) {
			hjMemTracker.Consume(qc.planCacheItem.Plan.MemSize)
			execNode := buildPhysicalPlan(qc, qc.planCacheItem.Plan, tx)
			return qc.metadata, execNode, nil
		}
	}

	plan, err := buildSelectPlan(qc, stmt, flags)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to plan select statement: %w", err)
	}
	updateCachedPlan(qc.planCacheItem, plan)

	execNode := buildPhysicalPlan(qc, plan, tx)
	return qc.metadata, execNode, nil
}

// OptimizeInsertStmt checks the INSERT and Replace statement and returns a execute plan.
func OptimizeInsertStmt(ctx context.Context, stmt *ast.InsertStmt, params []interface{}, kvBase *bm.Base, kv bool, uid, token string, tx kv.Txn) (*execute.ExecPlanNode, error) {
	bases := NewBases()
	bases.KV[kvBase.ID] = kvBase
	qc := NewQueryContext(ctx, bases)
	err := checkInsertStmt(qc, stmt, params, kv)
	if err != nil {
		return nil, CheckError{err: err}
	}
	plan, err := buildInsertPlan(qc, stmt, kv, uid, token, stmt.Replace)
	if err != nil {
		return nil, fmt.Errorf("failed to plan insert statement: %w", err)
	}
	execNode := buildPhysicalPlan(qc, plan, tx)
	return execNode, nil
}

// OptimizeUpdateStmt checks the UPDATE statement and returns a execute plan.
func OptimizeUpdateStmt(ctx context.Context, stmt *ast.UpdateStmt, params []interface{}, kvBase *bm.Base, uid, token string, tx kv.Txn) (*execute.ExecPlanNode, error) {
	bases := NewBases()
	bases.KV[kvBase.ID] = kvBase
	qc := NewQueryContext(ctx, bases)
	err := checkUpdateStmt(qc, stmt, params)
	if err != nil {
		return nil, CheckError{err: err}
	}
	plan, err := buildUpdatePlan(qc, stmt, uid, token)
	if err != nil {
		return nil, fmt.Errorf("failed to plan update statement: %w", err)
	}
	execNode := buildPhysicalPlan(qc, plan, tx)
	return execNode, nil
}

// OptimizeDeleteStmt checks the DELETE statement and returns a execute plan.
func OptimizeDeleteStmt(ctx context.Context, stmt *ast.DeleteStmt, params []interface{}, kvBase *bm.Base, token string, tx kv.Txn) (*execute.ExecPlanNode, error) {
	bases := NewBases()
	bases.KV[kvBase.ID] = kvBase
	qc := NewQueryContext(ctx, bases)
	err := checkDeleteStmt(qc, stmt, params)
	if err != nil {
		return nil, CheckError{err: err}
	}
	plan, err := buildDeletePlan(qc, stmt, token)
	if err != nil {
		return nil, fmt.Errorf("failed to plan delete statement: %w", err)
	}
	execNode := buildPhysicalPlan(qc, plan, tx)
	return execNode, nil
}

func OptimizeExplainStmt(ctx context.Context, stmt *ast.ExplainStmt, params []interface{}, bases *bm.Bases, flags Flags) (*sqltypes.OutputMetadata, *execute.ExecPlanNode, error) {
	qc := NewQueryContext(ctx, bases)
	err := CheckSelectStmt(qc, stmt.Select, params, flags)
	if err != nil {
		return nil, nil, CheckError{err: err}
	}

	plan, err := buildExplainPlan(qc, stmt)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to plan explain statement: %w", err)
	}
	execNode := buildPhysicalPlan(qc, plan, nil)
	return qc.metadata, execNode, nil
}

func buildPhysicalPlan(qc *queryContext, node *plans.PlanNode, tx kv.Txn) *execute.ExecPlanNode {
	execNode := new(execute.ExecPlanNode)
	execNode.MemSize = node.MemSize
	for _, child := range node.Children {
		execNode.Children = append(execNode.Children, buildPhysicalPlan(qc, child, tx))
	}

	switch x := node.Op.(type) {
	case *plans.ResultOp:
		execNode.Op = execute.NewResultOp(x, qc.ctx)
	case *plans.TableScanOp:
		kvBase := qc.bases.KV[x.BaseID]
		key := MakeTableKey(x.BaseID, x.TableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		scanOp := execute.NewTableScanOp(x, qc.ctx, kvBase, queryColumns, tx)
		scanOp.AutoLinks = buildAutoLinkOps(qc, x.AutoLinks, kvBase, tx)
		execNode.Op = scanOp
	case *plans.IndexScanOp:
		kvBase := qc.bases.KV[x.BaseID]
		key := MakeTableKey(x.BaseID, x.TableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		scanOp := execute.NewIndexScanOp(x, qc.ctx, kvBase, queryColumns, tx)
		scanOp.AutoLinks = buildAutoLinkOps(qc, x.AutoLinks, kvBase, tx)
		execNode.Op = scanOp
	case *plans.LoopJoinOp:
		kvBase := qc.bases.KV[x.InnerBaseID]
		key := MakeTableKey(x.InnerBaseID, x.InnerTableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		join := execute.NewLoopJoinOp(x, qc.ctx, kvBase, queryColumns, tx)
		join.AutoLinks = buildAutoLinkOps(qc, x.AutoLinks, kvBase, tx)
		execNode.Op = join
	case *plans.MergeJoinOp:
		execNode.Op = execute.NewMergeJoinOp(x, qc.ctx)
	case *plans.HashJoinOp:
		kvBase := qc.bases.KV[x.InnerBaseID]
		execNode.Op = execute.NewHashJoinOp(x, qc.ctx, kvBase, tx)
	case *plans.SortGroupOp:
		execNode.Op = execute.NewSortGroupOp(x, qc.ctx)
	case *plans.HashGroupOp:
		execNode.Op = execute.NewHashGroupOp(x, qc.ctx)
	case *plans.MultiValueGroupOp:
		execNode.Op = execute.NewMultiValueGroupOp(x, qc.ctx)
	case *plans.SortOp:
		execNode.Op = execute.NewSortOp(x, qc.ctx)
	case *plans.DedupOp:
		execNode.Op = execute.NewDedupOp(x, qc.ctx)
	case *plans.LimitOp:
		execNode.Op = execute.NewLimitOp(x, qc.ctx)
	case *plans.SelectOp:
		execNode.Op = execute.NewSelectOp(x, qc.ctx)
	case *plans.InsertOp:
		execNode.Op = execute.NewInsertOp(x, qc.ctx, qc.kvBase, tx)
	case *plans.UpdateOp:
		updateOp := execute.NewUpdateOp(x, qc.ctx, qc.kvBase, tx)
		updateOp.AutoLinks = buildAutoLinkOps(qc, x.AutoLinks, qc.kvBase, tx)
		execNode.Op = updateOp
	case *plans.DeleteOp:
		deleteOp := execute.NewDeleteOp(x, qc.ctx, qc.kvBase, tx)
		deleteOp.AutoLinks = buildAutoLinkOps(qc, x.AutoLinks, qc.kvBase, tx)
		execNode.Op = deleteOp
	default:
		return nil
	}

	return execNode
}

func buildAutoLinkOps(qc *queryContext, autoLinkPlans []*plans.AutoLinkPlan, base *bm.Base, tx kv.Txn) []*execute.AutoLinkOperator {
	ops := make([]*execute.AutoLinkOperator, 0, len(autoLinkPlans))

	for _, autoLinkPlan := range autoLinkPlans {
		targetBase, targetTx := base, tx
		if autoLinkPlan.OtherBaseID != base.ID {
			targetBase = qc.bases.KV[autoLinkPlan.OtherBaseID]
		}
		if autoLinkPlan.OtherBaseID != qc.kvBase.ID {
			targetTx = nil
		}
		queryColumns := sqltypes.NewQueryColumns(autoLinkRefKeys(autoLinkPlan), nil, nil)
		var joinOp execute.Operator
		switch joinPlan := autoLinkPlan.JoinPlan.Op.(type) {
		case *plans.LoopJoinOp:
			joinOp = execute.NewLoopJoinOp(joinPlan, qc.ctx, targetBase, queryColumns, targetTx)
		case *plans.HashJoinOp:
			joinOp = execute.NewHashJoinOp(joinPlan, qc.ctx, targetBase, targetTx)
		}

		var hashJoinScanOp execute.Operator
		if autoLinkPlan.HashJoinBuildScanPlan != nil {
			// Hash joins on the same table share scanned rows. Register the union
			// of referenced columns for lazy cache reuse by serial readers.
			keysMap := make(map[string]struct{})
			keysMap["_pk"] = struct{}{}

			for _, otherPlan := range autoLinkPlans {
				if otherPlan.OtherBaseID == autoLinkPlan.OtherBaseID && otherPlan.OtherTableID == autoLinkPlan.OtherTableID && otherPlan.HashJoinBuildScanPlan != nil {
					for _, key := range autoLinkRefKeys(otherPlan) {
						keysMap[key] = struct{}{}
					}
				}
			}
			keys := make([]string, 0, len(keysMap))
			reusedColumnIndex := make(map[string]int, len(keysMap))
			for key := range keysMap {
				keys = append(keys, key)
				if key != "_pk" {
					reusedColumnIndex[key] = len(reusedColumnIndex)
				}
			}
			queryColumns = sqltypes.NewQueryColumns(keys, nil, reusedColumnIndex)
			hashJoinScanOp = execute.NewTableScanOp(autoLinkPlan.HashJoinBuildScanPlan.Op.(*plans.TableScanOp), qc.ctx, targetBase, queryColumns, targetTx)
		}
		ops = append(ops, execute.NewAutoLinkOperator(autoLinkPlan, joinOp, hashJoinScanOp, targetTx))
	}
	return ops
}

func autoLinkRefKeys(p *plans.AutoLinkPlan) []string {
	keys := []string{"_pk", p.DstMatchColumnKey}
	seen := map[string]bool{"_pk": true, p.DstMatchColumnKey: true}

	if p.ComputeAutoLink {
		if !seen[p.DisplayColumnKey] {
			keys = append(keys, p.DisplayColumnKey)
			seen[p.DisplayColumnKey] = true
		}
	}

	for _, formula := range p.LinkFormulas {
		for _, key := range append([]string{formula.TargetColumnKey}, formula.FilterColumns...) {
			if !seen[key] {
				keys = append(keys, key)
				seen[key] = true
			}
		}
	}

	return keys
}
