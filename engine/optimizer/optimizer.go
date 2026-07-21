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
	"github.com/seafileltd/sea-db/storage/fkv"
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

type Bases struct {
	KV map[string]*bm.Base
}

func NewBases() *Bases {
	bases := new(Bases)
	bases.KV = make(map[string]*bm.Base)
	return bases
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
func OptimizeSelectStmt(ctx context.Context, stmt *ast.SelectStmt, params []interface{}, bases *Bases, flags Flags, tx fkv.Txn) (*sqltypes.OutputMetadata, *execute.ExecPlanNode, error) {
	qc := NewQueryContext(ctx, bases)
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
func OptimizeInsertStmt(ctx context.Context, stmt *ast.InsertStmt, params []interface{}, kvBase *bm.Base, kv bool, uid, token string, tx fkv.Txn) (*execute.ExecPlanNode, error) {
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
func OptimizeUpdateStmt(ctx context.Context, stmt *ast.UpdateStmt, params []interface{}, kvBase *bm.Base, uid, token string, tx fkv.Txn) (*execute.ExecPlanNode, error) {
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
func OptimizeDeleteStmt(ctx context.Context, stmt *ast.DeleteStmt, params []interface{}, kvBase *bm.Base, token string, tx fkv.Txn) (*execute.ExecPlanNode, error) {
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

func OptimizeExplainStmt(ctx context.Context, stmt *ast.ExplainStmt, params []interface{}, bases *Bases, flags Flags) (*sqltypes.OutputMetadata, *execute.ExecPlanNode, error) {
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

func buildPhysicalPlan(qc *queryContext, node *plans.PlanNode, tx fkv.Txn) *execute.ExecPlanNode {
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
		execNode.Op = execute.NewTableScanOp(x, qc.ctx, kvBase, queryColumns, tx)
	case *plans.ParallelTableScanOp:
		kvBase := qc.bases.KV[x.BaseID]
		key := MakeTableKey(x.BaseID, x.TableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		execNode.Op = execute.NewParallelTableScanOp(x, qc.ctx, kvBase, queryColumns, tx)
	case *plans.IndexScanOp:
		kvBase := qc.bases.KV[x.BaseID]
		key := MakeTableKey(x.BaseID, x.TableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		execNode.Op = execute.NewIndexScanOp(x, qc.ctx, kvBase, queryColumns, tx)
	case *plans.LoopJoinOp:
		kvBase := qc.bases.KV[x.InnerBaseID]
		key := MakeTableKey(x.InnerBaseID, x.InnerTableName)
		queryColumns := sqltypes.NewQueryColumns(qc.RefColumns[key], qc.FilterColumns[key], qc.ReusedColumns[key])
		execNode.Op = execute.NewLoopJoinOp(x, qc.ctx, kvBase, queryColumns, tx)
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
		execNode.Op = execute.NewUpdateOp(x, qc.ctx, qc.kvBase, tx)
	case *plans.DeleteOp:
		execNode.Op = execute.NewDeleteOp(x, qc.ctx, qc.kvBase, tx)
	default:
		return nil
	}

	return execNode
}
