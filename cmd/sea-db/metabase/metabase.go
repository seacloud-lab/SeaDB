package metabase

import (
	"context"
	"fmt"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

	"github.com/bytedance/sonic"
	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	metabaseUUID string

	// Metabase is opened during initialization and remains opened.
	kvMetaBase *bm.Base

	updateStatsCloser *z.Closer = z.NewCloser(0)
)

func Init() error {
	metabaseUUID = utils.MetabaseUUID

	if option.Cluster.Enable {
		// In cluster mode, the metabase requires manual initialization, and it
		// may not be available when the server starts. So we just try to get
		// the metabase, if it fails, we print a warning and continue.
		base, err := bm.GetBase(metabaseUUID, false)
		if err != nil {
			log.Warnf("failed to get metabase: %v", err)
			return nil
		}
		kvMetaBase = base

		templateBase, err := bm.GetBase(utils.DefaultTemplateBaseUUID, false)
		if err != nil {
			base.Close()
			log.Warnf("failed to get default template base: %v", err)
			return nil
		}
		templateBase.Close()

		updateStatsCloser.AddRunning(1)
		go updateStatsWorker()

	} else {
		base, err := bm.GetBase(metabaseUUID, true)
		if err != nil {
			return err
		}
		kvMetaBase = base

		err = StatsInit()
		if err != nil {
			return fmt.Errorf("failed to init stats: %w", err)
		}
		err = UserInit()
		if err != nil {
			return fmt.Errorf("failed to init user metabase tables: %w", err)
		}
		err = TemplateInit()
		if err != nil {
			return fmt.Errorf("failed to init template meta: %w", err)
		}
		err = BaseNameInit()
		if err != nil {
			return fmt.Errorf("failed to init base name meta: %w", err)
		}

		updateStatsCloser.AddRunning(1)
		go updateStatsWorker()
	}

	return nil
}

func SetupMetabase() error {
	base, err := bm.GetBase(metabaseUUID, true)
	if err != nil {
		return err
	}
	kvMetaBase = base

	err = StatsInit()
	if err != nil {
		return fmt.Errorf("failed to init stats: %w", err)
	}
	err = UserInit()
	if err != nil {
		return fmt.Errorf("failed to init user metabase tables: %w", err)
	}
	err = TemplateInit()
	if err != nil {
		return fmt.Errorf("failed to init template meta: %w", err)
	}
	err = BaseNameInit()
	if err != nil {
		return fmt.Errorf("failed to init base name meta: %w", err)
	}

	return nil
}

func Shutdown() {
	updateStatsCloser.SignalAndWait()
	kvMetaBase.Close()
}

// we should add additional columns in key value, when the metabase of table is updated.
func updateColumns(table *bm.Table, columns []*sqltypes.Column) error {
	var added []*sqltypes.Column
	for _, col := range columns {
		if _, ok := table.ColumnsByKey[col.Key]; ok {
			continue
		}
		added = append(added, col)
	}

	if len(added) > 0 {
		err := table.AddColumns(added, true)
		if err != nil {
			return err
		}
		err = table.SaveMetadata(true)
		if err != nil {
			return err
		}
	}

	return nil
}

func initTable(table *bm.Table, columns []*sqltypes.Column, indexes []metabaseIndexSpec) error {
	if err := table.AddColumns(columns, true); err != nil {
		return err
	}

	if err := table.SaveMetadata(true); err != nil {
		return err
	}

	for _, index := range indexes {
		if err := table.CreateIndex(context.Background(), index.unique, index.columns); err != nil {
			return err
		}
	}

	return nil
}

func Query(ctx context.Context, sql string, params ...any) ([]sqltypes.Row, error) {
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	selectStmt, _ := node.(*ast.SelectStmt)

	flags := optimizer.Flags{ConvertKeys: true}
	bases := optimizer.NewBases()
	bases.KV[kvMetaBase.ID] = kvMetaBase
	_, plan, err := optimizer.OptimizeSelectStmt(ctx, selectStmt, params, bases, flags, nil)
	if err != nil {
		return nil, err
	}

	data, err := execute.Execute(plan)
	if err != nil {
		return nil, err
	}

	var rows []sqltypes.Row
	if err := sonic.Unmarshal(data, &rows); err != nil {
		return nil, err
	}

	return rows, nil
}

func Insert(ctx context.Context, sql string, params ...any) error {
	node, err := parser.Parse(sql)
	if err != nil {
		return err
	}
	insertStmt, _ := node.(*ast.InsertStmt)

	plan, err := optimizer.OptimizeInsertStmt(ctx, insertStmt, params, kvMetaBase, true, "", "", nil)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return fmt.Errorf("failed to execute plan: %w", err)
	}

	return nil
}

func Update(ctx context.Context, sql string, params ...any) error {
	node, err := parser.Parse(sql)
	if err != nil {
		return err
	}
	updateStmt, _ := node.(*ast.UpdateStmt)

	plan, err := optimizer.OptimizeUpdateStmt(ctx, updateStmt, params, kvMetaBase, "", "", nil)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return fmt.Errorf("failed to execute plan: %w", err)
	}

	return nil
}

func Delete(ctx context.Context, sql string, params ...any) error {
	stmt, err := parser.Parse(sql)
	if err != nil {
		return fmt.Errorf("failed to parse sql: %w", err)
	}
	deleteStmt, ok := stmt.(*ast.DeleteStmt)
	if !ok {
		return fmt.Errorf("not a delete statement")
	}

	plan, err := optimizer.OptimizeDeleteStmt(ctx, deleteStmt, params, kvMetaBase, "", nil)
	if err != nil {
		return fmt.Errorf("failed to optimize delete stmt: %w", err)
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return fmt.Errorf("failed to execute plan: %w", err)
	}

	return nil
}
