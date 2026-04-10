package metabase

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/engine/execute"
	"github.com/seafileltd/sea-db/engine/optimizer"
	"github.com/seafileltd/sea-db/engine/parser"
	"github.com/seafileltd/sea-db/engine/parser/ast"
	"github.com/seafileltd/sea-db/engine/sqltypes"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	"github.com/seafileltd/sea-db/utils"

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
		err := table.AddColumns(added)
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

func executeQuery(kvBase *bm.Base, sql string) ([]sqltypes.Row, error) {
	node, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	selectStmt, _ := node.(*ast.SelectStmt)

	var wg sync.WaitGroup
	ctx := context.Background()
	flags := optimizer.Flags{ConvertKeys: true}
	bases := optimizer.NewBases()
	bases.KV[kvBase.ID] = kvBase
	_, plan, err := optimizer.OptimizeSelectStmt(ctx, &wg, selectStmt, nil, bases, flags, nil)
	if err != nil {
		return nil, err
	}

	op, err := execute.Execute(plan)
	if err != nil {
		return nil, err
	}

	data, err := execute.Output(op)
	if err != nil {
		return nil, err
	}

	var rows []sqltypes.Row
	if err := json.Unmarshal(data, &rows); err != nil {
		return nil, err
	}

	wg.Wait()
	if err := execute.Error(ctx, plan); err != nil {
		return nil, err
	}

	return rows, nil
}

func executeInsert(kvMetaBase *bm.Base, sql string, params ...any) error {
	node, err := parser.Parse(sql)
	if err != nil {
		return err
	}
	insertStmt, _ := node.(*ast.InsertStmt)

	var wg sync.WaitGroup
	plan, err := optimizer.OptimizeInsertStmt(context.Background(), &wg, insertStmt, params, kvMetaBase, true, "", "", nil)
	if err != nil {
		return err
	}
	plan.Op.Start()

	wg.Wait()
	if err := plan.Op.Error(); err != nil {
		return err
	}

	return nil
}

func executeUpdate(kvBase *bm.Base, sql string) error {
	node, err := parser.Parse(sql)
	if err != nil {
		return err
	}
	updateStmt, _ := node.(*ast.UpdateStmt)

	var wg sync.WaitGroup
	ctx := context.Background()
	plan, err := optimizer.OptimizeUpdateStmt(ctx, &wg, updateStmt, nil, kvBase, "", "", nil)
	if err != nil {
		return err
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return err
	}

	wg.Wait()
	if err := execute.Error(ctx, plan); err != nil {
		return err
	}

	return nil
}

func executeDelete(kvBase *bm.Base, sql string) error {
	stmt, err := parser.Parse(sql)
	if err != nil {
		return fmt.Errorf("failed to parse sql: %w", err)
	}
	deleteStmt, ok := stmt.(*ast.DeleteStmt)
	if !ok {
		return fmt.Errorf("not a delete statement")
	}

	var wg sync.WaitGroup
	ctx := context.Background()
	plan, err := optimizer.OptimizeDeleteStmt(ctx, &wg, deleteStmt, nil, kvBase, "", nil)
	if err != nil {
		return fmt.Errorf("failed to optimize delete stmt: %w", err)
	}

	_, err = execute.Execute(plan)
	if err != nil {
		return fmt.Errorf("failed to execute plan: %w", err)
	}

	wg.Wait()
	err = execute.Error(ctx, plan)
	if err != nil {
		return fmt.Errorf("failed to execute op: %w", err)
	}

	return nil
}
