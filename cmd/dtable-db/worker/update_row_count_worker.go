package worker

import (
	"context"
	"fmt"

	"sync"

	"github.com/seafileltd/dtable-db/cmd/dtable-db/metabase"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/worker/worker_pool"
	bm "github.com/seafileltd/dtable-db/storage/basemanager"
	log "github.com/sirupsen/logrus"
)

type updateRowCountPool struct {
	*worker_pool.WorkerPool
	sync.Mutex
	inQueue map[string]struct{}
}

func newUpdateRowCountPool() *updateRowCountPool {
	pool := &updateRowCountPool{
		inQueue: make(map[string]struct{}),
	}
	pool.WorkerPool = worker_pool.NewWorkerPool(3, pool.handleUpdateRowCount, pool.enqueueCheck)
	pool.AddRunning(1)
	go pool.receiveUpdateRowCountTask()
	return pool
}

type UpdateRowCountTask struct {
	BaseId  string
	TableId string
}

func (p *updateRowCountPool) receiveUpdateRowCountTask() {
	defer p.Done()
	for {
		select {
		case <-p.HasBeenClosed():
			return
		case t, ok := <-bm.RecalculateRowCountChannel:
			if !ok {
				return
			}
			if t != nil {
				err := p.Enqueue(&UpdateRowCountTask{BaseId: t.BaseId, TableId: t.TableId})
				if err != nil {
					log.Debugf("enqueue update row count task err: %v", err)
				}
			}
		}
	}
}

func (p *updateRowCountPool) enqueueCheck(task worker_pool.Task) error {
	t, ok := task.(*UpdateRowCountTask)
	if !ok {
		return nil
	}
	key := t.BaseId + t.TableId
	p.Lock()
	defer p.Unlock()
	// the table is already in re-calculation, we ignore it.
	if _, ok = p.inQueue[key]; ok {
		return fmt.Errorf("the recalculate task base: %s table: %s is already in queue", t.BaseId, t.TableId)
	}
	p.inQueue[key] = struct{}{}
	return nil
}

func (p *updateRowCountPool) handleUpdateRowCount(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*UpdateRowCountTask)
	if !ok {
		return fmt.Errorf("failed to handle UpdateRowCount: wrong task type (%T)", obj)
	}

	defer func() {
		p.Lock()
		delete(p.inQueue, task.BaseId+task.TableId)
		p.Unlock()
	}()

	base, err := bm.GetBase(task.BaseId, false)
	if err != nil {
		return fmt.Errorf("failed to get bm base %s: %w", task.BaseId, err)
	}
	defer base.Close(false)

	table, err := base.GetTableByID(task.TableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get bm table %s in base %s: %w", task.TableId, task.BaseId, err)
	}
	err = table.ScanAndUpdateRowCount()
	if err != nil {
		return fmt.Errorf("failed to update row count for bm table %s in base %s: %w", task.TableId, task.BaseId, err)
	}

	err = metabase.UpdateBaseStats(task.BaseId, table.Name)
	if err != nil {
		log.Errorf("failed to update base stats for table %s in base %s: %v", table.Name, task.BaseId, err)
	}

	return nil
}
