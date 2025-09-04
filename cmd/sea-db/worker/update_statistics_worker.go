package worker

import (
	"context"
	"fmt"

	"sync"

	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	bm "github.com/seafileltd/sea-db/storage/basemanager"
	log "github.com/sirupsen/logrus"
)

type updateStatisticsPool struct {
	*worker_pool.WorkerPool
	sync.Mutex
	inQueue map[string]struct{}
}

func newUpdateStatisticsPool() *updateStatisticsPool {
	pool := &updateStatisticsPool{
		inQueue: make(map[string]struct{}),
	}
	pool.WorkerPool = worker_pool.NewWorkerPool(3, pool.handleUpdateStatistics, pool.enqueueCheck)
	pool.AddRunning(1)
	go pool.receiveUpdateStatisticsTask()
	return pool
}

func (p *updateStatisticsPool) receiveUpdateStatisticsTask() {
	defer p.Done()
	for {
		select {
		case <-p.HasBeenClosed():
			return
		case t, ok := <-bm.UpdateStatisticsChannel:
			if !ok {
				return
			}
			if t != nil {
				err := p.Enqueue(t)
				if err != nil {
					log.Debugf("enqueue update table statistics err: %v", err)
				}
			}
		}
	}
}

func (p *updateStatisticsPool) enqueueCheck(task worker_pool.Task) error {
	t, ok := task.(*bm.UpdateStatisticsTask)
	if !ok {
		return nil
	}
	key := t.BaseId + t.TableId
	p.Lock()
	defer p.Unlock()

	if _, ok = p.inQueue[key]; ok {
		return fmt.Errorf("the update statistics task base: %s table: %s is already in queue", t.BaseId, t.TableId)
	}
	p.inQueue[key] = struct{}{}
	return nil
}

func (p *updateStatisticsPool) handleUpdateStatistics(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*bm.UpdateStatisticsTask)
	if !ok {
		return fmt.Errorf("failed to handle update table statistics: wrong task type (%T)", obj)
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
	defer base.Close()

	table, err := base.GetTableByID(task.TableId, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s in base %s: %w", task.TableId, task.BaseId, err)
	}

	log.Infof("updale table statistics: row: %v, last row: %v", table.RowCount(), table.LastRowCount())
	err = table.UpdateStatistics()
	if err != nil {
		return fmt.Errorf("failed to update table statistics for table %s in base %s: %w", task.TableId, task.BaseId, err)
	}

	return nil
}
