package worker

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/dgraph-io/ristretto/z"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

var (
	indexBuilder = NewIndexBuilder()

	IndexTaskWaiting IndexTaskStatus = "waiting"
	IndexTaskRunning IndexTaskStatus = "running"
	IndexTaskSuccess IndexTaskStatus = "success"
	IndexTaskFailure IndexTaskStatus = "failure"
)

// IndexTask represents a task to build the index.
// It should be read-only after created.
type IndexTask struct {
	ID          string
	BaseID      string
	TableID     string
	ColumnNames []string
	Unique      bool
	Name        string
	UpdatedAt   int64
	Status      IndexTaskStatus
}

type IndexTaskStatus string

func NewIndexTask(baseID, tableID string, columnNames []string, unique bool, name string) *IndexTask {
	task := new(IndexTask)
	task.ID = uuid.NewString()
	task.BaseID = baseID
	task.TableID = tableID
	task.ColumnNames = columnNames
	task.Unique = unique
	task.Name = name
	task.UpdatedAt = time.Now().Unix()
	task.Status = IndexTaskWaiting
	return task
}

// GetIndexTask returns the index task by taskID, or nil if not found.
func GetIndexTask(baseId, taskID string) *IndexTask {
	if taskID != "" {
		indexBuilder.mutex.Lock()
		task := indexBuilder.tasks[taskID]
		indexBuilder.mutex.Unlock()
		return task
	}
	var res *IndexTask
	indexBuilder.mutex.Lock()
	defer indexBuilder.mutex.Unlock()
	for _, t := range indexBuilder.tasks {
		if t.BaseID == baseId {
			if t.Status == IndexTaskWaiting || t.Status == IndexTaskRunning {
				return t
			}

			if res == nil {
				res = t
			} else {
				// There may be multiple finished tasks, and we always return the newest task results.
				if res.UpdatedAt < t.UpdatedAt {
					res = t
				}
			}
		}
	}
	return res
}

// ListBaseIndexTasks returns all index tasks by baseId.
func ListBaseIndexTasks(baseId string) []*IndexTask {
	res := make([]*IndexTask, 0)
	indexBuilder.mutex.Lock()
	for _, t := range indexBuilder.tasks {
		if t.BaseID == baseId {
			res = append(res, t)
		}
	}
	indexBuilder.mutex.Unlock()
	return res
}

// update returns a new task with the updated status.
func (task *IndexTask) update(status IndexTaskStatus) *IndexTask {
	t := *task
	t.UpdatedAt = time.Now().Unix()
	t.Status = status
	return &t
}

func (task *IndexTask) compare(other *IndexTask) int {
	if c := strings.Compare(task.BaseID, other.BaseID); c != 0 {
		return c
	}
	if c := strings.Compare(task.TableID, other.TableID); c != 0 {
		return c
	}
	for i := 0; i < len(task.ColumnNames) && i < len(other.ColumnNames); i++ {
		if c := strings.Compare(task.ColumnNames[i], other.ColumnNames[i]); c != 0 {
			return c
		}
	}
	if len(task.ColumnNames) < len(other.ColumnNames) {
		return -1
	}
	if len(task.ColumnNames) > len(other.ColumnNames) {
		return +1
	}
	return 0
}

type IndexBuilder struct {
	mutex sync.Mutex
	tasks map[string]*IndexTask
}

func NewIndexBuilder() *IndexBuilder {
	builder := new(IndexBuilder)
	builder.tasks = make(map[string]*IndexTask)
	return builder
}

func (builder *IndexBuilder) Check(obj worker_pool.Task) error {
	task, ok := obj.(*IndexTask)
	if !ok {
		return fmt.Errorf("failed to check CreateIndexTask: wrong task type (%T)", obj)
	}

	builder.mutex.Lock()
	defer builder.mutex.Unlock()

	for _, t := range builder.tasks {
		if t.Status == IndexTaskSuccess || t.Status == IndexTaskFailure {
			continue
		}
		if task.Name != "" && t.BaseID == task.BaseID && t.Name == task.Name {
			return bm.ErrIndexNameDuplicated
		}
		if t.compare(task) != 0 {
			continue
		}
		return ErrTaskAlreadyRunning
	}

	builder.tasks[task.ID] = task

	return nil
}

func (builder *IndexBuilder) Handle(ctx context.Context, obj worker_pool.Task) error {
	task, ok := obj.(*IndexTask)
	if !ok {
		return fmt.Errorf("failed to check CreateIndexTask: wrong task type (%T)", obj)
	}

	builder.mutex.Lock()
	builder.tasks[task.ID] = task.update(IndexTaskRunning)
	builder.mutex.Unlock()

	err := builder.buildIndex(ctx, task)

	builder.mutex.Lock()
	if err != nil {
		builder.tasks[task.ID] = task.update(IndexTaskFailure)
	} else {
		builder.tasks[task.ID] = task.update(IndexTaskSuccess)
	}
	builder.mutex.Unlock()

	if err != nil {
		return fmt.Errorf("failed to build index %v on table %s for base %s: %w", task.ColumnNames, task.TableID, task.BaseID, err)
	}

	log.Debugf("success to build index %v on table %s for base %s", task.ColumnNames, task.TableID, task.BaseID)
	return nil
}

func (builder *IndexBuilder) buildIndex(ctx context.Context, task *IndexTask) error {
	kvBase, err := bm.GetBase(task.BaseID, false)
	if err != nil {
		return fmt.Errorf("failed to get kv base %s: %w", task.BaseID, err)
	}
	defer kvBase.Close()

	table, err := kvBase.GetTableByID(task.TableID, false, nil)
	if err != nil {
		return fmt.Errorf("failed to get table %s from kv base %s: %w", task.TableID, task.BaseID, err)
	}
	err = table.CreateIndexWithName(ctx, task.Unique, task.ColumnNames, task.Name)
	if err != nil {
		return fmt.Errorf("failed to create index: %w", err)
	}
	if kvBase.IsTemplate() {
		if err := metabase.UpdateTemplateVersion(ctx, kvBase.ID, kvBase.TemplateVersion()); err != nil {
			return fmt.Errorf("failed to update template version metadata: %w", err)
		}
		go ScheduleTemplateUpgradeWithVersion(kvBase.ID, kvBase.TemplateVersion())
	}

	return nil
}

// vacuum removes the old tasks from the index builder periodically.
func (builder *IndexBuilder) vacuum(closer *z.Closer) {
	defer closer.Done()

	ticker := time.NewTicker(5 * time.Minute)

	for {
		select {
		case <-ticker.C:
		case <-closer.HasBeenClosed():
			return
		}

		now := time.Now()
		builder.mutex.Lock()
		for id, task := range builder.tasks {
			if task.Status != IndexTaskSuccess && task.Status != IndexTaskFailure {
				continue
			}
			if now.Sub(time.Unix(task.UpdatedAt, 0)) < time.Hour {
				continue
			}
			delete(builder.tasks, id)
		}
		builder.mutex.Unlock()
	}
}
