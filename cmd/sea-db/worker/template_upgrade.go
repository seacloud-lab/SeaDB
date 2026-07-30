package worker

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/cluster"
	"github.com/seafileltd/sea-db/cmd/sea-db/metabase"
	"github.com/seafileltd/sea-db/cmd/sea-db/worker/worker_pool"
	bm "github.com/seafileltd/sea-db/storage/basemanager"

	"github.com/dgraph-io/ristretto/z"
	log "github.com/sirupsen/logrus"
)

var (
	templateUpgradeWorker = newTemplateUpgradeWorker()
)

const (
	pageSize = 100
)

type TemplateUpgradeTask struct {
	TemplateBaseID  string
	TemplateVersion int64
}

type TemplateUpgradeWorker struct {
	*z.Closer

	mutex sync.Mutex
	tasks map[string]*TemplateUpgradeTask
}

func newTemplateUpgradeWorker() *TemplateUpgradeWorker {
	w := new(TemplateUpgradeWorker)
	w.Closer = z.NewCloser(0)
	w.tasks = make(map[string]*TemplateUpgradeTask)
	return w
}

func (w *TemplateUpgradeWorker) check(task worker_pool.Task) error {
	upgradeTask, ok := task.(*TemplateUpgradeTask)
	if !ok {
		return fmt.Errorf("wrong task type: %T", task)
	}

	w.mutex.Lock()
	defer w.mutex.Unlock()

	existing, ok := w.tasks[upgradeTask.TemplateBaseID]
	if ok {
		if existing.TemplateVersion < upgradeTask.TemplateVersion {
			existing.TemplateVersion = upgradeTask.TemplateVersion
		}
		return ErrTaskAlreadyRunning
	}
	w.tasks[upgradeTask.TemplateBaseID] = upgradeTask
	return nil
}

func (w *TemplateUpgradeWorker) handle(ctx context.Context, task worker_pool.Task) error {
	upgradeTask, ok := task.(*TemplateUpgradeTask)
	if !ok {
		return fmt.Errorf("wrong task type: %T", task)
	}

	defer func() {
		w.mutex.Lock()
		delete(w.tasks, upgradeTask.TemplateBaseID)
		w.mutex.Unlock()
	}()

	for {
		targetVersion, err := w.getTargetVersion(upgradeTask.TemplateBaseID)
		if err != nil {
			return err
		}

		log.Debugf("upgrading bases for template %s version %d", upgradeTask.TemplateBaseID, targetVersion)

		offset := 0
		for {
			bases, err := metabase.GetTemplateBasesForUpgrade(ctx, upgradeTask.TemplateBaseID, targetVersion, offset, pageSize)
			if err != nil {
				return fmt.Errorf("failed to get bases for template upgrade %s: %v", upgradeTask.TemplateBaseID, err)
			}

			for _, baseID := range bases {
				if !cluster.BaseAssigned(baseID) {
					continue
				}

				err := upgradeOneBase(ctx, baseID, upgradeTask.TemplateBaseID)
				if err != nil {
					log.Errorf("failed to upgrade base %s: %v", baseID, err)
				}
			}

			if len(bases) < pageSize {
				break
			}
			offset += pageSize
		}

		w.mutex.Lock()
		latestVersion := w.tasks[upgradeTask.TemplateBaseID].TemplateVersion
		w.mutex.Unlock()

		if latestVersion <= targetVersion {
			log.Debugf("finished upgrading bases for template %s", upgradeTask.TemplateBaseID)
			return nil
		}
	}
}

func (w *TemplateUpgradeWorker) getTargetVersion(templateBaseID string) (int64, error) {
	w.mutex.Lock()
	task := w.tasks[templateBaseID]
	w.mutex.Unlock()
	if task == nil {
		return 0, fmt.Errorf("template upgrade task %s not found", templateBaseID)
	}
	return task.TemplateVersion, nil
}

func upgradeOneBase(ctx context.Context, baseID, templateBaseID string) error {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		if err == bm.ErrBaseNotExist {
			log.Warnf("base %s not found, skipping upgrade", baseID)
			return nil
		}
		return fmt.Errorf("failed to open base %s: %w", baseID, err)
	}
	defer base.Close()

	version, err := base.UpgradeBaseFromTemplate(ctx)
	if err != nil {
		return fmt.Errorf("failed to upgrade base %s from template: %w", baseID, err)
	}

	err = metabase.UpdateBaseTemplateBindingVersion(ctx, baseID, version)
	if err != nil {
		return fmt.Errorf("failed to update template version for base %s: %w", baseID, err)
	}

	log.Debugf("upgraded base %s to template %s version %d", baseID, templateBaseID, version)
	return nil
}

func enqueueTemplateUpgrade(templateBaseID string, templateVersion int64) {
	task := &TemplateUpgradeTask{
		TemplateBaseID:  templateBaseID,
		TemplateVersion: templateVersion,
	}
	err := TemplateUpgradePool.Enqueue(task)
	if err != nil && !errors.Is(err, ErrTaskAlreadyRunning) {
		log.Errorf("failed to enqueue template upgrade task for %s: %v", templateBaseID, err)
	}
}

func scheduleTemplateUpgrade(templateBaseID string) {
	info, err := metabase.GetTemplateByBaseID(context.Background(), templateBaseID)
	if err != nil {
		log.Errorf("failed to get template base %s: %v", templateBaseID, err)
		return
	}

	ScheduleTemplateUpgradeWithVersion(templateBaseID, info.Version)
}

// ScheduleTemplateUpgradeWithVersion enqueues an upgrade task for one template version snapshot.
// templateBaseID identifies the template, and templateVersion is the version that bound bases should catch up to.
func ScheduleTemplateUpgradeWithVersion(templateBaseID string, templateVersion int64) {
	enqueueTemplateUpgrade(templateBaseID, templateVersion)
}

func StartTemplateUpgradeRecovery() {
	templateUpgradeWorker.AddRunning(1)
	go recoveryLoop()
}

func StopTemplateUpgradeRecovery() {
	templateUpgradeWorker.SignalAndWait()
}

func recoveryLoop() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("template upgrade recovery goroutine crashed: %v\n%s", err, debug.Stack())
		}
		templateUpgradeWorker.Done()
	}()

	runRecovery()

	ticker := time.NewTicker(24 * time.Hour)
	for {
		select {
		case <-ticker.C:
			runRecovery()
		case <-templateUpgradeWorker.HasBeenClosed():
			return
		}
	}
}

// runRecovery scans all templates and reschedules upgrade work for any lagging bound bases.
// It is used on startup and by the periodic recovery loop to resume interrupted upgrades.
func runRecovery() {
	ctx := context.Background()

	offset := 0
	for {
		templates, err := metabase.GetAllTemplates(ctx, offset, pageSize)
		if err != nil {
			log.Errorf("failed to get templates for recovery: %v", err)
			return
		}

		for _, template := range templates {
			scheduleTemplateUpgrade(template.ID)
		}

		if len(templates) < pageSize {
			break
		}
		offset += pageSize
	}
}
