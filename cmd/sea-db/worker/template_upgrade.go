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
	pageSize                   = 100
	templateUpgradeConcurrency = 3
)

type TemplateUpgradeTask struct {
	TemplateBaseID string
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

	// Serialize upgrades per template so concurrent workers do not reconcile the
	// same bound bases at the same time.
	if _, ok := w.tasks[upgradeTask.TemplateBaseID]; ok {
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

	var wg sync.WaitGroup
	sem := make(chan struct{}, templateUpgradeConcurrency)

	for {
		targetVersion, err := getTemplateVersion(upgradeTask.TemplateBaseID)
		if err != nil {
			return err
		}

		log.Debugf("upgrading bases for template %s version %d", upgradeTask.TemplateBaseID, targetVersion)

		offset := 0
		for {
			// Do not filter bindings by version here. In a cluster, the first page
			// may contain only bases assigned to other nodes; _pk pagination must
			// still advance so this node can reach its own bases.
			bases, err := metabase.GetTemplateBasesForUpgrade(ctx, upgradeTask.TemplateBaseID, offset, pageSize)
			if err != nil {
				return fmt.Errorf("failed to get bases for template upgrade %s: %v", upgradeTask.TemplateBaseID, err)
			}
			for _, baseID := range bases {
				if !cluster.BaseAssigned(baseID) {
					continue
				}

				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					wg.Wait()
					return ctx.Err()
				}

				wg.Add(1)
				go func(boundBaseID string) {
					defer func() {
						<-sem
						if err := recover(); err != nil {
							log.Errorf("bound base upgrade goroutine crashed: %v\n%s", err, debug.Stack())
						}
						wg.Done()
					}()

					err := upgradeOneBase(ctx, boundBaseID, upgradeTask.TemplateBaseID, targetVersion)
					if err != nil {
						log.Errorf("failed to upgrade base %s: %v", boundBaseID, err)
					}
				}(baseID)
			}

			wg.Wait()

			if len(bases) < pageSize {
				break
			}
			offset += pageSize
		}

		latestVersion, err := getTemplateVersion(upgradeTask.TemplateBaseID)
		if err != nil {
			return err
		}
		if latestVersion <= targetVersion {
			log.Debugf("finished upgrading bases for template %s", upgradeTask.TemplateBaseID)
			return nil
		}
	}
}

// getTemplateVersion reads the source-of-truth version from the template base.
// A running upgrade rechecks it after each pass to detect concurrent metadata changes.
func getTemplateVersion(templateBaseID string) (int64, error) {
	templateBase, err := bm.GetBase(templateBaseID, false)
	if err != nil {
		return 0, fmt.Errorf("failed to open template base %s: %w", templateBaseID, err)
	}
	defer templateBase.Close()

	if !templateBase.IsTemplate() {
		return 0, fmt.Errorf("base %s is not a template", templateBaseID)
	}
	return templateBase.TemplateVersion(), nil
}

func upgradeOneBase(ctx context.Context, baseID, templateBaseID string, targetVersion int64) error {
	base, err := bm.GetBase(baseID, false)
	if err != nil {
		if err == bm.ErrBaseNotExist {
			if err := metabase.RemoveBaseTemplateBinding(ctx, baseID); err != nil {
				return fmt.Errorf("failed to remove binding for missing base %s: %w", baseID, err)
			}
			log.Warnf("base %s not found, removed stale template binding", baseID)
			return nil
		}
		return fmt.Errorf("failed to open base %s: %w", baseID, err)
	}
	defer base.Close()

	if base.TemplateVersion() >= targetVersion {
		// The binding table can lag behind BaseInfo after an interrupted upgrade.
		// Repair it without rebuilding indexes that this base already applied.
		return metabase.UpdateBaseTemplateBindingVersion(ctx, baseID, base.TemplateVersion())
	}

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

func enqueueTemplateUpgrade(templateBaseID string) {
	task := &TemplateUpgradeTask{
		TemplateBaseID: templateBaseID,
	}
	err := TemplateUpgradePool.Enqueue(task)
	if err != nil && !errors.Is(err, ErrTaskAlreadyRunning) {
		log.Errorf("failed to enqueue template upgrade task for %s: %v", templateBaseID, err)
	}
}

func ScheduleTemplateUpgrade(templateBaseID string) {
	enqueueTemplateUpgrade(templateBaseID)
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
			enqueueTemplateUpgrade(template.ID)
		}

		if len(templates) < pageSize {
			break
		}
		offset += pageSize
	}
}
