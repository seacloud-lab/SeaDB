package main

import (
	"fmt"
	"runtime/debug"
	"time"

	"github.com/dgraph-io/ristretto/z"
	"github.com/seafileltd/dtable-db/cluster/datagroup/partition"
	"github.com/seafileltd/dtable-db/cluster/replica"
	"github.com/seafileltd/dtable-db/cmd/dtable-db/option"
	"github.com/seafileltd/dtable-db/storage/basemanager"
	"github.com/seafileltd/dtable-db/utils"
	log "github.com/sirupsen/logrus"
)

var (
	backgroundCleanupDataCloser *z.Closer = z.NewCloser(1)
)

func StartCleanupData() {
	go cleanupData()
}

func ShutDownCleanupData() {
	backgroundCleanupDataCloser.SignalAndWait()
}

func cleanupData() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background cleanup goroutine crashed: %v\n%s", err, debug.Stack())
		}
		backgroundCleanupDataCloser.Done()
	}()

	t, err := time.Parse("15:04", option.Storage.StorageCleanupTime)
	if err != nil {
		log.Errorf("failed to delete data: %s", err)
		return
	}
	for {
		triggerTime := utils.CalculateNextTriggerDuration(t)
		timer := time.NewTimer(triggerTime)
		select {
		case <-backgroundCleanupDataCloser.HasBeenClosed():
			return
		case <-timer.C:
			execCleanupData()
		}
	}
}

func execCleanupData() {
	if !replica.AmLeader() {
		return
	}

	baseIds, err := basemanager.GetBaseList()
	if err != nil {
		log.Errorf("failed to get base list id list: %s", err)
		return
	}
	if len(baseIds) == 0 {
		return
	}

	for _, id := range baseIds {
		if !partition.CheckBaseAssigned(id) {
			continue
		}
		err = cleanupBase(id)
		if err != nil {
			log.Errorf("failed to cleanup base: %s, %s", id, err)
		}
	}
}

func cleanupBase(id string) error {
	wg, err := partition.CheckPartitionLock(id)
	if err != nil {
		return fmt.Errorf("failed to check partition lock: %w", err)
	} else if wg != nil {
		defer wg.Done()
	}

	base, err := basemanager.GetBase(id, false)
	if err != nil {
		return fmt.Errorf("failed to get kvBase id: %s, %w", id, err)
	}
	defer base.Close(true)

	err = basemanager.CleanupBase(base)
	if err != nil {
		return err
	}
	return nil
}
