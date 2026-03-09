package logger

import (
	"fmt"
	"os"

	"github.com/seafileltd/sea-db/cmd/cluster-manager/config"
	"github.com/seafileltd/sea-db/utils"

	log "github.com/sirupsen/logrus"
)

var (
	AccessLog = log.New()
)

func Init() {
	AccessLog.SetFormatter(utils.NewLogFormatter("cluster-manager-access", utils.AccessLog))
	log.SetFormatter(utils.NewLogFormatter("cluster-manager", utils.MainLog))

	level, err := log.ParseLevel(config.Env.LogLevel)
	if err != nil {
		level = log.InfoLevel
	}
	log.SetLevel(level)
}

func Open() error {
	if config.Env.LogDir == "" {
		return nil
	}

	var err error
	err = os.MkdirAll(config.Env.LogDir, 0777)
	if err != nil {
		return fmt.Errorf("failed to create log dir: %w", err)
	}
	err = utils.SetupMainLogOutput(log.StandardLogger(), config.Env.LogDir, "cluster-manager.log")
	if err != nil {
		return fmt.Errorf("failed to setup log output: %w", err)
	}
	err = utils.SetupLogOutput(AccessLog, config.Env.LogDir, "cluster-manager-access.log")
	if err != nil {
		return fmt.Errorf("failed to setup log output: %w", err)
	}
	return nil
}

func Start() error {
	go utils.WaitLogRotateSignal(func() {
		if err := Open(); err != nil {
			log.Error(err)
		}
	})
	return nil
}
