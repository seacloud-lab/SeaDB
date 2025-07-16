package main

import (
	"fmt"
	log "github.com/sirupsen/logrus"
	"os"
	"path/filepath"
)

var (
	logFiles = make(map[string]*os.File)
)

func redirectLogOutput(logger *log.Logger, name string, logLevel string) error {
	name = filepath.Join(config.General.LogDir, name)
	err := os.MkdirAll(config.General.LogDir, os.ModePerm)
	if err != nil {
		return err
	}

	file, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0666)
	if err != nil {
		if os.IsNotExist(err) {
			file, err = os.Create(name)
		}
	}
	if err != nil {
		return fmt.Errorf("failed to open %s: %w", name, err)
	}
	logger.SetOutput(file)
	level, err := log.ParseLevel(logLevel)
	if err != nil {
		return fmt.Errorf("failed to set log level: %w", err)
	}
	logger.SetLevel(level)
	if logFiles[name] != nil {
		_ = logFiles[name].Close()
	}
	logFiles[name] = file

	return nil
}
