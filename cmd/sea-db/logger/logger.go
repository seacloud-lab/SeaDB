package logger

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db/option"
	"github.com/seafileltd/sea-db/cmd/sea-db/service"
	"github.com/seafileltd/sea-db/utils"

	log "github.com/sirupsen/logrus"
)

func Init() {
	log.SetFormatter(utils.NewLogFormatterWithStdout("sea-db", utils.MainLog, option.General.LogToStdout))

	level, err := log.ParseLevel(option.General.LogLevel)
	if err != nil {
		level = log.InfoLevel
	}
	log.SetLevel(level)
}

func Open() error {
	if option.General.LogDir == "" {
		return nil
	}

	var err error
	err = utils.SetupMainLogOutput(log.StandardLogger(), option.General.LogDir, "sea-db.log", option.General.LogToStdout)
	if err != nil {
		return fmt.Errorf("failed to setup log output: %w", err)
	}
	err = utils.SetupLogOutput(service.AccessLog, option.General.LogDir, "sea-db-access.log", option.General.LogToStdout)
	if err != nil {
		return fmt.Errorf("failed to setup log output: %w", err)
	}
	err = utils.SetupLogOutput(service.SlowLog, option.General.LogDir, "sea-db-slow.log", option.General.LogToStdout)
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
	autoDumpHeapProfiles()
	return nil
}

func autoDumpHeapProfiles() {
	if !option.Profile.EnableProfiling {
		return
	}
	if !option.Profile.EnableAutoHeapProfiling {
		return
	}

	// We collect memory stats from the proc filesystem, thus we make checks
	// here.
	_, err := os.ReadDir("/proc")
	if os.IsNotExist(err) {
		return
	}

	go backgroundHeapProfileDumper()
}

func backgroundHeapProfileDumper() {
	defer func() {
		if err := recover(); err != nil {
			log.Errorf("background heap profile dumper crashed: %v\n%s", err, debug.Stack())
		}
	}()

	timer := time.NewTicker(time.Minute)
	defer timer.Stop()

	for {
		<-timer.C

		stats, err := utils.ReadMemoryStats()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to read memory stats: %v", err)
			return
		}

		if stats.RSS*100/stats.MemTotal < option.Profile.AutoHeapProfilingPressure {
			continue
		}

		req, err := http.NewRequest(http.MethodGet, "", nil)
		if err != nil {
			log.Errorf("background heap profile dumper: failed to create request: %v", err)
			return
		}
		rsp := httptest.NewRecorder()
		pprof.Handler("heap").ServeHTTP(rsp, req)
		if rsp.Code != http.StatusOK {
			log.Errorf("background heap profile dumper: failed to get heap profile: status %v", rsp.Code)
			return
		}

		file, err := createProfileFile()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to create file: %v", err)
			return
		}
		_, err = io.Copy(file, rsp.Body)
		if err != nil {
			log.Errorf("background heap profile dumper: failed to write file: %v", err)
			return
		}
		err = file.Close()
		if err != nil {
			log.Errorf("background heap profile dumper: failed to close file: %v", err)
			return
		}
	}
}

func createProfileFile() (*os.File, error) {
	dir := filepath.Join(option.General.LogDir, "profiles")
	err := os.MkdirAll(dir, 0777)
	if err != nil {
		return nil, fmt.Errorf("failed to create dir: %w", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read dir: %w", err)
	}
	var profiles []string
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "heap_profile") {
			continue
		}
		profiles = append(profiles, entry.Name())
	}

	// keep recent 60 profiles
	const maxProfiles int = 60
	if len(profiles) >= maxProfiles {
		sort.Slice(profiles, func(i, j int) bool {
			return profiles[i] < profiles[j]
		})
		for _, profile := range profiles[:len(profiles)-maxProfiles+1] {
			err = os.RemoveAll(filepath.Join(dir, profile))
			if err != nil {
				return nil, fmt.Errorf("failed to remove file: %w", err)
			}
		}
	}

	filename := time.Now().Format("heap_profile_2006_01_02_15_04_05.prof")
	file, err := os.Create(filepath.Join(dir, filename))
	if err != nil {
		return nil, fmt.Errorf("failed to create file: %w", err)
	}

	return file, nil
}
