package utils

import (
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"syscall"

	"strings"

	log "github.com/sirupsen/logrus"
)

const (
	timestampFormat = "[2006-01-02 15:04:05] "
)

var (
	logFiles = make(map[string]*os.File)
)

type LoggerType int

const (
	MainLog                   LoggerType = LoggerType(0)
	AccessLog                 LoggerType = LoggerType(1)
	DtableServerAccessLog     LoggerType = LoggerType(2)
	DtableServerSlowLog       LoggerType = LoggerType(3)
	DtableServerSocketLog     LoggerType = LoggerType(4)
	DtableServerSocketSlowLog LoggerType = LoggerType(5)
)

type LogFormatter struct {
	Component   string
	Type        LoggerType
	logToStdout bool
}

func NewLogFormatter(componentName string, logType LoggerType) *LogFormatter {

	return &LogFormatter{
		Component:   componentName,
		logToStdout: LogToStdout(),
		Type:        logType,
	}
}

func (l *LogFormatter) Format(entry *log.Entry) ([]byte, error) {
	if l.Type == DtableServerAccessLog || l.Type == DtableServerSlowLog ||
		l.Type == DtableServerSocketLog || l.Type == DtableServerSocketSlowLog {
		return l.formatAccessForDtableServer(entry)
	}
	lv := strings.ToUpper(entry.Level.String())
	if l.logToStdout {
		if l.Type == AccessLog {
			buf := make([]byte, 0, len(l.Component)+3+len(timestampFormat)+len(entry.Message)+1)
			buf = append(buf, '[')
			buf = append(buf, l.Component...)
			buf = append(buf, ']', ' ')
			buf = entry.Time.AppendFormat(buf, timestampFormat)
			buf = append(buf, entry.Message...)
			buf = append(buf, '\n')
			return buf, nil
		}
		buf := make([]byte, 0, len(l.Component)+3+len(timestampFormat)+len(lv)+3+len(entry.Message)+1)
		buf = append(buf, '[')
		buf = append(buf, l.Component...)
		buf = append(buf, ']', ' ')
		buf = entry.Time.AppendFormat(buf, timestampFormat)
		buf = append(buf, '[')
		buf = append(buf, lv...)
		buf = append(buf, ']', ' ')
		buf = append(buf, entry.Message...)
		buf = append(buf, '\n')
		return buf, nil
	}
	if l.Type == AccessLog {
		buf := make([]byte, 0, len(timestampFormat)+len(entry.Message)+1)
		buf = entry.Time.AppendFormat(buf, timestampFormat)
		buf = append(buf, entry.Message...)
		buf = append(buf, '\n')
		return buf, nil

	}
	buf := make([]byte, 0, len(timestampFormat)+len(lv)+3+len(entry.Message)+1)
	buf = entry.Time.AppendFormat(buf, timestampFormat)
	buf = append(buf, '[')
	buf = append(buf, lv...)
	buf = append(buf, ']', ' ')
	buf = append(buf, entry.Message...)
	buf = append(buf, '\n')
	return buf, nil
}

func (l *LogFormatter) formatAccessForDtableServer(entry *log.Entry) ([]byte, error) {
	var prefix string
	if l.Type == DtableServerSlowLog || l.Type == DtableServerSocketSlowLog {
		prefix = "slowRequestTime - "
	} else {
		prefix = "requestTime - "
	}
	if l.logToStdout {
		buf := make([]byte, 0, len(prefix)+len(timestampFormat)+len(entry.Message)+1)
		buf = append(buf, '[')
		buf = append(buf, l.Component...)
		buf = append(buf, ']', ' ')
		buf = entry.Time.AppendFormat(buf, timestampFormat)
		buf = append(buf, prefix...)
		buf = append(buf, entry.Message...)
		buf = append(buf, '\n')
		return buf, nil
	}

	buf := make([]byte, 0, len(prefix)+len(timestampFormat)+len(entry.Message)+1)
	buf = entry.Time.AppendFormat(buf, timestampFormat)
	buf = append(buf, prefix...)
	buf = append(buf, entry.Message...)
	buf = append(buf, '\n')

	return buf, nil
}

func LogToStdout() bool {
	val := os.Getenv("SEATABLE_LOG_TO_STDOUT")
	if val == "" {
		return false
	}
	enable, err := strconv.ParseBool(val)
	if err != nil {
		return false
	}
	return enable
}

// SetupMainLogOutput
// setup main log with env config, it will dup stdErr to file
func SetupMainLogOutput(logger *log.Logger, logDir, name string) error {
	if LogToStdout() {
		logger.SetOutput(os.Stdout)
		return nil
	}
	name = filepath.Join(logDir, name)
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0666)
	if err != nil {
		return fmt.Errorf("failed to open %s: %w", name, err)
	}
	logger.SetOutput(file)
	err = Dup(int(file.Fd()), int(os.Stderr.Fd()))
	if err != nil {
		return fmt.Errorf("failed to dup stderr: %w", err)
	}
	if logFiles[name] != nil {
		logFiles[name].Close()
	}
	logFiles[name] = file

	return nil
}

// SetupLogOutput
// setup other log with env config.
func SetupLogOutput(logger *log.Logger, logDir, name string) error {
	if LogToStdout() {
		logger.SetOutput(os.Stdout)
		return nil
	}
	name = filepath.Join(logDir, name)
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0666)
	if err != nil {
		return fmt.Errorf("failed to open %s: %w", name, err)
	}
	logger.SetOutput(file)

	if logFiles[name] != nil {
		logFiles[name].Close()
	}
	logFiles[name] = file

	return nil
}

func WaitLogRotateSignal(f func()) {
	defer func() {
		if err := recover(); err != nil {
			log.Printf("wait log rotate signal goroutine crashed: %v\n%s", err, debug.Stack())
		}
	}()

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR1)

	for {
		<-ch
		f()
	}
}
