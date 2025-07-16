package utils

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
)

var (
	rssRE      = regexp.MustCompile(`RssAnon:\s+(\d+) kB`)
	memtotalRE = regexp.MustCompile(`MemTotal:\s+(\d+) kB`)
)

type MemStats struct {
	// RSS is the RSS memory usage (in kB) of current process.
	RSS int
	// MemTotal is the total memory (in kB) of system.
	MemTotal int
}

func ReadMemoryStats() (*MemStats, error) {
	var stats MemStats

	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return nil, err
	}
	match := rssRE.FindStringSubmatch(string(data))
	if len(match) == 0 {
		return nil, fmt.Errorf("failed to find rss field")
	}
	stats.RSS, err = strconv.Atoi(match[1])
	if err != nil {
		return nil, err
	}

	data, err = os.ReadFile("/proc/meminfo")
	if err != nil {
		return nil, err
	}
	match = memtotalRE.FindStringSubmatch(string(data))
	if len(match) == 0 {
		return nil, fmt.Errorf("failed to find memtotal field")
	}
	stats.MemTotal, err = strconv.Atoi(match[1])
	if err != nil {
		return nil, err
	}

	return &stats, nil
}
