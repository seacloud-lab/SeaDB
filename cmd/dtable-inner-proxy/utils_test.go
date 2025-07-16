package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"

	"gopkg.in/ini.v1"
)

func TestHumanConfig(t *testing.T) {
	f, _ := ini.Load(&bytes.Buffer{})
	general, _ := f.NewSection("general")
	general.NewKey("slow_query_threshold", "1s")
	processHumanConfig(f)

	assert.Equal(t, int64(1000), conf.General.SlowQueryThreshold)

	general, _ = f.NewSection("general")
	general.NewKey("slow_query_threshold", "100ms")
	processHumanConfig(f)

	assert.Equal(t, int64(100), conf.General.SlowQueryThreshold)

	general, _ = f.NewSection("general")
	general.NewKey("slow_query_threshold", "1m")
	processHumanConfig(f)

	assert.Equal(t, int64(60*1000), conf.General.SlowQueryThreshold)

	general, _ = f.NewSection("general")
	general.NewKey("slow_query_threshold", "1500")
	processHumanConfig(f)

	assert.Equal(t, int64(1500), conf.General.SlowQueryThreshold)

	// default
	conf.General.SlowQueryThreshold = 1000
	general, _ = f.NewSection("general")
	general.NewKey("slow_query_threshold", "xxxx")
	processHumanConfig(f)

	assert.Equal(t, int64(1000), conf.General.SlowQueryThreshold)
}
