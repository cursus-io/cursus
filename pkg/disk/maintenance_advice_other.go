//go:build !linux

package disk

import "os"

const maintenanceCacheAdviceEnabled = false

func adviseMaintenanceRead(*os.File)                  {}
func adviseMaintenanceRelease(*os.File, int64, int64) {}
