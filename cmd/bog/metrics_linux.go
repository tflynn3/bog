package main

import (
	"bog/internal/httpapi"
	"bog/internal/readiness"
)

func metricsGaugeProvider(snapshot func() (readiness.Snapshot, error), rss func() (uint64, error)) httpapi.MetricsGaugeProvider {
	return func() httpapi.MetricsGauges {
		current, fsErr := snapshot()
		gauges := httpapi.MetricsGauges{
			WriteReady: current.Ready, WriteDiskFull: current.DiskFull, MemoryBudgetBytes: standaloneResidentMemoryBudget,
		}
		if fsErr == nil {
			gauges.FilesystemAvailableBytes = current.AvailableBytes
		}
		if bytes, err := rss(); err == nil {
			gauges.ProcessResidentMemoryBytes = new(bytes)
		}
		return gauges
	}
}
