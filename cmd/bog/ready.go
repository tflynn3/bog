package main

import (
	"context"
	"net"
	"net/http"
	"os"

	"bog/internal/backup"
	"bog/internal/httpapi"
	"bog/internal/readiness"
)

const (
	standaloneIngestRequests = 32
	// Fit all 32 writers at the 256 KiB pool size, including decode
	// reservations. Larger batches share the same aggregate ceiling.
	standaloneIngestBytes = 96 << 20
)

func capacityEnabled(listener net.Listener) bool {
	addr, ok := listener.Addr().(*net.TCPAddr)
	return os.Getenv("BOG_CAPACITY_CONTROL") == "1" && ok && addr.IP.To4() != nil && addr.IP.IsLoopback()
}

func newReadyHandler(ctx context.Context, c config, s *retained, probe *os.File, capacity bool) (http.Handler, *httpapi.API) {
	return newStorageHandler(ctx, c, &servingStorage{active: s, source: s}, probe, capacity)
}

func newStorageHandler(ctx context.Context, c config, storage *servingStorage, probe *os.File, capacity bool) (http.Handler, *httpapi.API) {
	return newStorageHandlerWithFileFollowStatus(ctx, c, storage, probe, capacity, nil)
}

func newStorageHandlerWithFileFollowStatus(ctx context.Context, c config, storage *servingStorage, probe *os.File, capacity bool, fileFollowErrors func() []httpapi.FileFollowError) (http.Handler, *httpapi.API) {
	return newStorageHandlerForSource(ctx, c, storage, storage.source, probe, capacity, fileFollowErrors)
}

func newStorageHandlerForSource(ctx context.Context, c config, storage *servingStorage, source servingSearchSource, probe *os.File, capacity bool, fileFollowErrors func() []httpapi.FileFollowError) (http.Handler, *httpapi.API) {
	s := storage.active
	var api *httpapi.API
	mux := http.NewServeMux()
	// Readiness observes the retained appender's WAL outcome and index state.
	// The serving wrapper supplies the paired or single-owner query captures.
	handler := readiness.NewHandlerForDirectory(ctx, probe, s, func(appender readiness.Appender) http.Handler {
		api = httpapi.NewWithPageSourceAndQueryResources(source, appender, c.maxResponseBytes, c.queryConcurrency, c.queryWorkBudget,
			httpapi.QueryResourceLimits{ResponseBytes: 32 << 20, ScanBytes: aggregateScanBytes, Captures: 64})
		api.ConfigureStandaloneIngest(httpapi.StandaloneIngestLimits{Requests: standaloneIngestRequests, Bytes: standaloneIngestBytes})
		return mux
	})
	snapshot := func() (readiness.Snapshot, error) {
		current, err := handler.Snapshot()
		if storage.original != nil && !storage.original.EventIndexReady() {
			current.EventIndexRecovering = true
		}
		return current, err
	}
	status := browserStatusProvider(ctx, snapshot, func(ctx context.Context) (uint64, error) {
		return storage.allocatedBytes(ctx, probe)
	}, processRSS, s.checkpointStatus, storage.activePath)
	if s.policy.ocsfDisabled {
		provide := status
		status = func(ctx context.Context) (httpapi.BrowserStatus, error) {
			snapshot, err := provide(ctx)
			snapshot.Database.EventSearchStatus = httpapi.EventSearchDisabled
			return snapshot, err
		}
	}
	mux.Handle("/{$}", api.BrowserHandler(status))
	mux.Handle("/statusz", httpapi.NewDatabaseStatusHandler(status, fileFollowErrors))
	mux.HandleFunc("/metrics", api.MetricsHandler(metricsGaugeProvider(handler.Snapshot, processRSS)))
	mux.Handle("/tail", retainedLiveHandler(ctx, s))
	mux.HandleFunc("GET /checkpointz", s.checkpointStatusHandler)
	if s.policy.archive != nil {
		mux.HandleFunc("/archive/offload", func(w http.ResponseWriter, r *http.Request) {
			s.archiveOffloadHandler(ctx, w, r)
		})
	}
	if c.upgrade.backupDir != "" {
		export := s.exportBackup
		if storage.original != nil {
			export = func(context.Context, string) (backup.Receipt, error) {
				return backup.Receipt{}, &multiVolumeRefusal{operation: "live backup", path: storage.activePath}
			}
		}
		mux.HandleFunc("/backups", newBackupHandler(ctx, c.upgrade.backupDir, export))
	}
	if capacity {
		mux.HandleFunc("/_capacity/compaction", s.compactionHandler(api))
	}
	mux.Handle("/", api)
	return handler, api
}
