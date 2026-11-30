package main

import (
	"context"
	"net"
	"net/http"
	"os"

	"bog/internal/httpapi"
	"bog/internal/readiness"
)

func capacityEnabled(listener net.Listener) bool {
	addr, ok := listener.Addr().(*net.TCPAddr)
	return os.Getenv("BOG_CAPACITY_CONTROL") == "1" && ok && addr.IP.To4() != nil && addr.IP.IsLoopback()
}

func newReadyHandler(ctx context.Context, c config, s *retained, probe *os.File, capacity bool) (http.Handler, *httpapi.API) {
	var api *httpapi.API
	mux := http.NewServeMux()
	var search searchHistogram
	// Readiness observes the retained appender's WAL outcome and index state.
	handler := readiness.NewHandlerForDirectory(ctx, probe, s, func(appender readiness.Appender) http.Handler {
		api = httpapi.NewWithPageSourceAndQueryResources(s, appender, c.maxResponseBytes, c.queryConcurrency, c.queryWorkBudget,
			httpapi.QueryResourceLimits{ResponseBytes: 32 << 20, ScanBytes: aggregateScanBytes, Captures: 64}, search.observe)
		return mux
	})
	status := newBrowserStatusProvider(ctx, handler.Snapshot, func(ctx context.Context) (uint64, error) {
		return dataDirectoryAllocation(ctx, probe)
	}, processRSS, s.checkpointStatus)
	browser := httpapi.NewBrowserHandler(status)
	mux.Handle("/{$}", browser)
	mux.Handle("/statusz", browser)
	mux.HandleFunc("/metrics", metricsHandler(handler.Snapshot, processRSS, &search))
	mux.Handle("/tail", liveHandler(ctx, s.wal))
	mux.HandleFunc("GET /checkpointz", s.checkpointStatusHandler)
	if capacity {
		mux.HandleFunc("/_capacity/compaction", s.compactionHandler(api))
	}
	mux.Handle("/", api)
	return handler, api
}
