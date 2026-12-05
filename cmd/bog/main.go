package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"bog/internal/httpapi"
	"bog/internal/ingest"
)

type config struct {
	dir, additionalDir, addr           string
	projectConfig                      string
	archiveURL                         string
	backupInterval                     time.Duration
	maxResponseBytes, queryConcurrency int
	queryWorkBudget                    uint64
	checkStorage                       bool
	storageCheckJSON                   bool
	startupErrorJSON                   bool
	upgrade                            upgradeFlags
	follow                             *followFlags
	followJournal                      bool
	journalFile                        string
	eventProjector                     *ingest.EventProjector
	ocsfDisabled                       bool
	bulkHeapLimit                      int64
}

const defaultRetainedQueryWork = 1 << 30

// Leave time for the process to exit and be reaped within four seconds.
const shutdownTimeout = 3 * time.Second

const (
	// Leave RSS headroom for mappings and allocations that outpace GC.
	defaultHeapLimit = 40 << 20
	bulkHeapLimit    = 64 << 20
)

func parseFlags(args []string, output io.Writer) (config, error) {
	var c config
	fs := flag.NewFlagSet("bog", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&c.projectConfig, "project-config", "", "private JSON account and project configuration")
	fs.StringVar(&c.dir, "data-dir", ".", "existing data directory")
	fs.StringVar(&c.archiveURL, "archive-url", "", "path-style HTTP(S) S3 bucket and prefix for sealed runs")
	fs.StringVar(&c.additionalDir, "additional-data-dir", "", "additional local data directory for new writes (empty on first registration)")
	fs.BoolVar(&c.checkStorage, "check-storage", false, "check Linux storage prerequisites and exit")
	c.upgrade.register(fs)
	fs.DurationVar(&c.backupInterval, "backup-interval", 0, "interval between verified shared backups (requires -project-config and -backup-dir)")
	registerFollowFlags(fs, &c.follow)
	fs.BoolVar(&c.followJournal, "follow-journal", false, "follow the local journal")
	fs.StringVar(&c.journalFile, "journal-file", "", "follow an explicit journal file")
	ocsf := fs.Bool("ocsf", true, "project OCSF events in standalone mode")
	mappings := fs.String("ocsf-mappings", "", "load local OCSF projection rules from this JSON file")
	storageCheckFormat := fs.String("storage-check-format", "text", "storage check output format (text or json)")
	startupErrorFormat := fs.String("startup-error-format", "text", "startup storage error format (text or json)")
	fs.StringVar(&c.addr, "addr", "127.0.0.1:8080", "HTTP listen address")
	fs.IntVar(&c.maxResponseBytes, "query-max-response-bytes", httpapi.DefaultQueryMaxResponseBytes, "maximum encoded NDJSON query response bytes")
	fs.IntVar(&c.queryConcurrency, "query-concurrency", httpapi.DefaultQueryConcurrency, "maximum concurrent GET /query requests (503 when full)")
	fs.Uint64Var(&c.queryWorkBudget, "query-work-budget", defaultRetainedQueryWork, "maximum work units per query, including scans, encoding, and response bytes (503 on exhaustion)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(output)
			fs.Usage()
		}
		return c, err
	}
	if err := validateBackupInterval(fs, c); err != nil {
		return c, err
	}
	if err := validateProjectFlags(fs, c.projectConfig, c.addr); err != nil {
		return c, err
	}
	if c.archiveURL != "" && (c.projectConfig != "" || c.additionalDir != "" || c.checkStorage || c.upgrade.exportStopped) {
		return c, errors.New("archive-url requires standalone serving with one data directory")
	}
	if c.upgrade.receipt != "" && c.projectConfig == "" {
		return c, errors.New("upgrade-receipt requires -project-config")
	}
	if c.journalFile != "" && !c.followJournal {
		return c, errors.New("journal-file requires follow-journal")
	}
	if fs.NArg() != 0 {
		fs.SetOutput(output)
		fs.Usage()
		return c, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if err := c.upgrade.validate(fs, c.checkStorage); err != nil {
		return c, err
	}
	switch *storageCheckFormat {
	case "text":
	case "json":
		c.storageCheckJSON = true
	default:
		return c, fmt.Errorf("invalid storage-check-format %q (want text or json)", *storageCheckFormat)
	}
	switch *startupErrorFormat {
	case "text":
	case "json":
		c.startupErrorJSON = true
	default:
		return c, fmt.Errorf("invalid startup-error-format %q (want text or json)", *startupErrorFormat)
	}
	if c.maxResponseBytes <= 0 {
		return c, errors.New("query-max-response-bytes must be positive")
	}
	if c.queryConcurrency <= 0 {
		return c, errors.New("query-concurrency must be positive")
	}
	if c.queryWorkBudget == 0 {
		return c, errors.New("query-work-budget must be positive")
	}
	c.ocsfDisabled = !*ocsf
	if c.ocsfDisabled && (c.projectConfig != "" || *mappings != "") {
		return c, errors.New("-ocsf=false requires standalone mode without -ocsf-mappings")
	}
	if *mappings != "" {
		var err error
		c.eventProjector, err = loadOCSFMappings(*mappings)
		if err != nil {
			return c, fmt.Errorf("ocsf-mappings %q: %w", *mappings, err)
		}
	}
	return c, nil
}

func run(c config) (result error) {
	if c.checkStorage {
		return runStorageCheck(os.Stdout, c.dir, c.storageCheckJSON)
	}
	process, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	if c.projectConfig != "" {
		return serveProjectsWithProjectors(process, c, loadProjectProjectors)
	}
	if c.upgrade.exportStopped {
		return exportStoppedWithVolumes(process, c.dir, c.additionalDir, os.Stdout)
	}
	var verified uint64
	var verify func(*retained) error
	if reference := c.upgrade.reference; reference != "" {
		verify = func(s *retained) error {
			var err error
			verified, err = verifyRecovered(process, s, reference)
			return err
		}
	}
	storage, err := openServingStorage(process, c, verify)
	if err != nil {
		var startup *startupStorageError
		if errors.As(err, &startup) {
			return err
		}
		return &startupStorageError{dir: c.dir, err: err}
	}
	return serveStorage(process, c, storage, verify != nil, verified)
}

func serveStorage(process context.Context, c config, storage *servingStorage, verifiedUpgrade bool, verified uint64) (result error) {
	closeStartup := func(cause error) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return errors.Join(cause, storage.close(ctx))
	}
	probe, err := storage.active.root.Open(".")
	if err != nil {
		return closeStartup(fmt.Errorf("open readiness directory: %w", err))
	}
	ownerInfo, ownerErr := storage.active.dir.Stat()
	probeInfo, probeErr := probe.Stat()
	if err := errors.Join(ownerErr, probeErr); err != nil {
		return closeStartup(errors.Join(fmt.Errorf("stat readiness directory: %w", err), probe.Close()))
	}
	if !os.SameFile(ownerInfo, probeInfo) {
		return closeStartup(errors.Join(errors.New("readiness directory differs from WAL directory"), probe.Close()))
	}

	followers, err := storage.prepareFollowers(c)
	if err != nil {
		return closeStartup(errors.Join(err, probe.Close()))
	}
	defer func() { result = errors.Join(result, followers.workerError(), followers.close()) }()

	if err := process.Err(); err != nil {
		return closeStartup(errors.Join(err, probe.Close()))
	}
	if verifiedUpgrade {
		if err := writeUpgradeResult(os.Stdout, verified); err != nil {
			return closeStartup(errors.Join(err, probe.Close()))
		}
	}
	listener, err := listenHTTP(c.addr)
	if err != nil {
		return closeStartup(errors.Join(err, probe.Close()))
	}
	capacity := capacityEnabled(listener)
	background, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	var patternSource servingSearchSource
	var waitPatterns func(context.Context) error
	if storage.active.policy.archive != nil {
		patterns := newArchivePatternRuntime(background, storage.source)
		patternSource, waitPatterns = patterns, patterns.learner.Wait
	} else {
		patterns := startPatterns(background, storage.source, nil)
		patternSource, waitPatterns = patterns, patterns.learner.Wait
	}
	handler, api := newStorageHandlerForSource(background, c, storage, patternSource, probe, capacity, fileFollowErrorsSnapshot(followers))
	if !capacity && storage.original == nil {
		storage.active.bulkHeapLimit = c.bulkHeapLimit
	}
	storage.startMaintenance(capacity)
	followers.start()
	var originalFatal <-chan error
	if storage.original != nil {
		originalFatal = storage.original.fatal
	}
	return serveHTTP(process, listener, newHTTPServer(handler), httpLifecycle{
		fatal: storage.active.fatal, secondFatal: originalFatal, workerFailed: followers.failed,
		stop: func() {
			followers.stop()
			storage.stopMaintenance()
			// Stop long-lived tails and readiness probes before draining HTTP.
			stopBackground()
		},
		wait: followers.wait,
		close: func(ctx context.Context) error {
			apiErr := errors.Join(waitPatterns(ctx), api.Close(ctx))
			probeErr := probe.Close()
			if apiErr != nil || ctx.Err() != nil {
				return errors.Join(apiErr, probeErr, ctx.Err())
			}
			return errors.Join(probeErr, storage.close(ctx))
		},
		drainFailed: probe.Close,
	})
}

func main() {
	args := os.Args[1:]
	if len(args) > 0 {
		switch args[0] {
		case "backup", "verify-backup", "restore-backup", "prepare-upgrade":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			var code int
			var err error
			if args[0] == "prepare-upgrade" {
				code, err = runPrepareUpgrade(ctx, args[1:], os.Stdout, os.Stderr)
			} else {
				code, err = runBackupCommand(ctx, args[0], args[1:], os.Stdout, os.Stderr)
			}
			stop()
			if err != nil {
				log.Printf("%s: %v", args[0], err)
			}
			os.Exit(code)
		}
	}
	c, err := parseFlags(args, os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Print(err)
		os.Exit(2)
	}
	// Keep an operator-supplied lower target, including during bulk ingest.
	if limit := debug.SetMemoryLimit(-1); limit > defaultHeapLimit {
		c.bulkHeapLimit = min(limit, bulkHeapLimit)
		debug.SetMemoryLimit(defaultHeapLimit)
	}
	err = run(c)
	if err != nil {
		if reportErr := reportRunError(os.Stderr, err, c.startupErrorJSON); reportErr != nil {
			log.Printf("report Bog error: %v", reportErr)
		}
		os.Exit(1)
	}
}
