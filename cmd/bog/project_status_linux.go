package main

import (
	"context"
	"log"

	"bog/internal/httpapi"
	"bog/internal/readiness"
	"bog/internal/wal"
)

func (s *projectStorage) statusProvider(writes, searches map[string]*projectAdmissionGate, schedule func() *httpapi.BackupScheduleStatus, fileFollowErrors func() []httpapi.FileFollowError) httpapi.InstallationStatusProvider {
	dir := s.primary.dir
	if s.additional != nil {
		dir = s.additional.dir
	}
	owners := make([]*retained, 0, len(s.projects))
	for _, project := range s.projects {
		owners = append(owners, project.active)
	}
	provide := installationStatusProvider(owners, writes, searches, func() (readiness.FilesystemObservation, error) {
		return readiness.ObserveFilesystem(dir)
	}, processRSS, func(i int) bool {
		return s.projects[i].source.EventAvailability() == nil
	})
	return func(ctx context.Context) (httpapi.InstallationStatus, error) {
		status, err := provide(ctx)
		if err != nil {
			return status, err
		}
		if schedule != nil {
			status.BackupSchedule = schedule()
		}
		status.FileFollowErrors = fileFollowErrors()
		return status, nil
	}
}

func newInstallationStatusProvider(owners []*retained, writes, searches map[string]*projectAdmissionGate, filesystem func() (readiness.FilesystemObservation, error), rss func() (uint64, error)) httpapi.InstallationStatusProvider {
	return installationStatusProvider(owners, writes, searches, filesystem, rss, func(i int) bool {
		return owners[i].EventIndexReady()
	})
}

func installationStatusProvider(owners []*retained, writes, searches map[string]*projectAdmissionGate, filesystem func() (readiness.FilesystemObservation, error), rss func() (uint64, error), eventReadyFor func(int) bool) httpapi.InstallationStatusProvider {
	return func(ctx context.Context) (httpapi.InstallationStatus, error) {
		if err := ctx.Err(); err != nil {
			return httpapi.InstallationStatus{}, err
		}
		fs, err := filesystem()
		if err != nil {
			log.Printf("measure shared filesystem availability: %v", err)
		}
		status := httpapi.InstallationStatus{
			WriteStatus: httpapi.WriteReady, RawSearchStatus: httpapi.RawSearchReady,
			EventSearchStatus: httpapi.EventSearchRecovering, FilesystemAvailableBytes: fs.AvailableBytes(),
			ResidentMemoryBudgetBytes: residentMemoryBudget,
		}
		var eventReady int
		for i, owner := range owners {
			commit := owner.LastCommitOutcome()
			current := fs.ProjectSnapshot(commit, owner.EventIndexReady())
			switch {
			case current.DiskFull:
				status.WriteStatus = httpapi.WriteDiskFull
			case !current.Ready && status.WriteStatus == httpapi.WriteReady:
				status.WriteStatus = httpapi.WriteNotReady
			}
			// Each owner has recovered its raw history before serving begins.
			// An uncertain WAL outcome fences new captures on that owner.
			if commit.State == wal.CommitUncertain {
				status.RawSearchStatus = httpapi.RawSearchNotReady
			} else if eventReadyFor(i) {
				eventReady++
			}
		}
		switch {
		case eventReady == len(owners):
			status.EventSearchStatus = httpapi.EventSearchReady
		case eventReady > 0:
			status.EventSearchStatus = httpapi.EventSearchPartial
		}
		if n, err := rss(); err != nil {
			log.Printf("measure resident memory: %v", err)
		} else {
			status.ResidentMemoryBytes = new(n)
		}
		status.ProjectLimits = make(map[string]httpapi.ProjectLimits, len(writes))
		for id, gate := range writes {
			status.ProjectLimits[id] = httpapi.ProjectLimits{Writes: gate.snapshot(), Searches: searches[id].snapshot()}
		}
		if err := ctx.Err(); err != nil {
			return httpapi.InstallationStatus{}, err
		}
		return status, nil
	}
}
