package main

import "bog/internal/httpapi"

// pausedFileVisitor visits a read-only snapshot synchronously. The group
// supports concurrent visits and passes an empty project for standalone files.
type pausedFileVisitor interface {
	visitPausedFiles(func(project, path string, committedOffsetBytes int64))
}

func fileFollowErrorsSnapshot(group any) func() []httpapi.FileFollowError {
	visitor, supported := group.(pausedFileVisitor)
	return func() []httpapi.FileFollowError {
		errs := []httpapi.FileFollowError{}
		if supported {
			visitor.visitPausedFiles(func(project, path string, committedOffsetBytes int64) {
				errs = append(errs, httpapi.FileFollowError{
					Project: project, Path: path, Reason: "previous_file_missing",
					CommittedOffsetBytes: committedOffsetBytes,
				})
			})
		}
		return errs
	}
}
