package backup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type publisher func(context.Context, string, func(*os.Root) error) error

// ErrDestinationFull identifies ENOSPC from the publication filesystem.
// Source readers can report ENOSPC independently.
var ErrDestinationFull = errors.New("backup destination is full")

func destinationError(err error) error {
	if errors.Is(err, syscall.ENOSPC) {
		return fmt.Errorf("%w: %w", ErrDestinationFull, err)
	}
	return err
}

type newDestinationKey struct{}

// WithNewDestination requires an absent destination, including at the final
// check under the publication guard. Other callers may use an empty directory.
func WithNewDestination(ctx context.Context) context.Context {
	return context.WithValue(ctx, newDestinationKey{}, true)
}

type publicationOps struct {
	rename     func(*os.Root, *os.File, string, string, bool) error
	syncParent func(*os.File) error
}

func publish(ctx context.Context, destination string, fill func(*os.Root) error) error {
	return publishWithOps(ctx, destination, fill, publicationOps{renameStage, (*os.File).Sync})
}

func publishWithOps(ctx context.Context, destination string, fill func(*os.Root) error, ops publicationOps) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	path := filepath.Clean(destination)
	name := filepath.Base(path)
	if name == "." || name == ".." || !filepath.IsLocal(name) || strings.HasPrefix(strings.ToLower(name), stagingPrefix) {
		return errors.New("invalid backup destination")
	}
	parent, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = publicationClose(err, parent.Close()) }()
	dir, err := parent.Open(".")
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = publicationClose(err, dir.Close()) }()
	info, err := dir.Stat()
	if err != nil {
		return destinationError(err)
	}
	guard, err := openStagingGuard(ctx, parent, dir, info)
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = publicationClose(err, guard.file.Close()) }()
	claim := newStageClaim(parent, dir, info, name)
	attempt, err := claim.begin(ctx, guard)
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = publicationClose(err, attempt.file.Close()) }()

	fillErr := ctx.Err()
	if fillErr == nil {
		fillErr = attempt.fill(fill)
	}
	if err := lockToFinishPublication(ctx, guard); err != nil {
		return errors.Join(fillErr, ctx.Err(), destinationError(err))
	}
	defer func() { err = publicationClose(err, unlock(guard.file)) }()
	if fillErr = errors.Join(fillErr, ctx.Err()); fillErr != nil {
		return errors.Join(fillErr, destinationError(claim.clear(attempt.name, attempt.info, true)))
	}
	exists, err := emptyDestination(parent, name)
	if err == nil && exists && ctx.Value(newDestinationKey{}) == true {
		err = os.ErrExist
	}
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = checkStageIdentity(parent, attempt.name, attempt.info)
	}
	if err != nil {
		return errors.Join(destinationError(err), destinationError(claim.clear(attempt.name, attempt.info, true)))
	}
	if err := ops.rename(parent, dir, attempt.name, name, exists); err != nil {
		if errors.Is(err, syscall.EIO) {
			return publicationUncertain("rename stage", err)
		}
		return errors.Join(destinationError(err), destinationError(claim.clear(attempt.name, attempt.info, true)))
	}
	if err := ops.syncParent(dir); err != nil {
		return publicationUncertain("sync published destination", destinationError(err))
	}
	if err := claim.clearClaim(true); err != nil {
		return publicationUncertain("clear published staging claim", destinationError(err))
	}
	return nil
}

func lockToFinishPublication(ctx context.Context, guard stagingGuardHandle) error {
	finish, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := guard.lock(finish)
	cancel()
	if err == nil || ctx.Err() == nil {
		return err
	}
	// Give a canceled operation time to roll back without taking the entire
	// server shutdown budget. The durable claim remains if the guard is busy.
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	return guard.lock(cleanup)
}

func publicationUncertain(step string, err error) error {
	return fmt.Errorf("%w: %s: %w", ErrPublicationUncertain, step, err)
}

// Close or unlock errors after success carry the same reopen requirement as
// a failed final directory sync.
func publicationClose(err, closeErr error) error {
	closeErr = destinationError(closeErr)
	if err == nil && closeErr != nil {
		return publicationUncertain("release publication resources", closeErr)
	}
	return errors.Join(err, closeErr)
}

func (a stageAttempt) fill(fill func(*os.Root) error) (err error) {
	stage, err := a.parent.OpenRoot(a.name)
	if err != nil {
		return destinationError(err)
	}
	defer func() { err = errors.Join(err, destinationError(stage.Close())) }()
	info, err := stage.Stat(".")
	if err != nil {
		return destinationError(err)
	}
	if !os.SameFile(a.info, info) {
		return errors.New("backup stage changed during open")
	}
	if err := fill(stage); err != nil {
		return err
	}
	return destinationError(syncDirectory(stage))
}

func emptyDestination(parent *os.Root, name string) (bool, error) {
	st, err := parent.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !st.IsDir() {
		return false, errors.New("backup destination must be a directory")
	}
	f, err := parent.OpenFile(name, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return false, err
	}
	names, readErr := f.Readdirnames(1)
	readErr = unexpectedDirRead(readErr)
	if len(names) != 0 {
		readErr = errors.Join(readErr, errors.New("backup destination is not empty"))
	}
	return true, errors.Join(readErr, f.Close())
}

func syncDirectory(root *os.Root) error {
	d, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
