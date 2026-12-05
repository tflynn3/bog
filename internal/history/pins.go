package history

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"bog/internal/checkpoint"
)

const (
	pinPrefix      = ".bog-history-pin-"
	pinStagePrefix = ".bog-history-pin-stage-"
	pinTokenBytes  = 16
	pinTokenSize   = pinTokenBytes * 2
	pinMagic       = "BOGPIN01"
	pinOverhead    = len(pinMagic) + sha256.Size
	maxPinSize     = pinOverhead + checkpoint.MaxArchiveSegments*segmentNameSize
)

// registerPin runs under the publication lock. The staging name reserves the
// token until rename. noSpace is true only if allocation failed and all
// partially created state was cleaned up.
func (g *generation) registerPin(ctx context.Context) (noSpace bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	var nonce [pinTokenBytes]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return false, err
	}
	token := hex.EncodeToString(nonce[:])
	name, staged := pinPrefix+token, pinStagePrefix+token
	dirFD := int(g.dir.Fd())
	fd, err := openat(dirFD, staged, syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return errors.Is(err, syscall.ENOSPC), &os.PathError{Op: "create generation pin", Path: staged, Err: err}
	}
	f := os.NewFile(uintptr(fd), name)
	defer func() {
		if err != nil {
			cleanupErr := errors.Join(unlinkPin(g.dir, staged), f.Close())
			if cleanupErr != nil {
				noSpace = false
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	// All registrants reserve the staging name before checking the active
	// name. No cooperating process can install this token between check and
	// rename, even if the token was generated before.
	existing, _, err := openRegular(g.dir, name)
	if err == nil {
		return false, errors.Join(&os.PathError{Op: "reserve generation pin", Path: name, Err: os.ErrExist}, existing.Close())
	}
	if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := f.Chmod(0600); err != nil {
		return false, err
	}
	if err := syscall.Flock(fd, syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return false, &os.PathError{Op: "lock generation pin", Path: staged, Err: err}
	}
	out := bufio.NewWriter(f)
	h := sha256.New()
	dst := io.MultiWriter(out, h)
	if _, err := io.WriteString(dst, pinMagic); err != nil {
		return errors.Is(err, syscall.ENOSPC), err
	}
	for _, s := range g.segments {
		if s.remote != nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if _, err := io.WriteString(dst, s.name); err != nil {
			return errors.Is(err, syscall.ENOSPC), err
		}
	}
	if _, err := out.Write(h.Sum(nil)); err != nil {
		return errors.Is(err, syscall.ENOSPC), err
	}
	if err := out.Flush(); err != nil {
		return errors.Is(err, syscall.ENOSPC), err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := renameat(dirFD, staged, name); err != nil {
		return errors.Is(err, syscall.ENOSPC), &os.LinkError{Op: "install generation pin", Old: staged, New: name, Err: err}
	}
	g.pin = f
	return false, nil
}

func (g *generation) releasePin() error {
	if g.publicationLock != nil {
		return g.publicationLock.Close()
	}
	lock, err := checkpoint.LockPublication(g.dir, false)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		// Leave the record for a later exclusive reclamation pass.
		return g.pin.Close()
	}
	if err != nil {
		return errors.Join(err, g.pin.Close())
	}
	return errors.Join(unlinkPin(g.dir, g.pin.Name()), g.pin.Close(), lock.Close())
}

// PromoteStartupPin installs the regular pin before releasing the publication
// lock. It returns false without an error on a clean ENOSPC, in which case the
// generation and all its readers remain protected by the lock. An installed
// generation with a regular pin returns true.
func (c *Catalog) PromoteStartupPin(ctx context.Context) (bool, error) {
	c.replace.Lock()
	defer c.replace.Unlock()
	g := c.current
	if g == nil {
		return false, os.ErrClosed
	}
	if g.publicationLock == nil {
		return true, nil
	}
	if noSpace, err := g.registerPin(ctx); err != nil {
		if noSpace {
			return false, nil
		}
		return false, err
	}
	lock := g.publicationLock
	g.publicationLock = nil
	return true, lock.Close()
}

func unlinkPin(dir *os.File, name string) error {
	if err := unlinkat(int(dir.Fd()), name); err != nil {
		return &os.PathError{Op: "unlink generation pin", Path: name, Err: err}
	}
	return nil
}

func isPinName(name, prefix string) bool {
	token, ok := strings.CutPrefix(name, prefix)
	return ok && len(token) == pinTokenSize && strings.Trim(token, "0123456789abcdef") == ""
}

// RecoverPins removes records abandoned by interrupted processes. It leaves
// active cross-process pins in place and runs before the runtime allocates its
// first pin so a full filesystem can reuse space from the previous process.
func RecoverPins(ctx context.Context, pinned *os.File) (err error) {
	dir, _, err := openPinnedDirectory(pinned)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	lock, err := checkpoint.LockPublication(dir, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	if _, err := protectPinned(ctx, dir, nil, nil); err != nil {
		return err
	}
	return dir.Sync()
}

// protectPinned holds the publication lock exclusively. New pins and graceful
// unlinks cannot race the directory walk. A pin that drains during the walk
// can only cause a segment to be conservatively retained until the next call.
func protectPinned(ctx context.Context, dir *os.File, candidates map[string]os.FileInfo, protected map[string]bool) (dirty bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return dirty, err
		}
		names, err := dir.Readdirnames(64)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return dirty, err
			}
			switch {
			case isPinName(name, pinStagePrefix):
				if err := unlinkPin(dir, name); err != nil {
					return dirty, err
				}
				dirty = true
			case isPinName(name, pinPrefix):
				removed, err := protectPin(ctx, dir, name, candidates, protected)
				dirty = dirty || removed
				if err != nil {
					return dirty, err
				}
			}
		}
		if errors.Is(err, io.EOF) {
			return dirty, nil
		}
		if err != nil {
			return dirty, err
		}
	}
}

func protectPin(ctx context.Context, dir *os.File, name string, candidates map[string]os.FileInfo, protected map[string]bool) (removed bool, err error) {
	f, info, err := openRegular(dir, name)
	if err != nil {
		return false, fmt.Errorf("%w: open generation pin: %w", ErrIntegrity, err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		err = unlinkPin(dir, name)
		return err == nil, err
	}
	if !errors.Is(err, syscall.EWOULDBLOCK) {
		return false, &os.PathError{Op: "lock generation pin", Path: name, Err: err}
	}

	size := info.Size()
	if size < int64(pinOverhead) || size > int64(maxPinSize) || (size-int64(pinOverhead))%int64(segmentNameSize) != 0 {
		return false, corrupt(name, "invalid generation pin size")
	}
	var magic [len(pinMagic)]byte
	if err := readExactAt(f, magic[:], 0); err != nil {
		return false, segmentError(name, err)
	}
	if string(magic[:]) != pinMagic {
		return false, corrupt(name, "invalid generation pin version")
	}
	sum := sha256.New()
	_, _ = sum.Write(magic[:])
	var batch [64 * segmentNameSize]byte
	end := size - sha256.Size
	for at := int64(len(magic)); at < end; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		data := batch[:min(int64(len(batch)), end-at)]
		if err := readExactAt(f, data, at); err != nil {
			return false, segmentError(name, err)
		}
		_, _ = sum.Write(data)
		for names := data; len(names) != 0; names = names[segmentNameSize:] {
			segmentName := string(names[:segmentNameSize])
			if !validSegmentName(segmentName) {
				return false, corrupt(name, "invalid generation pin segment")
			}
			if _, retired := candidates[segmentName]; retired {
				protected[segmentName] = true
			}
		}
		at += int64(len(data))
	}
	var expected [sha256.Size]byte
	if err := readExactAt(f, expected[:], end); err != nil {
		return false, segmentError(name, err)
	}
	if [sha256.Size]byte(sum.Sum(nil)) != expected {
		return false, corrupt(name, "invalid generation pin checksum")
	}
	return false, nil
}
