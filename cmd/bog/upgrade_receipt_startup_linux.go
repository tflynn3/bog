//go:build linux

package main

import (
	"encoding/hex"
	strictjson "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"bog/internal/ingest"
)

type startupVolume struct {
	Path       *string   `json:"path"`
	Filesystem *[2]int32 `json:"filesystem"`
	Inode      *uint64   `json:"inode"`
}

type startupReceipt struct {
	Version         *int            `json:"version"`
	Rows            *uint64         `json:"rows"`
	RecoveryPoint   *string         `json:"recovery_point"`
	SourceVolumes   []startupVolume `json:"source_volumes"`
	SettingsSHA256  *string         `json:"settings_sha256"`
	CandidateSHA256 *string         `json:"candidate_sha256"`
}

func validReceiptHash(s *string) bool {
	if s == nil || len(*s) != 64 {
		return false
	}
	b, err := hex.DecodeString(*s)
	return err == nil && hex.EncodeToString(b) == *s
}

func readStartupReceipt(path string) (_ startupReceipt, err error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return startupReceipt{}, fmt.Errorf("open upgrade receipt: %w", err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return startupReceipt{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return startupReceipt{}, errors.New("invalid upgrade receipt file")
	}
	data, err := io.ReadAll(io.LimitReader(f, (64<<10)+1))
	if err != nil {
		return startupReceipt{}, err
	}
	var r startupReceipt
	if len(data) > 64<<10 || strictjson.Unmarshal(data, &r, strictjson.RejectUnknownMembers(true)) != nil || r.Version == nil || *r.Version != 2 || r.Rows == nil || !validReceiptHash(r.RecoveryPoint) || !validReceiptHash(r.SettingsSHA256) || !validReceiptHash(r.CandidateSHA256) || len(r.SourceVolumes) < 1 || len(r.SourceVolumes) > 2 {
		return startupReceipt{}, errors.New("invalid upgrade receipt")
	}
	for _, v := range r.SourceVolumes {
		if v.Path == nil || v.Filesystem == nil || v.Inode == nil || !filepath.IsAbs(*v.Path) || filepath.Clean(*v.Path) != *v.Path || *v.Inode == 0 {
			return startupReceipt{}, errors.New("invalid upgrade receipt volume")
		}
	}
	exe, err := os.Open("/proc/self/exe")
	if err != nil {
		return startupReceipt{}, err
	}
	defer func() { err = errors.Join(err, exe.Close()) }()
	st, err := exe.Stat()
	if err != nil {
		return startupReceipt{}, err
	}
	sum, err := rangeDigest(exe, 0, st.Size())
	if err != nil {
		return startupReceipt{}, err
	}
	if fmt.Sprintf("%x", sum) != *r.CandidateSHA256 {
		return startupReceipt{}, errors.New("upgrade candidate changed")
	}
	return r, nil
}

func (r startupReceipt) check(s *projectStorage, cfg projectConfig, projectors map[string]*ingest.EventProjector) error {
	volumes := []*lockedVolume{s.primary}
	if s.additional != nil {
		volumes = append(volumes, s.additional)
	}
	if len(volumes) != len(r.SourceVolumes) {
		return errors.New("upgrade volume membership changed")
	}
	for i, v := range volumes {
		want := r.SourceVolumes[i]
		if v.member.Path != *want.Path || v.member.Identity.Filesystem != *want.Filesystem || v.member.Identity.Inode != *want.Inode {
			return errors.New("upgrade volume identity changed")
		}
		if err := v.checkPath(); err != nil {
			return err
		}
	}
	digest, err := upgradeSettingsDigest(cfg.data, projectors)
	if err != nil {
		return err
	}
	if digest != *r.SettingsSHA256 {
		return errors.New("upgrade settings changed")
	}
	if s.additional != nil {
		a, err := s.primary.membership()
		if err != nil {
			return err
		}
		b, err := s.additional.membership()
		if err != nil {
			return err
		}
		if a == nil || b == nil || !a.Complete || !b.Complete || a.Role != originalVolume || b.Role != additionalVolume || a.volumePair != b.volumePair || a.Projects != projectVolumeKey(cfg.ids) {
			return errors.New("upgrade requires complete matching volume membership")
		}
		if err := errors.Join(verifyVolumeMember(a.Original, s.primary.member), verifyVolumeMember(a.Additional, s.additional.member)); err != nil {
			return err
		}
	}
	return nil
}
