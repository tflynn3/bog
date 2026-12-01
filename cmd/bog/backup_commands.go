package main

import (
	"bytes"
	"context"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"bog/internal/backup"
)

const backupResponseLimit = 4096

var backupDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func runBackupCommand(ctx context.Context, command string, args []string, stdout, stderr io.Writer) (int, error) {
	fs := flag.NewFlagSet("bog "+command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var baseURL, name, bundle, destination, additional string
	if command == "backup" {
		fs.StringVar(&baseURL, "url", "", "Bog server base URL")
		fs.StringVar(&name, "name", "", "backup name on the server")
	} else {
		fs.StringVar(&bundle, "backup", "", "backup bundle directory")
		if command == "restore-backup" {
			fs.StringVar(&destination, "dest", "", "destination data directory")
			fs.StringVar(&additional, "additional-data-dir", "", "additional destination for a paired backup")
		}
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(stderr)
			fs.Usage()
			return 0, nil
		}
		return 2, err
	}
	if fs.NArg() != 0 {
		return 2, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	var receipt backup.Receipt
	var err error
	switch command {
	case "backup":
		if baseURL == "" || name == "" {
			return 2, errors.New("-url and -name are required")
		}
		receipt, err = requestBackup(ctx, baseURL, name)
	case "verify-backup":
		if bundle == "" {
			return 2, errors.New("-backup is required")
		}
		receipt, err = verifyBackupCommand(ctx, bundle)
	case "restore-backup":
		if bundle == "" || destination == "" {
			return 2, errors.New("-backup and -dest are required")
		}
		receipt, err = restoreBackupCommand(ctx, bundle, destination, additional)
	}
	if err != nil {
		return 1, err
	}
	if err := json.NewEncoder(stdout).Encode(receipt); err != nil {
		return 1, fmt.Errorf("write backup receipt: %w", err)
	}
	return 0, nil
}

func requestBackup(ctx context.Context, baseURL, name string) (backup.Receipt, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return backup.Receipt{}, fmt.Errorf("parse -url: %w", err)
	}
	if (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return backup.Receipt{}, errors.New("-url must be an HTTP or HTTPS base URL without a query or fragment")
	}
	body, err := json.Marshal(struct {
		Name string `json:"name"`
	}{Name: name})
	if err != nil {
		return backup.Receipt{}, fmt.Errorf("encode backup request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.JoinPath("backups").String(), bytes.NewReader(body))
	if err != nil {
		return backup.Receipt{}, fmt.Errorf("create backup request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{
		Timeout: time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return backup.Receipt{}, fmt.Errorf("POST /backups: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, backupResponseLimit+1))
	if err := errors.Join(readErr, resp.Body.Close()); err != nil {
		return backup.Receipt{}, fmt.Errorf("read POST /backups response (HTTP %d): %w", resp.StatusCode, err)
	}
	if resp.StatusCode != http.StatusCreated {
		diagnostic := strings.TrimSpace(string(data[:min(len(data), backupResponseLimit)]))
		if len(data) > backupResponseLimit {
			diagnostic += "..."
		}
		return backup.Receipt{}, fmt.Errorf("POST /backups returned HTTP %d: %q", resp.StatusCode, diagnostic)
	}
	if len(data) > backupResponseLimit {
		return backup.Receipt{}, fmt.Errorf("backup receipt exceeds %d bytes", backupResponseLimit)
	}
	var wire struct {
		Rows          *uint64 `json:"rows"`
		RecoveryPoint string  `json:"recovery_point"`
	}
	if err := strictjson.Unmarshal(data, &wire, strictjson.RejectUnknownMembers(true)); err != nil {
		return backup.Receipt{}, fmt.Errorf("invalid backup receipt: %w", err)
	}
	if wire.Rows == nil || !backupDigestPattern.MatchString(wire.RecoveryPoint) {
		return backup.Receipt{}, errors.New("invalid backup receipt: expected a row count and a lowercase SHA-256 recovery point")
	}
	return backup.Receipt{Rows: *wire.Rows, RecoveryPoint: wire.RecoveryPoint}, nil
}
