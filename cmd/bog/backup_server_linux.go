package main

import (
	"context"
	"encoding/json"
	strictjson "encoding/json/v2"
	"errors"
	"io"
	"log"
	"net/http"
	"path/filepath"

	"bog/internal/backup"
	"bog/internal/checkpoint"
)

const maxBackupRequestBytes = 4 << 10

type backupOperation func(context.Context, string) (backup.Receipt, error)

type backupService struct {
	parent string
	export backupOperation
	slot   chan struct{}
}

func newBackupService(parent string, export backupOperation) *backupService {
	// A backup can pin a predecessor generation and WAL across replacement.
	// Manual and scheduled operations share this slot.
	return &backupService{parent: parent, export: export, slot: make(chan struct{}, 1)}
}

func (s *backupService) tryAcquire() bool {
	select {
	case s.slot <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *backupService) release() { <-s.slot }

func newBackupHandler(server context.Context, parent string, export func(context.Context, string) (backup.Receipt, error)) http.HandlerFunc {
	return newBackupService(parent, export).handler(server)
}

func (s *backupService) handler(server context.Context) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !s.tryAcquire() {
			http.Error(w, "backup already in progress", http.StatusServiceUnavailable)
			return
		}
		defer s.release()

		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBackupRequestBytes))
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "backup request too large", http.StatusRequestEntityTooLarge)
			return
		}
		var request struct {
			Name string `json:"name"`
		}
		if err != nil || strictjson.Unmarshal(body, &request, strictjson.RejectUnknownMembers(true)) != nil ||
			!backup.ValidDestinationName(request.Name) {
			http.Error(w, "invalid backup name", http.StatusBadRequest)
			return
		}

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stop := context.AfterFunc(server, cancel)
		defer stop()
		if server.Err() != nil {
			http.Error(w, "backup unavailable", http.StatusServiceUnavailable)
			return
		}
		receipt, err := s.export(ctx, filepath.Join(s.parent, request.Name))
		if err != nil {
			var refusal *multiVolumeRefusal
			switch {
			case errors.As(err, &refusal):
				http.Error(w, "live backup unavailable for multi-volume database", http.StatusServiceUnavailable)
			case errors.Is(err, backup.ErrPublicationUncertain):
				log.Printf("publish backup %q: %v", request.Name, err)
				http.Error(w, "backup publication uncertain", http.StatusInternalServerError)
			case errors.Is(err, checkpoint.ErrExhausted), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				http.Error(w, "backup unavailable", http.StatusServiceUnavailable)
			default:
				log.Printf("publish backup %q: %v", request.Name, err)
				http.Error(w, "backup failed", http.StatusInternalServerError)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(receipt); err != nil {
			panic(http.ErrAbortHandler)
		}
	}
}
