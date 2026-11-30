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

func newBackupHandler(server context.Context, parent string, export func(context.Context, string) (backup.Receipt, error)) http.HandlerFunc {
	// A backup can keep a predecessor and its WAL pinned across replacement.
	// Admit one at a time, independently of ingest and query admission.
	slot := make(chan struct{}, 1)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			http.Error(w, "backup already in progress", http.StatusServiceUnavailable)
			return
		}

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
		receipt, err := export(ctx, filepath.Join(parent, request.Name))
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
