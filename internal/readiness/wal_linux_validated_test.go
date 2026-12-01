package readiness

import (
	"context"
	"net/http"
	"syscall"
	"testing"
	"time"

	"bog/internal/httpapi"
	"bog/internal/store"
	"bog/internal/wal"
)

type validatedTestAppender struct {
	legacy, validated int
	batch             store.ValidatedBatch
	err               error
}

func (a *validatedTestAppender) Append([]byte, []store.Row) error {
	a.legacy++
	return a.err
}

func (a *validatedTestAppender) AppendValidatedContext(_ context.Context, batch store.ValidatedBatch) error {
	a.validated++
	a.batch = batch
	return a.err
}

type validatedTestSnapshot struct{ *validatedTestAppender }

func (validatedTestSnapshot) LastCommitOutcome() wal.CommitOutcome { return wal.CommitOutcome{} }

func TestReadyIngestPreservesValidatedAppender(t *testing.T) {
	for _, name := range []string{"observed", "owner outcome"} {
		t.Run(name, func(t *testing.T) {
			appender := &validatedTestAppender{}
			var log Appender = appender
			if name == "owner outcome" {
				log = validatedTestSnapshot{appender}
			}
			m := &monitor{sample: sample{at: time.Now(), headroom: true}}
			h := handlerForMonitor(m, log, func(w Appender) http.Handler { return httpapi.New(&store.Store{}, w) })
			bad := request(h, http.MethodPost, "/ingest", testBatch+"\n"+`{"ts":"bad","line":"no"}`)
			if bad.Code != http.StatusBadRequest || appender.legacy+appender.validated != 0 {
				t.Fatalf("invalid batch: %d %s, calls %+v", bad.Code, bad.Body, appender)
			}
			appender.err = syscall.ENOSPC
			full := request(h, http.MethodPost, "/ingest", testBatch)
			if full.Code != http.StatusServiceUnavailable || full.Body.String() != "disk full\n" {
				t.Fatalf("ENOSPC: %d %s", full.Code, full.Body)
			}
			appender.err = nil
			retry := request(h, http.MethodPost, "/ingest", testBatch)
			if retry.Code != http.StatusNoContent || retry.Body.Len() != 0 || appender.legacy != 0 || appender.validated != 2 {
				t.Fatalf("retry: %d %s, calls %+v", retry.Code, retry.Body, appender)
			}
			rows := appender.batch.Rows()
			if string(appender.batch.Payload()) != testBatch || len(rows) != 1 || rows[0].Line != "private row" {
				t.Fatalf("validated append received %q, %+v", appender.batch.Payload(), rows)
			}
		})
	}
}
