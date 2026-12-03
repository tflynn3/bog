//go:build linux

package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"bog/internal/store"
)

type ingestAdmissionSocket struct {
	conn   net.Conn
	reader *bufio.Reader
}

func openIngestAdmissionSocket(t *testing.T, host string, size int) ingestAdmissionSocket {
	t.Helper()
	conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close ingest socket: %v", err)
		}
	})
	if err := conn.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "POST /ingest HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", host, size); err != nil {
		t.Fatal(err)
	}
	return ingestAdmissionSocket{conn, bufio.NewReader(conn)}
}

func (s ingestAdmissionSocket) expect(code int, body string) error {
	resp, err := http.ReadResponse(s.reader, nil)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(resp.Body)
	if err := errors.Join(err, resp.Body.Close()); err != nil {
		return err
	}
	if resp.StatusCode != code || string(data) != body {
		return fmt.Errorf("response %d %q, want %d %q", resp.StatusCode, data, code, body)
	}
	return nil
}

func TestStandaloneListenerAdmits32IngestWriters(t *testing.T) {
	t.Setenv("BOG_CAPACITY_CONTROL", "")
	binary := buildVolumeTestBinary(t)
	for _, mode := range []struct {
		name  string
		flags []string
	}{
		{name: "OCSF enabled"},
		{name: "OCSF disabled", flags: []string{"-ocsf=false"}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dir := privateDataDir(t)
			client, process := startMetricsServer(t, binary, dir, mode.flags...)
			client.waitReady(t, process)

			const writers = 32
			const receipt = "/admission-receipt"
			host := strings.TrimPrefix(client.base, "http://")
			filler := eventTestRow(60, "/bulk-"+strings.Repeat("x", 140))
			bulk := strings.Repeat(volumePayload(t, filler), 1000)
			var sockets [writers]ingestAdmissionSocket
			var bodies [writers]string
			var want []store.Row
			for i := range writers {
				row := eventTestRow(i, receipt)
				want = append(want, row)
				bodies[i] = volumePayload(t, row) + bulk
				if size := len(bodies[i]) + 1; size < 64<<10 || size > 256<<10 {
					t.Fatalf("batch size %d is outside the pooled buffer range", size)
				}
				sockets[i] = openIngestAdmissionSocket(t, host, len(bodies[i]))
				// The server only sends 100 when it starts reading the body.
				// Hold every body here so all 32 requests occupy admission.
				if err := sockets[i].expect(http.StatusContinue, ""); err != nil {
					t.Fatalf("writer %d: %v", i, err)
				}
			}
			extra := volumePayload(t, eventTestRow(writers, receipt))
			overload := openIngestAdmissionSocket(t, host, len(extra))
			if err := overload.expect(http.StatusServiceUnavailable, "busy\n"); err != nil {
				t.Fatalf("writer 33: %v", err)
			}

			var uploads sync.WaitGroup
			for i, socket := range sockets {
				uploads.Go(func() {
					if _, err := io.WriteString(socket.conn, bodies[i]); err != nil {
						t.Errorf("send writer %d: %v", i, err)
						return
					}
					if err := socket.expect(http.StatusNoContent, ""); err != nil {
						t.Errorf("receive writer %d: %v", i, err)
					}
				})
			}
			uploads.Wait()
			if t.Failed() {
				t.FailNow()
			}
			checkReceipts := func(client serviceClient) {
				t.Helper()
				path := metricsQueryBounds + "&contains=" + receipt + "&limit=64"
				body := client.expect(t, http.MethodGet, path, "", http.StatusOK)
				got, err := store.DecodeIngest(body)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("query receipts: got %d rows, want %d, decode error %v", len(got), len(want), err)
				}
			}
			checkReceipts(client)
			if body := client.expect(t, http.MethodPost, "/ingest", extra, http.StatusNoContent); len(body) != 0 {
				t.Fatalf("retry response body: %q", body)
			}
			want = append(want, eventTestRow(writers, receipt))

			var exit *exec.ExitError
			if err := process.signalAndWait(t, syscall.SIGKILL, 5*time.Second); !errors.As(err, &exit) ||
				exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("kill server: %v", err)
			}
			restarted, child := startMetricsServer(t, binary, dir, mode.flags...)
			restarted.waitReady(t, child)
			checkReceipts(restarted)
		})
	}
}
