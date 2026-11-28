package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

func testPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := errors.Join(reader.Close(), writer.Close()); err != nil {
			t.Error(err)
		}
	})
	return reader, writer
}

func TestBrowserNavigationFailure(t *testing.T) {
	for _, tc := range []struct{ name, reply, want string }{
		{"aborted", `{"id":1,"result":{"frameId":"frame","errorText":"net::ERR_ABORTED","isDownload":false}}`, "net::ERR_ABORTED"},
		{"download", `{"id":1,"result":{"frameId":"frame","isDownload":true}}`, "download true"},
		{"protocol error", `{"id":1,"error":{"code":-32000,"message":"Target closed"}}`, "Target closed"},
		{"malformed frame", `{"id":1`, "unexpected end of JSON input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests, writer := testPipe(t)
			reader, responses := testPipe(t)
			b := browser{writer: writer, reader: reader, frames: bufio.NewReader(reader), session: "test-tab"}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			// Queue a browser event ahead of the command response.
			for _, frame := range []string{`{"method":"Page.frameStartedLoading"}`, tc.reply} {
				if _, err := io.WriteString(responses, frame+"\x00"); err != nil {
					t.Fatal(err)
				}
			}
			url := "http://127.0.0.1:12345/"
			err := b.navigate(ctx, url)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("navigate error = %v, want %q", err, tc.want)
			}
			if err := requests.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			request, err := bufio.NewReader(requests).ReadBytes(0)
			if err != nil {
				t.Fatal(err)
			}
			var sent struct {
				ID        int
				Method    string
				SessionID string
				Params    struct{ URL string }
			}
			if err := json.Unmarshal(request[:len(request)-1], &sent); err != nil {
				t.Fatal(err)
			}
			if sent.ID != 1 || sent.Method != "Page.navigate" || sent.SessionID != b.session || sent.Params.URL != url {
				t.Fatalf("unexpected navigation request: %+v", sent)
			}
		})
	}
}

func TestDevToolsPipeCancellation(t *testing.T) {
	requests, writer := testPipe(t)
	reader, responses := testPipe(t)
	b := browser{writer: writer, reader: reader, frames: bufio.NewReader(reader)}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	result := make(chan error, 1)
	go func() { result <- b.call(ctx, "", "Waiting", nil, nil) }()
	if err := requests.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(requests).ReadBytes(0); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("call after cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not wake DevTools read")
	}

	// The callback for the old call must finish before we set new deadlines.
	if _, err := io.WriteString(responses, "{\"id\":2,\"result\":{}}\x00"); err != nil {
		t.Fatal(err)
	}
	next, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := b.call(next, "", "Next", nil, nil); err != nil {
		t.Fatal(err)
	}
}
