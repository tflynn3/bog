package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

type browser struct {
	child   *child
	writer  *os.File
	reader  *os.File
	frames  *bufio.Reader
	nextID  int
	session string
}

func startBrowser(binary, profile, address, logPath string) (*browser, error) {
	childRead, writer, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	reader, childWrite, err := os.Pipe()
	if err != nil {
		return nil, errors.Join(err, childRead.Close(), writer.Close())
	}

	// CDP uses private descriptors 3 and 4. Chromium's implicit loopback
	// proxy bypass is removed so only the candidate HTTP origin connects directly.
	cmd := exec.Command(binary, "--headless", "--no-sandbox", "--disable-dev-shm-usage",
		"--disable-background-networking", "--disable-quic", "--no-first-run",
		"--proxy-server=http://127.0.0.1:1", "--proxy-bypass-list=<-loopback>;http://"+address,
		"--user-data-dir="+profile, "--remote-debugging-pipe", "about:blank")
	// Keep Chromium configuration, caches, crash reports and sockets inside the workspace.
	cmd.Env = append(os.Environ(), "HOME="+profile, "TMPDIR="+profile,
		"XDG_CONFIG_HOME="+filepath.Join(profile, "config"),
		"XDG_CACHE_HOME="+filepath.Join(profile, "cache"))
	cmd.ExtraFiles = []*os.File{childRead, childWrite}

	p, startErr := startChild(cmd, logPath)
	err = errors.Join(startErr, childRead.Close(), childWrite.Close())
	if p == nil {
		return nil, errors.Join(err, reader.Close(), writer.Close())
	}
	return &browser{child: p, writer: writer, reader: reader, frames: bufio.NewReaderSize(reader, 64<<10)}, err
}

type devToolsReply struct {
	ID     int
	Result json.RawMessage
	Error  *struct {
		Code    int
		Message string
		Data    json.RawMessage
	}
}

// Chromium sends NUL-delimited JSON on the debug pipe. Use one request at a
// time and preserve the same deadline while discarding unsolicited events.
func (b *browser) call(ctx context.Context, session, method string, params, result any) error {
	b.nextID++
	req := struct {
		ID      int    `json:"id"`
		Session string `json:"sessionId,omitempty"`
		Method  string `json:"method"`
		Params  any    `json:"params,omitempty"`
	}{b.nextID, session, method, params}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	reply, err := b.exchange(ctx, req.ID, payload)
	if err != nil {
		return fmt.Errorf("%s: %w", method, err)
	}
	if reply.Error != nil {
		return fmt.Errorf("%s: Chromium error %d: %s %s", method, reply.Error.Code, reply.Error.Message, reply.Error.Data)
	}
	if result != nil {
		if err := json.Unmarshal(reply.Result, result); err != nil {
			return fmt.Errorf("%s reply: %w", method, err)
		}
	}
	return nil
}

func (b *browser) exchange(ctx context.Context, id int, payload []byte) (_ devToolsReply, err error) {
	var reply devToolsReply
	if err := ctx.Err(); err != nil {
		return reply, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return reply, errors.New("DevTools request requires a deadline")
	}
	if err := errors.Join(b.writer.SetWriteDeadline(deadline), b.reader.SetReadDeadline(deadline)); err != nil {
		return reply, err
	}
	// Wake a blocked pipe on external cancellation. Wait for the callback
	// before returning so its deadline cannot affect the next request.
	interrupted := make(chan error, 1)
	stop := context.AfterFunc(ctx, func() {
		now := time.Now()
		interrupted <- errors.Join(b.writer.SetWriteDeadline(now), b.reader.SetReadDeadline(now))
	})
	defer func() {
		if !stop() {
			err = errors.Join(err, ctx.Err(), <-interrupted)
		}
	}()
	if _, err := b.writer.Write(append(payload, 0)); err != nil {
		return reply, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return reply, err
		}
		frame, err := b.frames.ReadSlice(0)
		if err != nil {
			return reply, err
		}
		reply = devToolsReply{}
		if err := json.Unmarshal(frame[:len(frame)-1], &reply); err != nil {
			return reply, err
		}
		if reply.ID == id {
			return reply, nil
		}
	}
}

func (b *browser) connect(ctx context.Context) (string, error) {
	var version struct{ Product string }
	if err := b.call(ctx, "", "Browser.getVersion", nil, &version); err != nil {
		return "", err
	}
	var target struct{ TargetID string }
	if err := b.call(ctx, "", "Target.createTarget", map[string]string{"url": "about:blank"}, &target); err != nil {
		return "", err
	}
	var tab struct{ SessionID string }
	if err := b.call(ctx, "", "Target.attachToTarget", map[string]any{"targetId": target.TargetID, "flatten": true}, &tab); err != nil {
		return "", err
	}
	if version.Product == "" || tab.SessionID == "" {
		return "", fmt.Errorf("incomplete Chromium handshake (product %q, session %q)", version.Product, tab.SessionID)
	}
	b.session = tab.SessionID
	return version.Product, nil
}

func (b *browser) evaluate(ctx context.Context, expression string, value any) error {
	var reply struct {
		Result           struct{ Value json.RawMessage }
		ExceptionDetails json.RawMessage
	}
	params := map[string]any{"expression": expression, "returnByValue": true}
	if err := b.call(ctx, b.session, "Runtime.evaluate", params, &reply); err != nil {
		return err
	}
	if len(reply.ExceptionDetails) != 0 {
		return fmt.Errorf("page script exception: %s", reply.ExceptionDetails)
	}
	if err := json.Unmarshal(reply.Result.Value, value); err != nil {
		return fmt.Errorf("page script result: %w", err)
	}
	return nil
}

func (b *browser) navigate(ctx context.Context, url string) error {
	var reply struct {
		FrameID    string
		ErrorText  string
		IsDownload bool
	}
	if err := b.call(ctx, b.session, "Page.navigate", map[string]string{"url": url}, &reply); err != nil {
		return err
	}
	if reply.ErrorText != "" || reply.IsDownload || reply.FrameID == "" {
		return fmt.Errorf("Page.navigate %s: %s (frame %q, download %t)", url, reply.ErrorText, reply.FrameID, reply.IsDownload)
	}
	return poll(ctx, func() (bool, error) {
		var page struct {
			URL, Title, Ready string
		}
		err := b.evaluate(ctx, `({url: location.href, title: document.title, ready: document.readyState})`, &page)
		if err != nil {
			return true, err
		}
		if page.URL == url && page.Title == "Bog" && page.Ready == "complete" {
			return true, nil
		}
		return false, fmt.Errorf("waiting for %s (URL %q, title %q, readyState %q)", url, page.URL, page.Title, page.Ready)
	})
}

func (b *browser) close() error {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if !b.child.exited() {
		// A successful Browser.close may close the pipe before replying.
		err := b.call(ctx, "", "Browser.close", nil, nil)
		if err == nil || errors.Is(err, io.EOF) {
			timer := time.NewTimer(stepLimit - time.Since(start))
			defer timer.Stop()
			select {
			case <-b.child.done:
				return errors.Join(b.child.err, b.child.cleanupErr, b.reader.Close(), b.writer.Close())
			case <-timer.C:
			}
		}
	}
	return errors.Join(b.child.stop(stepLimit-time.Since(start), false), b.reader.Close(), b.writer.Close())
}
