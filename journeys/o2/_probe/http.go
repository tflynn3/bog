package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"syscall"
)

const maxResponse = 64 << 10

type row struct {
	Timestamp string `json:"ts"`
	Line      string `json:"line"`
}

func fixture(second, line string) row {
	return row{Timestamp: "2026-01-02T00:00:" + second + "Z", Line: line}
}

func ndjson(rows ...row) ([]byte, error) {
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	encoder.SetEscapeHTML(false)
	for _, row := range rows {
		if err := encoder.Encode(row); err != nil {
			return nil, err
		}
	}
	return body.Bytes(), nil
}

func loopbackAddress() (string, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	return l.Addr().String(), l.Close()
}

type httpProbe struct {
	client *http.Client
	origin string
}

func (p httpProbe) request(ctx context.Context, method, path string, body []byte, want int) (string, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, p.origin+path, bytes.NewReader(body))
	if err != nil {
		return "", nil, err
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/x-ndjson")
	}
	res, err := p.client.Do(req)
	if err != nil {
		return "", nil, err
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err := errors.Join(err, res.Body.Close()); err != nil {
		return "", nil, fmt.Errorf("%s %s, HTTP %d: %w", method, path, res.StatusCode, err)
	}
	if len(data) > maxResponse {
		return "", nil, fmt.Errorf("%s %s, HTTP %d: response exceeds %d bytes", method, path, res.StatusCode, maxResponse)
	}
	if res.StatusCode != want {
		return "", nil, fmt.Errorf("%s %s: expected HTTP %d, got %d (body %.512q)", method, path, want, res.StatusCode, data)
	}
	return res.Header.Get("Content-Type"), data, nil
}

func (p httpProbe) health(ctx context.Context, bog *child) error {
	return poll(ctx, func() (bool, error) {
		if bog.exited() {
			return true, fmt.Errorf("Bog exited before GET /healthz (wait result %v)", bog.err)
		}
		_, _, err := p.request(ctx, http.MethodGet, "/healthz", nil, http.StatusOK)
		if bog.exited() {
			return true, fmt.Errorf("Bog exited during GET /healthz (wait result %v)", bog.err)
		}
		return !errors.Is(err, syscall.ECONNREFUSED), err
	})
}

func (p httpProbe) page(ctx context.Context) error {
	contentType, data, err := p.request(ctx, http.MethodGet, "/", nil, http.StatusOK)
	if err != nil {
		return err
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil || mediaType != "text/html" {
		return fmt.Errorf("GET /: expected text/html, got %q", contentType)
	}
	if !bytes.Contains(data, []byte("<title>Bog</title>")) || !bytes.Contains(data, []byte(`id="live-tail"`)) {
		return fmt.Errorf("GET /: expected the embedded Bog page with its live-tail section")
	}
	return nil
}

func (p httpProbe) ingest(ctx context.Context, rows []row, invalid bool) error {
	body, err := ndjson(rows...)
	if err != nil {
		return err
	}
	want := http.StatusNoContent
	if invalid {
		body = append(body, "{}\n"...)
		want = http.StatusBadRequest
	}
	_, _, err = p.request(ctx, http.MethodPost, "/ingest", body, want)
	return err
}
