package httpapi

import (
	"bufio"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"runtime/trace"
	"strconv"
	"strings"
	"time"
)

const (
	// Give a receiver making progress a fresh deadline for each chunk.
	// A receiver that stops reading still holds its slot for at most one
	// blocked write, even when the next SSE row is several MiB.
	liveWriteChunkBytes = 128 << 10
	liveWriteTimeout    = time.Second
)

type liveResponse struct {
	writer      http.ResponseWriter
	controller  *http.ResponseController
	compressed  *gzip.Writer
	buffered    *bufio.Writer
	writeCtx    context.Context
	socketBytes uint64
}

func newLiveResponse(w http.ResponseWriter) *liveResponse {
	return &liveResponse{writer: w, controller: http.NewResponseController(w)}
}

func (s *liveResponse) enableGzip() error {
	// Many consecutive log lines repeat their service and message prefix.
	// Keep one compressor and flush complete deliveries even at idle.
	s.buffered = bufio.NewWriterSize(s, liveWriteChunkBytes)
	var err error
	s.compressed, err = gzip.NewWriterLevel(s.buffered, gzip.BestSpeed)
	return err
}

func acceptsLiveGzip(header http.Header) bool {
	var gzipQuality, identityQuality float64
	for _, field := range header.Values("Accept-Encoding") {
		for item := range strings.SplitSeq(field, ",") {
			coding, parameter, _ := strings.Cut(item, ";")
			coding = strings.TrimSpace(coding)
			if !strings.EqualFold(coding, "gzip") && !strings.EqualFold(coding, "identity") {
				continue
			}
			quality := 1.0
			if parameter != "" {
				key, value, ok := strings.Cut(strings.TrimSpace(parameter), "=")
				n, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
				if !ok || !strings.EqualFold(strings.TrimSpace(key), "q") || err != nil || !(0 <= n && n <= 1) {
					continue
				}
				quality = n
			}
			if strings.EqualFold(coding, "gzip") {
				gzipQuality = quality
			} else {
				identityQuality = quality
			}
		}
	}
	return gzipQuality > 0 && gzipQuality >= identityQuality
}

func (s *liveResponse) deliver(ctx context.Context, wire []byte) error {
	s.writeCtx = ctx
	defer func() { s.writeCtx = nil }()
	sent := s.socketBytes
	write := trace.StartRegion(ctx, "tail.write")
	var err error
	if s.compressed == nil {
		_, err = s.Write(wire)
	} else {
		_, err = s.compressed.Write(wire)
		if err == nil {
			err = s.compressed.Flush()
		}
		if err == nil {
			err = s.buffered.Flush()
		}
	}
	write.End()
	if err != nil {
		return fmt.Errorf("write live delivery: %w", err)
	}
	if trace.IsEnabled() {
		trace.Logf(ctx, "tail.wire", "sse=%d socket=%d", len(wire), s.socketBytes-sent)
	}
	defer trace.StartRegion(ctx, "tail.flush").End()
	return s.flush()
}

func (s *liveResponse) Write(wire []byte) (int, error) {
	var written int
	for len(wire) > 0 {
		if s.writeCtx != nil {
			if err := s.writeCtx.Err(); err != nil {
				return written, err
			}
		}
		chunk := wire[:min(len(wire), liveWriteChunkBytes)]
		if err := s.controller.SetWriteDeadline(time.Now().Add(liveWriteTimeout)); err != nil {
			return written, fmt.Errorf("set live write deadline: %w", err)
		}
		ctx := s.writeCtx
		if ctx == nil {
			ctx = context.Background() // The gzip trailer can follow lifetime cancellation.
		}
		region := trace.StartRegion(ctx, "tail.socket-write")
		n, err := s.writer.Write(chunk)
		region.End()
		written += n
		s.socketBytes += uint64(n)
		if err != nil {
			return written, err
		}
		if n != len(chunk) {
			return written, io.ErrShortWrite
		}
		wire = wire[n:]
	}
	return written, nil
}

func (s *liveResponse) flush() error {
	if err := s.controller.SetWriteDeadline(time.Now().Add(liveWriteTimeout)); err != nil {
		return fmt.Errorf("set live flush deadline: %w", err)
	}
	if err := s.controller.Flush(); err != nil {
		return fmt.Errorf("flush live delivery: %w", err)
	}
	// An idle stream may outlive the server's ordinary WriteTimeout.
	if err := s.controller.SetWriteDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear live write deadline: %w", err)
	}
	return nil
}

func (s *liveResponse) finish(ctx context.Context) error {
	if s.compressed == nil {
		return nil
	}
	defer trace.StartRegion(ctx, "tail.gzip-finish").End()
	if err := s.compressed.Close(); err != nil {
		return fmt.Errorf("finish live compression: %w", err)
	}
	if err := s.buffered.Flush(); err != nil {
		return fmt.Errorf("write live compression trailer: %w", err)
	}
	return s.flush()
}
