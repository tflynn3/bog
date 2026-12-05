package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"bog/internal/history"
)

type s3Archive struct {
	endpoint *url.URL
	identity [sha256.Size]byte
	key      string
	secret   string
	token    string
	region   string
	client   *http.Client
}

func newS3Archive(raw string) (*s3Archive, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("archive-url requires an HTTP(S) endpoint and a path-style bucket")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	if u.Path == "" || path.Clean(u.Path) != u.Path || strings.HasPrefix(u.Path, "//") {
		return nil, errors.New("archive-url requires a canonical bucket and optional prefix")
	}
	u.Host = strings.ToLower(u.Host)
	u.RawPath = s3Path(u.Path)
	a := &s3Archive{
		endpoint: u, identity: sha256.Sum256([]byte(u.String())),
		key: os.Getenv("AWS_ACCESS_KEY_ID"), secret: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		token: os.Getenv("AWS_SESSION_TOKEN"), region: os.Getenv("AWS_REGION"),
		client: &http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
	if a.region == "" {
		a.region = os.Getenv("AWS_DEFAULT_REGION")
	}
	if a.region == "" {
		a.region = "us-east-1"
	}
	if a.key == "" || a.secret == "" {
		return nil, errors.New("archive-url requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	return a, nil
}

func (a *s3Archive) Identity() [sha256.Size]byte { return a.identity }

func (a *s3Archive) Put(ctx context.Context, digest [sha256.Size]byte, data []byte) (err error) {
	req, err := a.request(ctx, http.MethodPut, digest, data)
	if err != nil {
		return err
	}
	req.Header.Set("If-None-Match", "*")
	a.sign(req, hex.EncodeToString(digest[:]), time.Now())
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	// Drain ordinary S3 replies for connection reuse while bounding bytes
	// from an endpoint that returns an unexpected error document.
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 8<<10)); err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("archive PUT returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (a *s3Archive) ReadRange(ctx context.Context, digest [sha256.Size]byte, size, offset int64, dst []byte) (err error) {
	if len(dst) == 0 || len(dst) > history.ArchiveRangeSize || offset < 0 || offset > size || int64(len(dst)) > size-offset {
		return os.ErrInvalid
	}
	req, err := a.request(ctx, http.MethodGet, digest, nil)
	if err != nil {
		return err
	}
	interval := strconv.FormatInt(offset, 10) + "-" + strconv.FormatInt(offset+int64(len(dst))-1, 10)
	req.Header.Set("Range", "bytes="+interval)
	req.Header.Set("Accept-Encoding", "identity")
	empty := sha256.Sum256(nil)
	a.sign(req, hex.EncodeToString(empty[:]), time.Now())
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("archive range GET returned HTTP %d", resp.StatusCode)
	}
	if resp.Header.Get("Content-Range") != "bytes "+interval+"/"+strconv.FormatInt(size, 10) ||
		(resp.ContentLength >= 0 && resp.ContentLength != int64(len(dst))) ||
		(resp.Header.Get("Content-Encoding") != "" && resp.Header.Get("Content-Encoding") != "identity") {
		return errors.New("archive returned wrong range or object size")
	}
	if _, err := io.ReadFull(resp.Body, dst); err != nil {
		return err
	}
	var extra [1]byte
	switch _, err := io.ReadFull(resp.Body, extra[:]); err {
	case io.EOF:
		return nil
	case nil:
		return errors.New("archive range body exceeds declared interval")
	default:
		return err
	}
}

func (a *s3Archive) request(ctx context.Context, method string, digest [sha256.Size]byte, data []byte) (*http.Request, error) {
	u := *a.endpoint
	u.Path += "/" + hex.EncodeToString(digest[:])
	u.RawPath = s3Path(u.Path)
	if method == http.MethodPut {
		// A transport may finish closing the request body after Do
		// returns. The offloader can immediately reuse its read buffer.
		return http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(bytes.Clone(data)))
	}
	return http.NewRequestWithContext(ctx, method, u.String(), nil)
}

func s3Path(p string) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(p) {
		c := p[i]
		if c == '/' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' ||
			c >= '0' && c <= '9' || strings.ContainsRune("-._~", rune(c)) {
			b.WriteByte(c)
			continue
		}
		b.WriteByte('%')
		b.WriteByte(hexDigits[c>>4])
		b.WriteByte(hexDigits[c&15])
	}
	return b.String()
}

func (a *s3Archive) sign(req *http.Request, payload string, now time.Time) {
	now = now.UTC()
	date, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	if a.token != "" {
		req.Header.Set("X-Amz-Security-Token", a.token)
	}
	names := []string{"host"}
	for _, name := range []string{"if-none-match", "range", "x-amz-content-sha256", "x-amz-date", "x-amz-security-token"} {
		if req.Header.Get(name) != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var headers strings.Builder
	for _, name := range names {
		value := req.Header.Get(name)
		if name == "host" {
			value = req.URL.Host
		}
		fmt.Fprintf(&headers, "%s:%s\n", name, strings.Join(strings.Fields(value), " "))
	}
	signed := strings.Join(names, ";")
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), "", headers.String(), signed, payload}, "\n")
	scope := date + "/" + a.region + "/s3/aws4_request"
	toSign := fmt.Sprintf("AWS4-HMAC-SHA256\n%s\n%s\n%x", stamp, scope, sha256.Sum256([]byte(canonical)))
	key := s3HMAC([]byte("AWS4"+a.secret), date)
	key = s3HMAC(s3HMAC(s3HMAC(key, a.region), "s3"), "aws4_request")
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%x",
		a.key, scope, signed, s3HMAC(key, toSign)))
}

func s3HMAC(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	// hash.Hash.Write always returns nil.
	h.Write([]byte(value))
	return h.Sum(nil)
}
