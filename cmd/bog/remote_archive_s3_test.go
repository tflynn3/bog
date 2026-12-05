package main

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

func TestArchiveS3Signature(t *testing.T) {
	// AWS S3's published SigV4 example for a ranged GET of /test.txt.
	archive := &s3Archive{
		key: "AKIAIOSFODNN7EXAMPLE", secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		region: "us-east-1",
	}
	req := httptest.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	req.Header.Set("Range", "bytes=0-9")
	empty := sha256.Sum256(nil)
	archive.sign(req, hex.EncodeToString(empty[:]), time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	const want = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("authorization = %q, want %q", got, want)
	}
}

func TestArchiveS3RangeValidation(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	for _, tc := range []struct {
		name, contentRange, body string
		status                   int
		ok                       bool
	}{
		{"verified interval", "bytes 3-5/6", "def", 206, true},
		{"full response", "bytes 3-5/6", "def", 200, false},
		{"shifted interval", "bytes 2-4/6", "cde", 206, false},
		{"wrong object size", "bytes 3-5/7", "def", 206, false},
		{"unspecified size", "bytes 3-5/*", "def", 206, false},
		{"short response", "bytes 3-5/6", "de", 206, false},
		{"oversized response", "bytes 3-5/6", "defg", 206, false},
		{"missing object", "", "", 404, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if got := r.Header.Get("Range"); got != "bytes=3-5" {
					t.Errorf("range = %q", got)
				}
				w.Header().Set("Content-Range", tc.contentRange)
				w.Header().Set("Content-Length", strconv.Itoa(len(tc.body)))
				w.WriteHeader(tc.status)
				if _, err := w.Write([]byte(tc.body)); err != nil {
					t.Errorf("write range: %v", err)
				}
			}))
			defer server.Close()
			a, err := newS3Archive(server.URL + "/a/prefix")
			if err != nil {
				t.Fatal(err)
			}
			var b [3]byte
			err = a.ReadRange(t.Context(), sha256.Sum256([]byte("abcdef")), 6, 3, b[:])
			if (err == nil) != tc.ok || tc.ok && string(b[:]) != tc.body {
				t.Fatalf("range returned %q, %v", b, err)
			}
		})
	}
}
