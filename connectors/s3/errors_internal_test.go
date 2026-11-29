// In-package (rather than s3_test) because the error classifiers being tested
// are unexported, and in-process (rather than against MinIO) because the whole
// point is which error shape S3's SDK produces for which condition — something
// the classifier can be tested against synthetically.
package s3

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/deziss/movexa/pkg/connector"
)

func TestIsNotFoundErr(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"wrapped nil", fmt.Errorf("context: %w", error(nil)), false},
		{"generic error", errors.New("connection refused"), false},
		{"types.NoSuchKey", &types.NoSuchKey{}, true},
		{"types.NotFound", &types.NotFound{}, true},
		{"404 ResponseError", &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 404}},
			Err:      errors.New("operation error S3: HeadObject"),
		}, true},
		{"403 ResponseError", &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 403}},
			Err:      errors.New("operation error S3: HeadObject"),
		}, false},
		{"500 ResponseError", &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 500}},
			Err:      errors.New("operation error S3: HeadObject"),
		}, false},
		{"wrapped NoSuchKey", fmt.Errorf("some context: %w", &types.NoSuchKey{}), true},
		{"NoSuchUpload is NOT NotFound", &types.NoSuchUpload{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isNotFoundErr(tc.err); got != tc.want {
				t.Fatalf("isNotFoundErr(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestIsNoSuchUploadErr(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"generic error", errors.New("some transient error"), false},
		{"types.NoSuchUpload", &types.NoSuchUpload{}, true},
		{"404 ResponseError", &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 404}},
			Err:      errors.New("operation error S3: ListParts"),
		}, true},
		{"400 ResponseError", &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: 400}},
			Err:      errors.New("operation error S3: ListParts"),
		}, false},
		{"wrapped NoSuchUpload", fmt.Errorf("wrap: %w", &types.NoSuchUpload{}), true},
		{"NoSuchKey is NOT NoSuchUpload", &types.NoSuchKey{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isNoSuchUploadErr(tc.err); got != tc.want {
				t.Fatalf("isNoSuchUploadErr(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// The real end-to-end proof that ListParts returns connector.ErrNotFound for a
// gone upload is TestAbortUploadDiscardsUpload in s3_test.go (live MinIO, runs
// in CI). What could not be verified locally is only the classifier's
// discrimination between error shapes, which TestIsNoSuchUploadErr covers.

// TestListPartsReportsGoneUploadAsErrNotFound drives the real
// Session.ListParts against an httptest server that answers exactly the way S3
// does for an upload that no longer exists, and asserts the connector's side of
// the contract the engine depends on: connector.ErrNotFound, so
// reconcileMultipartItem restarts the item cleanly instead of failing it.
//
// This is not redundant with the classifier tests above. Those prove
// isNoSuchUploadErr recognises each shape; only this proves that the SDK
// actually produces one of those shapes for a real 404/NoSuchUpload response
// and that ListParts is the function that translates it. It runs wherever the
// suite runs, unlike the MinIO-backed test.
func TestListPartsReportsGoneUploadAsErrNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawQuery, "uploadId=") {
			http.Error(w, "unexpected request "+r.URL.RequestURI(), http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		// Verbatim shape of S3's ListParts 404 for a reaped or aborted upload.
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchUpload</Code><Message>The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.</Message><UploadId>gone-upload-id</UploadId><RequestId>TESTREQ</RequestId></Error>`)
	}))
	defer srv.Close()

	sess, err := New().Open(t.Context(), connector.Endpoint{
		Scheme: "s3",
		Host:   "movexa-test",
		Params: map[string]string{
			"endpoint":   srv.URL,
			"path_style": "true",
			"region":     "us-east-1",
			"access_key": "test",
			"secret_key": "test",
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	_, err = sess.(connector.MultipartResumer).ListParts(t.Context(), "some/key", "gone-upload-id")
	if !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("ListParts on a gone upload = %v, want an error wrapping connector.ErrNotFound", err)
	}
}

// TestListPartsPropagatesOtherFailures is the other half, and the one that
// keeps the change safe: a transient or unexpected failure must NOT be reported
// as "gone", because the engine reads ErrNotFound as licence to re-transfer the
// object from scratch. A 5xx misread as a missing upload would silently turn a
// blip into a full re-copy of a multi-gigabyte item.
func TestListPartsPropagatesOtherFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "slow down", http.StatusTooManyRequests)
	}))
	defer srv.Close()

	sess, err := New().Open(t.Context(), connector.Endpoint{
		Scheme: "s3",
		Host:   "movexa-test",
		Params: map[string]string{
			"endpoint":   srv.URL,
			"path_style": "true",
			"region":     "us-east-1",
			"access_key": "test",
			"secret_key": "test",
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer sess.Close()

	_, err = sess.(connector.MultipartResumer).ListParts(t.Context(), "some/key", "some-upload-id")
	if err == nil {
		t.Fatal("ListParts against a 429-only endpoint succeeded, want an error")
	}
	if errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("a throttling response was reported as ErrNotFound (%v) — resume would needlessly re-copy the whole object", err)
	}
}
