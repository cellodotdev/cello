//go:build integration

package objectstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// testClient returns a Client for the store named by S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY_ID,
// S3_SECRET_ACCESS_KEY and S3_USE_TLS, creating the bucket when it is missing.
func testClient(t *testing.T) *Client {
	t.Helper()
	cfg := Config{
		Endpoint:        os.Getenv("S3_ENDPOINT"),
		Bucket:          os.Getenv("S3_BUCKET"),
		AccessKeyID:     os.Getenv("S3_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("S3_SECRET_ACCESS_KEY"),
		Region:          "us-east-1",
		UseTLS:          os.Getenv("S3_USE_TLS") != "false",
	}
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		t.Fatal("S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required for integration tests")
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	exists, err := c.client.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		t.Fatal(err)
	}
	if !exists {
		if err := c.client.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: cfg.Region}); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func TestPutGetDelete(t *testing.T) {
	c := testClient(t)
	ctx := t.Context()
	key := "itest/" + strings.ReplaceAll(t.Name(), "/", "-")
	t.Cleanup(func() { _ = c.Delete(context.Background(), key) })
	body := `{"payload":"` + strings.Repeat("x", 1<<20) + `"}`

	if err := c.Put(ctx, key, strings.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}
	r, size, err := c.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil || size != int64(len(body)) || !bytes.Equal(got, []byte(body)) {
		t.Fatalf("Get returned %d bytes (size %d), err %v; want the %d bytes put", len(got), size, err, len(body))
	}

	// Put replaces the object.
	if err := c.Put(ctx, key, strings.NewReader("[1]"), 3); err != nil {
		t.Fatal(err)
	}
	r, size, err = c.Get(ctx, key)
	if err != nil || size != 3 {
		t.Fatalf("Get after the second Put: size %d, err %v", size, err)
	}
	_ = r.Close()

	if err := c.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Get(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete = %v, want ErrNotFound", err)
	}
	if err := c.Delete(ctx, key); err != nil {
		t.Fatalf("Delete of a missing key = %v, want nil", err)
	}
}

func TestGetMissingKey(t *testing.T) {
	c := testClient(t)
	if _, _, err := c.Get(t.Context(), "itest/never-written"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get of a missing key = %v, want ErrNotFound", err)
	}
}
