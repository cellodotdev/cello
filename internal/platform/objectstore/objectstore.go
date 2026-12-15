// Package objectstore stores payloads in an S3-compatible object store (RustFS in dev).
package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// ErrNotFound is returned by Get for a key that has no object.
var ErrNotFound = errors.New("objectstore: object not found")

// Config says where the bucket is and how to sign requests.
type Config struct {
	Endpoint        string // host:port, without a scheme
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	Region          string
	UseTLS          bool
}

// Client reads and writes objects of one bucket.
type Client struct {
	client *minio.Client
	bucket string
}

// New returns a Client for cfg. It does not contact the store.
func New(cfg Config) (*Client, error) {
	c, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
		Secure: cfg.UseTLS,
		Region: cfg.Region,
		// Path-style addressing works with every S3-compatible store reached by host:port or service name.
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, fmt.Errorf("objectstore: new client: %w", err)
	}
	return &Client{client: c, bucket: cfg.Bucket}, nil
}

// Put stores the size bytes of r under key as application/json, replacing an existing object.
func (c *Client) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := c.client.PutObject(ctx, c.bucket, key, r, size, minio.PutObjectOptions{ContentType: "application/json"})
	if err != nil {
		return fmt.Errorf("objectstore: put %s: %w", key, err)
	}
	return nil
}

// Get opens the object under key and returns it with its size. The caller closes the reader.
// It returns ErrNotFound when the key has no object.
func (c *Client) Get(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	obj, err := c.client.GetObject(ctx, c.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("objectstore: get %s: %w", key, err)
	}
	// GetObject is lazy: a missing key shows on the first Stat.
	info, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			return nil, 0, ErrNotFound
		}
		return nil, 0, fmt.Errorf("objectstore: get %s: %w", key, err)
	}
	return obj, info.Size, nil
}

// Delete removes the object under key. A key without an object is not an error.
func (c *Client) Delete(ctx context.Context, key string) error {
	if err := c.client.RemoveObject(ctx, c.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("objectstore: delete %s: %w", key, err)
	}
	return nil
}
