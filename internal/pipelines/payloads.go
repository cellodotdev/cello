package pipelines

import (
	"context"
	"io"
)

// PayloadStore holds payloads passed by reference. *objectstore.Client implements it.
type PayloadStore interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, int64, error)
	Delete(ctx context.Context, key string) error
}
