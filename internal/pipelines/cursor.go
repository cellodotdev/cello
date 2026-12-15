package pipelines

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/cellodotdev/cello/internal/platform/httpx"
)

// encodeCursor returns the opaque page cursor for v: URL-safe base64 of its JSON.
func encodeCursor(v any) string {
	raw, _ := json.Marshal(v) // v is a struct of integers, strings and times; Marshal cannot fail
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeCursor reads a cursor produced by encodeCursor into v and rejects any other JSON.
func decodeCursor(s string, v any) error {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return fmt.Errorf("pipelines: decode cursor: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("pipelines: decode cursor: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("pipelines: decode cursor: trailing data")
	}
	return nil
}

// runCursor is the position after which the next page of GET /v1/runs starts.
type runCursor struct {
	StartedAt time.Time `json:"s"`
	ID        string    `json:"i"`
}

// runPosition decodes a runs cursor and checks that it names a position.
func runPosition(s string) (RunPosition, error) {
	var c runCursor
	if err := decodeCursor(s, &c); err != nil {
		return RunPosition{}, err
	}
	if c.StartedAt.IsZero() || !httpx.IsUUID(c.ID) {
		return RunPosition{}, fmt.Errorf("pipelines: decode cursor: incomplete position")
	}
	return RunPosition(c), nil
}

// taskPosition decodes a task list cursor; both fields must be present and fit the integer columns.
func taskPosition(s string) (TaskPosition, error) {
	var c struct {
		StageIndex *int64 `json:"s"`
		BatchIndex *int64 `json:"b"`
	}
	if err := decodeCursor(s, &c); err != nil {
		return TaskPosition{}, err
	}
	if c.StageIndex == nil || c.BatchIndex == nil || *c.StageIndex < 0 || *c.BatchIndex < 0 ||
		*c.StageIndex > math.MaxInt32 || *c.BatchIndex > math.MaxInt32 {
		return TaskPosition{}, errors.New("pipelines: decode cursor: position out of range")
	}
	return TaskPosition{StageIndex: int(*c.StageIndex), BatchIndex: int(*c.BatchIndex)}, nil
}
