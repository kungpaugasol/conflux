package exact

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

// ErrMiss indicates that no cached entry exists for a key.
var ErrMiss = errors.New("cache: miss")

// ResponseData is the stored final assistant message.
type ResponseData struct {
	ID           string `json:"id,omitempty"`
	Object       string `json:"object,omitempty"`
	Created      int64  `json:"created,omitempty"`
	Model        string `json:"model,omitempty"`
	Role         string `json:"role,omitempty"`
	Content      string `json:"content"`
	FinishReason string `json:"finish_reason,omitempty"`
}

// Entry is the stored cache value: response + served model + usage + timestamp.
type Entry struct {
	Response    ResponseData     `json:"response"`
	ServedModel string           `json:"served_model"`
	Usage       interfaces.Usage `json:"usage"`
	CreatedAt   time.Time        `json:"created_at"`
}

// NewEntry builds an immutable cache entry from a completed response.
func NewEntry(resp *interfaces.Response, servedModel string, createdAt time.Time) *Entry {
	if resp == nil {
		resp = &interfaces.Response{}
	}
	if servedModel == "" {
		servedModel = resp.Model
	}
	role := resp.Role
	if role == "" {
		role = "assistant"
	}
	finish := resp.FinishReason
	if finish == "" {
		finish = "stop"
	}
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}
	return &Entry{
		Response: ResponseData{
			ID:           resp.ID,
			Object:       resp.Object,
			Created:      resp.Created,
			Model:        servedModel,
			Role:         role,
			Content:      resp.Content,
			FinishReason: finish,
		},
		ServedModel: servedModel,
		Usage:       resp.Usage,
		CreatedAt:   createdAt,
	}
}

// ToResponse converts an entry back into a provider response.
func (e *Entry) ToResponse() *interfaces.Response {
	if e == nil {
		return nil
	}
	model := e.ServedModel
	if model == "" {
		model = e.Response.Model
	}
	role := e.Response.Role
	if role == "" {
		role = "assistant"
	}
	finish := e.Response.FinishReason
	if finish == "" {
		finish = "stop"
	}
	return &interfaces.Response{
		ID:           e.Response.ID,
		Object:       e.Response.Object,
		Created:      e.Response.Created,
		Model:        model,
		Role:         role,
		Content:      e.Response.Content,
		FinishReason: finish,
		Usage:        e.Usage,
	}
}

// EncodeEntry JSON-encodes and gzip-compresses an entry.
func EncodeEntry(entry *Entry) ([]byte, error) {
	if entry == nil {
		return nil, fmt.Errorf("cache: nil entry")
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	writer, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	writer.ModTime = time.Time{}
	if _, err := writer.Write(raw); err != nil {
		_ = writer.Close()
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeEntry decompresses and decodes a stored entry.
func DecodeEntry(data []byte) (*Entry, error) {
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	raw, err := io.ReadAll(io.LimitReader(reader, 64<<20))
	if err != nil {
		return nil, err
	}
	var entry Entry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return nil, err
	}
	if entry.ServedModel == "" && entry.Response.Model == "" {
		return nil, fmt.Errorf("cache: entry missing served model")
	}
	return &entry, nil
}

// EntrySize returns the uncompressed JSON size of an entry.
func EntrySize(entry *Entry) (int, error) {
	if entry == nil {
		return 0, fmt.Errorf("cache: nil entry")
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return 0, err
	}
	return len(raw), nil
}
