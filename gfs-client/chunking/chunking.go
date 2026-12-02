package chunking

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// Descriptor holds content-defined metadata for a single chunk without retaining payload bytes in RAM.
type Descriptor struct {
	Index  int
	Offset int64
	Size   int64
	Hash   string
}

// Chunk represents a single chunk with both metadata and in-memory payload bytes.
type Chunk struct {
	Index  int
	Offset int64
	Data   []byte
	Size   int64
	Hash   string
}

// Descriptor returns the lightweight Descriptor for a Chunk.
func (c Chunk) Descriptor() Descriptor {
	return Descriptor{
		Index:  c.Index,
		Offset: c.Offset,
		Size:   c.Size,
		Hash:   c.Hash,
	}
}

// HashBytes computes the lowercase hex-encoded SHA-256 digest of data.
func HashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// VerifyHash checks whether data matches expectedHex (case-insensitive SHA-256 hex digest).
func VerifyHash(data []byte, expectedHex string) bool {
	expected := strings.ToLower(strings.TrimSpace(expectedHex))
	if len(expected) != sha256.Size*2 {
		return false
	}
	actual := HashBytes(data)
	return subtle.ConstantTimeCompare([]byte(actual), []byte(expected)) == 1
}

// ScanReader streams r and returns ordered chunk Descriptors using bounded O(MaxSize) memory.
func ScanReader(ctx context.Context, r io.Reader, cfg Config) ([]Descriptor, error) {
	streamer, err := NewStreamer(r, cfg)
	if err != nil {
		return nil, err
	}

	var descriptors []Descriptor
	for {
		desc, err := streamer.NextDescriptor(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		descriptors = append(descriptors, desc)
	}

	if len(descriptors) == 0 {
		return nil, ErrEmptyInput
	}
	return descriptors, nil
}

// ScanFile scans filePath and returns ordered chunk Descriptors without holding the
// entire file in memory. Ideal for multi-GB files prior to Master registration.
func ScanFile(ctx context.Context, filePath string, cfg Config) ([]Descriptor, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to stat file %q: %w", filePath, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot chunk directory %q", filePath)
	}
	if info.Size() == 0 {
		return nil, ErrEmptyInput
	}

	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %q: %w", filePath, err)
	}
	defer file.Close()

	return ScanReader(ctx, file, cfg)
}

// sectionReadCloser wraps an *os.File and an *io.SectionReader bounded to one chunk range.
type sectionReadCloser struct {
	*io.SectionReader
	file *os.File
}

func (s *sectionReadCloser) Close() error {
	return s.file.Close()
}

// OpenChunkReader opens an independent ReadCloser positioned strictly at [desc.Offset, desc.Offset+desc.Size).
// Safe to call concurrently from multiple upload workers on the same filePath.
func OpenChunkReader(filePath string, desc Descriptor) (io.ReadCloser, error) {
	if desc.Offset < 0 || desc.Size <= 0 {
		return nil, fmt.Errorf("chunking: invalid descriptor range offset=%d size=%d", desc.Offset, desc.Size)
	}
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %q for chunk %d: %w", filePath, desc.Index, err)
	}
	return &sectionReadCloser{
		SectionReader: io.NewSectionReader(file, desc.Offset, desc.Size),
		file:          file,
	}, nil
}

// ReadChunkSection reads and SHA-256-verifies a single chunk slice from disk.
// Detects concurrent local file mutation (TOCTOU) before corrupt bytes are uploaded.
func ReadChunkSection(filePath string, desc Descriptor) ([]byte, error) {
	rc, err := OpenChunkReader(filePath, desc)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	buf := make([]byte, desc.Size)
	n, err := io.ReadFull(rc, buf)
	if err != nil {
		return nil, fmt.Errorf("failed to read chunk %d (offset=%d, size=%d, got=%d): %w",
			desc.Index, desc.Offset, desc.Size, n, err)
	}
	if desc.Hash != "" && !VerifyHash(buf, desc.Hash) {
		return nil, fmt.Errorf("local file %q modified during upload: chunk %d hash mismatch", filePath, desc.Index)
	}
	return buf, nil
}

// ChunkReaderWithConfig splits r into in-memory Chunks according to cfg.
func ChunkReaderWithConfig(ctx context.Context, r io.Reader, cfg Config) ([]Chunk, error) {
	streamer, err := NewStreamer(r, cfg)
	if err != nil {
		return nil, err
	}

	var chunks []Chunk
	for {
		ch, err := streamer.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		chunks = append(chunks, ch)
	}
	if len(chunks) == 0 {
		return nil, ErrEmptyInput
	}
	return chunks, nil
}

// ChunkFileWithConfig splits filePath into in-memory Chunks using cfg.
func ChunkFileWithConfig(ctx context.Context, filePath string, cfg Config) ([]Chunk, error) {
	info, err := os.Stat(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to stat file %q: %w", filePath, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot chunk directory %q", filePath)
	}
	if info.Size() == 0 {
		return nil, ErrEmptyInput
	}

	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %q: %w", filePath, err)
	}
	defer file.Close()

	return ChunkReaderWithConfig(ctx, file, cfg)
}

// ChunkFile splits filePath into Content-Defined Chunks (or SHARDFS_* env-configured strategy),
// preserving full API compatibility with legacy callers.
func ChunkFile(filePath string) ([]Chunk, error) {
	cfg, err := ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	return ChunkFileWithConfig(context.Background(), filePath, cfg)
}
