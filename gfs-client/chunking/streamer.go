package chunking

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

const (
	initialBufferCap = 64 * 1024        // 64 KiB initial buffer so small files stay lightweight
	readStepBytes    = 1024 * 1024      // 1 MiB read quantum for responsive context cancellation
)

// Streamer reads from an io.Reader and yields variable-size FastCDC (or fixed-size)
// chunks in bounded O(MaxSize) memory.
type Streamer struct {
	r      io.Reader
	cfg    Config
	maskS  uint64
	maskL  uint64
	buf    []byte
	valid  int
	eof    bool
	index  int
	offset int64
}

// NewStreamer constructs a streaming chunker over r using the validated Config.
func NewStreamer(r io.Reader, cfg Config) (*Streamer, error) {
	if r == nil {
		return nil, fmt.Errorf("chunking: nil reader")
	}
	cfg = cfg.Normalized()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	var maskS, maskL uint64
	if cfg.Strategy == StrategyCDC {
		maskS, maskL = cdcMasks(cfg.AvgSize, cfg.Normalization)
	}

	initCap := int(initialBufferCap)
	if int64(initCap) > cfg.MaxSize {
		initCap = int(cfg.MaxSize)
	}

	return &Streamer{
		r:     r,
		cfg:   cfg,
		maskS: maskS,
		maskL: maskL,
		buf:   make([]byte, initCap),
	}, nil
}

// Config returns the normalized configuration active on this Streamer.
func (s *Streamer) Config() Config {
	return s.cfg
}

// NextDescriptor advances to the next chunk and returns its metadata without
// allocating a copy of the chunk payload. Returns io.EOF when the stream ends.
func (s *Streamer) NextDescriptor(ctx context.Context) (Descriptor, error) {
	desc, _, err := s.next(ctx, false)
	return desc, err
}

// Next advances to the next chunk and returns a Chunk containing an owned copy of Data.
// Returns io.EOF when the stream ends.
func (s *Streamer) Next(ctx context.Context) (Chunk, error) {
	desc, data, err := s.next(ctx, true)
	if err != nil {
		return Chunk{}, err
	}
	return Chunk{
		Index:  desc.Index,
		Offset: desc.Offset,
		Data:   data,
		Size:   desc.Size,
		Hash:   desc.Hash,
	}, nil
}

func (s *Streamer) next(ctx context.Context, copyData bool) (Descriptor, []byte, error) {
	targetWindow := int(s.cfg.MaxSize)
	if s.cfg.Strategy == StrategyFixed {
		targetWindow = int(s.cfg.AvgSize)
	}

	for !s.eof && s.valid < targetWindow {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return Descriptor{}, nil, err
			}
		}

		// Grow reusable buffer lazily up to targetWindow.
		if s.valid == len(s.buf) && len(s.buf) < targetWindow {
			newCap := len(s.buf) * 2
			if newCap < int(initialBufferCap) {
				newCap = int(initialBufferCap)
			}
			if newCap > targetWindow {
				newCap = targetWindow
			}
			grown := make([]byte, newCap)
			copy(grown, s.buf[:s.valid])
			s.buf = grown
		}

		readEnd := s.valid + readStepBytes
		if readEnd > len(s.buf) {
			readEnd = len(s.buf)
		}

		n, err := s.r.Read(s.buf[s.valid:readEnd])
		if n > 0 {
			s.valid += n
		}
		if err == io.EOF {
			s.eof = true
			break
		}
		if err != nil {
			return Descriptor{}, nil, fmt.Errorf("chunking: read error at offset %d: %w", s.offset+int64(s.valid), err)
		}
	}

	if s.valid == 0 {
		return Descriptor{}, nil, io.EOF
	}

	var cut int
	switch s.cfg.Strategy {
	case StrategyFixed:
		cut = s.valid
		if cut > int(s.cfg.AvgSize) {
			cut = int(s.cfg.AvgSize)
		}
	default:
		cut = findCDCCutPoint(
			s.buf[:s.valid],
			int(s.cfg.MinSize),
			int(s.cfg.AvgSize),
			int(s.cfg.MaxSize),
			s.maskS,
			s.maskL,
		)
	}

	chunkSlice := s.buf[:cut]
	sum := sha256.Sum256(chunkSlice)
	hashHex := hex.EncodeToString(sum[:])

	var owned []byte
	if copyData {
		owned = make([]byte, cut)
		copy(owned, chunkSlice)
	}

	desc := Descriptor{
		Index:  s.index,
		Offset: s.offset,
		Size:   int64(cut),
		Hash:   hashHex,
	}

	// Shift remaining buffered bytes to the front for the next window.
	if cut < s.valid {
		copy(s.buf, s.buf[cut:s.valid])
	}
	s.valid -= cut
	s.offset += int64(cut)
	s.index++

	return desc, owned, nil
}
