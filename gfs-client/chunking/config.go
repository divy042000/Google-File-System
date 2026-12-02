package chunking

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

const (
	KiB int64 = 1024
	MiB int64 = 1024 * KiB

	// ChunkSize preserves backward compatibility for callers referencing chunking.ChunkSize.
	ChunkSize = 64 * 1024 * 1024 // 64 MiB

	// GFS-scale Content-Defined Chunking defaults (Min 16 MiB / Avg 64 MiB / Max 128 MiB).
	DefaultMinChunkSize int64 = 16 * MiB
	DefaultAvgChunkSize int64 = 64 * MiB
	DefaultMaxChunkSize int64 = 128 * MiB

	// Guard bounds for custom configurations.
	AbsoluteMinChunkSize int64 = 64
	AbsoluteMaxChunkSize int64 = 256 * MiB

	// DefaultNormalization uses FastCDC two-level normalization (NC-2).
	DefaultNormalization = 2
)

var (
	ErrEmptyInput       = errors.New("chunking: cannot chunk empty (0-byte) input")
	ErrInvalidStrategy  = errors.New("chunking: unsupported chunking strategy (expected 'cdc' or 'fixed')")
	ErrInvalidSizeRange = errors.New("chunking: invalid chunk size bounds")
)

// Strategy identifies how chunk boundaries are determined.
type Strategy string

const (
	// StrategyCDC cuts chunks on content-defined rolling-hash boundaries (Normalized FastCDC).
	StrategyCDC Strategy = "cdc"
	// StrategyFixed cuts chunks at fixed byte offsets of AvgSize.
	StrategyFixed Strategy = "fixed"
)

// ParseStrategy parses a strategy name case-insensitively.
func ParseStrategy(raw string) (Strategy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "cdc", "fastcdc", "content":
		return StrategyCDC, nil
	case "fixed", "static":
		return StrategyFixed, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidStrategy, raw)
	}
}

// Config controls chunk boundary generation.
type Config struct {
	Strategy      Strategy
	MinSize       int64
	AvgSize       int64
	MaxSize       int64
	Normalization int
}

// DefaultConfig returns the production FastCDC profile (16 MiB / 64 MiB / 128 MiB, NC-2).
func DefaultConfig() Config {
	return Config{
		Strategy:      StrategyCDC,
		MinSize:       DefaultMinChunkSize,
		AvgSize:       DefaultAvgChunkSize,
		MaxSize:       DefaultMaxChunkSize,
		Normalization: DefaultNormalization,
	}
}

// FixedConfig returns a fixed-size chunker configuration for the given chunk size in bytes.
func FixedConfig(chunkSize int64) Config {
	if chunkSize <= 0 {
		chunkSize = DefaultAvgChunkSize
	}
	return Config{
		Strategy: StrategyFixed,
		MinSize:  chunkSize,
		AvgSize:  chunkSize,
		MaxSize:  chunkSize,
	}
}

// ConfigFromEnv loads DefaultConfig and applies any SHARDFS_* environment overrides.
//
// Supported environment variables:
//   - SHARDFS_CHUNKER ("cdc" | "fixed")
//   - SHARDFS_MIN_CHUNK_BYTES
//   - SHARDFS_AVG_CHUNK_BYTES
//   - SHARDFS_MAX_CHUNK_BYTES
//   - SHARDFS_CDC_NORM (0..3)
func ConfigFromEnv() (Config, error) {
	cfg := DefaultConfig()

	if raw := strings.TrimSpace(os.Getenv("SHARDFS_CHUNKER")); raw != "" {
		strategy, err := ParseStrategy(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.Strategy = strategy
	}

	parsePositiveInt64 := func(envKey string, dst *int64) error {
		raw := strings.TrimSpace(os.Getenv(envKey))
		if raw == "" {
			return nil
		}
		val, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || val <= 0 {
			return fmt.Errorf("chunking: invalid %s=%q", envKey, raw)
		}
		*dst = val
		return nil
	}

	if err := parsePositiveInt64("SHARDFS_MIN_CHUNK_BYTES", &cfg.MinSize); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt64("SHARDFS_AVG_CHUNK_BYTES", &cfg.AvgSize); err != nil {
		return Config{}, err
	}
	if err := parsePositiveInt64("SHARDFS_MAX_CHUNK_BYTES", &cfg.MaxSize); err != nil {
		return Config{}, err
	}

	if raw := strings.TrimSpace(os.Getenv("SHARDFS_CDC_NORM")); raw != "" {
		norm, err := strconv.Atoi(raw)
		if err != nil {
			return Config{}, fmt.Errorf("chunking: invalid SHARDFS_CDC_NORM=%q", raw)
		}
		cfg.Normalization = norm
	}

	if cfg.Strategy == StrategyFixed {
		cfg.MinSize = cfg.AvgSize
		cfg.MaxSize = cfg.AvgSize
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Normalized returns a copy of Config with zero-valued fields populated with safe defaults.
func (c Config) Normalized() Config {
	out := c
	if out.Strategy == "" {
		out.Strategy = StrategyCDC
	}
	if out.Strategy == StrategyFixed {
		if out.AvgSize <= 0 {
			out.AvgSize = DefaultAvgChunkSize
		}
		out.MinSize = out.AvgSize
		out.MaxSize = out.AvgSize
		return out
	}
	if out.AvgSize <= 0 && out.MinSize <= 0 && out.MaxSize <= 0 {
		out.MinSize = DefaultMinChunkSize
		out.AvgSize = DefaultAvgChunkSize
		out.MaxSize = DefaultMaxChunkSize
	} else {
		if out.AvgSize <= 0 {
			if out.MinSize > 0 {
				out.AvgSize = out.MinSize * 4
			} else {
				out.AvgSize = DefaultAvgChunkSize
			}
		}
		if out.MinSize <= 0 {
			out.MinSize = out.AvgSize / 4
		}
		if out.MaxSize <= 0 {
			out.MaxSize = out.AvgSize * 2
		}
	}
	if out.Normalization == 0 && c.Normalization == 0 {
		// Keep explicit 0 only when callers opt out; DefaultConfig sets 2.
		// If Config{} literal was passed, apply DefaultNormalization.
		if c.MinSize == 0 && c.AvgSize == 0 && c.MaxSize == 0 {
			out.Normalization = DefaultNormalization
		}
	}
	return out
}

// Validate checks that all chunking parameters satisfy safety and algorithmic invariants.
func (c Config) Validate() error {
	switch c.Strategy {
	case StrategyCDC:
		if c.MinSize < AbsoluteMinChunkSize {
			return fmt.Errorf("%w: min size (%d) must be >= %d bytes", ErrInvalidSizeRange, c.MinSize, AbsoluteMinChunkSize)
		}
		if c.MinSize >= c.AvgSize {
			return fmt.Errorf("%w: min size (%d) must be strictly less than avg size (%d) for CDC", ErrInvalidSizeRange, c.MinSize, c.AvgSize)
		}
		if c.AvgSize >= c.MaxSize {
			return fmt.Errorf("%w: avg size (%d) must be strictly less than max size (%d) for CDC", ErrInvalidSizeRange, c.AvgSize, c.MaxSize)
		}
		if c.MaxSize > AbsoluteMaxChunkSize {
			return fmt.Errorf("%w: max size (%d) exceeds transport ceiling (%d bytes)", ErrInvalidSizeRange, c.MaxSize, AbsoluteMaxChunkSize)
		}
		if c.Normalization < 0 || c.Normalization > 3 {
			return fmt.Errorf("chunking: normalization level (%d) must be between 0 and 3", c.Normalization)
		}
		return nil

	case StrategyFixed:
		if c.AvgSize < AbsoluteMinChunkSize || c.AvgSize > AbsoluteMaxChunkSize {
			return fmt.Errorf("%w: fixed chunk size (%d) must be between %d and %d bytes",
				ErrInvalidSizeRange, c.AvgSize, AbsoluteMinChunkSize, AbsoluteMaxChunkSize)
		}
		return nil

	default:
		return fmt.Errorf("%w: %q", ErrInvalidStrategy, c.Strategy)
	}
}
