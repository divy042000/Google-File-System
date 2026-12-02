package chunking

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func deterministicBytes(size int, seed int64) []byte {
	rng := rand.New(rand.NewSource(seed))
	buf := make([]byte, size)
	_, _ = rng.Read(buf)
	return buf
}

func TestDefaultConfigAndValidation(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Strategy != StrategyCDC {
		t.Fatalf("expected default strategy %q, got %q", StrategyCDC, cfg.Strategy)
	}
	if cfg.MinSize != 16*MiB || cfg.AvgSize != 64*MiB || cfg.MaxSize != 128*MiB {
		t.Fatalf("unexpected default sizes: min=%d avg=%d max=%d", cfg.MinSize, cfg.AvgSize, cfg.MaxSize)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config failed validation: %v", err)
	}

	invalidCases := []Config{
		{Strategy: "unknown", MinSize: 1024, AvgSize: 4096, MaxSize: 8192},
		{Strategy: StrategyCDC, MinSize: 32, AvgSize: 1024, MaxSize: 4096},
		{Strategy: StrategyCDC, MinSize: 4096, AvgSize: 4096, MaxSize: 8192},
		{Strategy: StrategyCDC, MinSize: 2048, AvgSize: 8192, MaxSize: 8192},
		{Strategy: StrategyCDC, MinSize: 1024, AvgSize: 4096, MaxSize: AbsoluteMaxChunkSize + 1},
		{Strategy: StrategyCDC, MinSize: 1024, AvgSize: 4096, MaxSize: 8192, Normalization: 5},
	}
	for i, tc := range invalidCases {
		if err := tc.Validate(); err == nil {
			t.Errorf("case %d (%+v): expected validation error, got nil", i, tc)
		}
	}
}

func TestConfigFromEnv(t *testing.T) {
	t.Setenv("SHARDFS_CHUNKER", "cdc")
	t.Setenv("SHARDFS_MIN_CHUNK_BYTES", "4096")
	t.Setenv("SHARDFS_AVG_CHUNK_BYTES", "16384")
	t.Setenv("SHARDFS_MAX_CHUNK_BYTES", "65536")
	t.Setenv("SHARDFS_CDC_NORM", "2")

	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("ConfigFromEnv failed: %v", err)
	}
	if cfg.MinSize != 4096 || cfg.AvgSize != 16384 || cfg.MaxSize != 65536 || cfg.Normalization != 2 {
		t.Fatalf("unexpected env config: %+v", cfg)
	}
}

func TestEmptyInputRejected(t *testing.T) {
	_, err := ChunkReaderWithConfig(context.Background(), bytes.NewReader(nil), DefaultConfig())
	if !errors.Is(err, ErrEmptyInput) {
		t.Fatalf("expected ErrEmptyInput, got %v", err)
	}

	tmp := filepath.Join(t.TempDir(), "empty.bin")
	if err := os.WriteFile(tmp, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := ScanFile(context.Background(), tmp, DefaultConfig()); !errors.Is(err, ErrEmptyInput) {
		t.Fatalf("expected ErrEmptyInput for 0-byte file, got %v", err)
	}
}

func TestFastCDCRoundTripAndInvariants(t *testing.T) {
	cfg := Config{
		Strategy:      StrategyCDC,
		MinSize:       4 * 1024,
		AvgSize:       16 * 1024,
		MaxSize:       64 * 1024,
		Normalization: 2,
	}

	cases := []struct {
		name string
		data []byte
	}{
		{"single_byte", []byte{0x42}},
		{"smaller_than_min", deterministicBytes(1500, 1)},
		{"exact_min", deterministicBytes(int(cfg.MinSize), 2)},
		{"exact_max", deterministicBytes(int(cfg.MaxSize), 3)},
		{"random_2mb", deterministicBytes(2*1024*1024, 4)},
		{"all_zeros_worst_case", make([]byte, 200*1024)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chunks, err := ChunkReaderWithConfig(context.Background(), bytes.NewReader(tc.data), cfg)
			if err != nil {
				t.Fatalf("ChunkReaderWithConfig failed: %v", err)
			}

			var rebuilt bytes.Buffer
			var expectedOffset int64

			for i, ch := range chunks {
				if ch.Index != i {
					t.Fatalf("chunk index mismatch: got %d want %d", ch.Index, i)
				}
				if ch.Offset != expectedOffset {
					t.Fatalf("chunk %d offset mismatch: got %d want %d", i, ch.Offset, expectedOffset)
				}
				if ch.Size != int64(len(ch.Data)) || ch.Size <= 0 {
					t.Fatalf("chunk %d invalid size %d vs len %d", i, ch.Size, len(ch.Data))
				}
				if ch.Size > cfg.MaxSize {
					t.Fatalf("chunk %d size %d exceeds MaxSize %d", i, ch.Size, cfg.MaxSize)
				}
				if i < len(chunks)-1 && ch.Size < cfg.MinSize {
					t.Fatalf("non-final chunk %d size %d below MinSize %d", i, ch.Size, cfg.MinSize)
				}
				if !VerifyHash(ch.Data, ch.Hash) {
					t.Fatalf("chunk %d failed SHA-256 verification", i)
				}

				rebuilt.Write(ch.Data)
				expectedOffset += ch.Size
			}

			if !bytes.Equal(rebuilt.Bytes(), tc.data) {
				t.Fatalf("reassembled payload differs from original (%d vs %d bytes)", rebuilt.Len(), len(tc.data))
			}
		})
	}
}

// TestSubMinimumSkippingAlgebraicIdentity proves our 64-byte Gear window warmup skip
// yields the exact same cut point as scanning every byte from index 0.
func TestSubMinimumSkippingAlgebraicIdentity(t *testing.T) {
	minSize, avgSize, maxSize := 4096, 16384, 65536
	maskS, maskL := cdcMasks(int64(avgSize), 2)

	naiveCut := func(buf []byte) int {
		n := len(buf)
		if n > maxSize {
			n = maxSize
		}
		if n <= minSize {
			return n
		}
		normal := avgSize
		if normal > n {
			normal = n
		}
		var fp uint64
		for i := 0; i < normal; i++ {
			fp = (fp << 1) + gearTable[buf[i]]
			if i >= minSize-1 && (fp&maskS) == 0 {
				return i + 1
			}
		}
		for i := normal; i < n; i++ {
			fp = (fp << 1) + gearTable[buf[i]]
			if (fp & maskL) == 0 {
				return i + 1
			}
		}
		return n
	}

	for trial := int64(0); trial < 50; trial++ {
		buf := deterministicBytes(maxSize, 100+trial)
		got := findCDCCutPoint(buf, minSize, avgSize, maxSize, maskS, maskL)
		want := naiveCut(buf)
		if got != want {
			t.Fatalf("trial %d: fast warmup cut=%d != naive cut=%d", trial, got, want)
		}
	}
}

// TestShiftResilienceDeduplication verifies that inserting bytes near the start of a file
// invalidates almost all fixed-size chunks, while FastCDC preserves >85% of chunk hashes.
func TestShiftResilienceDeduplication(t *testing.T) {
	original := deterministicBytes(4*1024*1024, 2026) // 4 MiB

	// Insert 137 bytes at offset 5000 (near beginning of file).
	insertion := deterministicBytes(137, 9999)
	modified := make([]byte, 0, len(original)+len(insertion))
	modified = append(modified, original[:5000]...)
	modified = append(modified, insertion...)
	modified = append(modified, original[5000:]...)

	cdcCfg := Config{
		Strategy:      StrategyCDC,
		MinSize:       8 * 1024,
		AvgSize:       32 * 1024,
		MaxSize:       128 * 1024,
		Normalization: 2,
	}
	fixedCfg := FixedConfig(32 * 1024)

	cdcOrig, err := ScanReader(context.Background(), bytes.NewReader(original), cdcCfg)
	if err != nil {
		t.Fatal(err)
	}
	cdcMod, err := ScanReader(context.Background(), bytes.NewReader(modified), cdcCfg)
	if err != nil {
		t.Fatal(err)
	}

	origSet := make(map[string]bool, len(cdcOrig))
	for _, d := range cdcOrig {
		origSet[d.Hash] = true
	}
	cdcMatches := 0
	for _, d := range cdcMod {
		if origSet[d.Hash] {
			cdcMatches++
		}
	}
	cdcReuseRatio := float64(cdcMatches) / float64(len(cdcMod))
	if cdcReuseRatio < 0.85 {
		t.Fatalf("expected FastCDC chunk reuse >= 85%% after byte insertion, got %.2f%% (%d/%d)",
			cdcReuseRatio*100, cdcMatches, len(cdcMod))
	}

	fixedOrig, _ := ScanReader(context.Background(), bytes.NewReader(original), fixedCfg)
	fixedMod, _ := ScanReader(context.Background(), bytes.NewReader(modified), fixedCfg)
	fixedSet := make(map[string]bool, len(fixedOrig))
	for _, d := range fixedOrig {
		fixedSet[d.Hash] = true
	}
	fixedMatches := 0
	for _, d := range fixedMod {
		if fixedSet[d.Hash] {
			fixedMatches++
		}
	}
	if fixedMatches >= cdcMatches/4 {
		t.Fatalf("expected fixed chunking to lose alignment after insertion, matched %d/%d", fixedMatches, len(fixedMod))
	}
}

func TestScanFileAndSectionIntegrity(t *testing.T) {
	data := deterministicBytes(512*1024, 77)
	filePath := filepath.Join(t.TempDir(), "payload.bin")
	if err := os.WriteFile(filePath, data, 0644); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		Strategy:      StrategyCDC,
		MinSize:       4 * 1024,
		AvgSize:       16 * 1024,
		MaxSize:       64 * 1024,
		Normalization: 2,
	}

	descs, err := ScanFile(context.Background(), filePath, cfg)
	if err != nil {
		t.Fatalf("ScanFile failed: %v", err)
	}

	// Read sections concurrently across goroutines.
	results := make([][]byte, len(descs))
	var wg sync.WaitGroup
	errCh := make(chan error, len(descs))
	for _, d := range descs {
		wg.Add(1)
		go func(desc Descriptor) {
			defer wg.Done()
			part, err := ReadChunkSection(filePath, desc)
			if err != nil {
				errCh <- err
				return
			}
			results[desc.Index] = part
		}(d)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ReadChunkSection failed: %v", err)
	}

	var joined bytes.Buffer
	for _, part := range results {
		joined.Write(part)
	}
	if !bytes.Equal(joined.Bytes(), data) {
		t.Fatalf("concurrent section reads did not reconstruct original file")
	}

	// Mutate 1 byte on disk and verify TOCTOU integrity detection triggers.
	corrupted := append([]byte(nil), data...)
	corrupted[0] ^= 0xff
	if err := os.WriteFile(filePath, corrupted, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadChunkSection(filePath, descs[0]); err == nil {
		t.Fatalf("expected ReadChunkSection to detect on-disk hash mutation, got nil")
	}
}

func BenchmarkFastCDC_64MB(b *testing.B) {
	payload := deterministicBytes(64*1024*1024, 42)
	cfg := Config{
		Strategy:      StrategyCDC,
		MinSize:       1 * MiB,
		AvgSize:       4 * MiB,
		MaxSize:       16 * MiB,
		Normalization: 2,
	}
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ScanReader(context.Background(), bytes.NewReader(payload), cfg); err != nil {
			b.Fatal(err)
		}
	}
}
