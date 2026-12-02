package chunking

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math/bits"
	"reflect"
	"sync"
	"testing"
	"testing/iotest"
)

// smallCDCConfig keeps chunks tiny so fuzzing and determinism tests exercise many boundaries.
func smallCDCConfig() Config {
	return Config{
		Strategy:      StrategyCDC,
		MinSize:       64,
		AvgSize:       256,
		MaxSize:       1024,
		Normalization: 2,
	}
}

func scanDescriptors(t testing.TB, r io.Reader, cfg Config) []Descriptor {
	t.Helper()
	descs, err := ScanReader(context.Background(), r, cfg)
	if err != nil {
		t.Fatalf("ScanReader failed: %v", err)
	}
	return descs
}

// FuzzCDCRoundTrip checks, for arbitrary input, every structural invariant a consumer relies on:
// contiguous offsets, size bounds, correct SHA-256, lossless reassembly, and boundaries that do
// not depend on how the underlying reader happens to deliver bytes.
// Under plain `go test` the seed corpus runs as ordinary unit tests.
func FuzzCDCRoundTrip(f *testing.F) {
	cfg := smallCDCConfig()

	f.Add([]byte("a"))
	f.Add(make([]byte, 5000))
	f.Add(bytes.Repeat([]byte{0xff}, 3000))
	f.Add(bytes.Repeat([]byte("abcdefgh"), 700))
	f.Add(deterministicBytes(4096, 1))
	f.Add(deterministicBytes(65, 2))
	f.Add(deterministicBytes(1025, 3))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			data = data[:1<<16]
		}

		chunks, err := ChunkReaderWithConfig(context.Background(), bytes.NewReader(data), cfg)
		if len(data) == 0 {
			if !errors.Is(err, ErrEmptyInput) {
				t.Fatalf("empty input: want ErrEmptyInput, got %v", err)
			}
			return
		}
		if err != nil {
			t.Fatalf("ChunkReaderWithConfig failed: %v", err)
		}

		var rebuilt bytes.Buffer
		var wantOffset int64
		for i, ch := range chunks {
			if ch.Index != i {
				t.Fatalf("chunk %d has index %d", i, ch.Index)
			}
			if ch.Offset != wantOffset {
				t.Fatalf("chunk %d offset = %d, want %d", i, ch.Offset, wantOffset)
			}
			if ch.Size <= 0 || ch.Size != int64(len(ch.Data)) {
				t.Fatalf("chunk %d size %d inconsistent with %d data bytes", i, ch.Size, len(ch.Data))
			}
			if ch.Size > cfg.MaxSize {
				t.Fatalf("chunk %d size %d exceeds MaxSize %d", i, ch.Size, cfg.MaxSize)
			}
			if i < len(chunks)-1 && ch.Size < cfg.MinSize {
				t.Fatalf("non-final chunk %d size %d below MinSize %d", i, ch.Size, cfg.MinSize)
			}
			if !VerifyHash(ch.Data, ch.Hash) {
				t.Fatalf("chunk %d hash does not verify", i)
			}
			rebuilt.Write(ch.Data)
			wantOffset += ch.Size
		}
		if !bytes.Equal(rebuilt.Bytes(), data) {
			t.Fatalf("reassembled data differs from input (%d vs %d bytes)", rebuilt.Len(), len(data))
		}

		// Boundaries must not depend on reader behaviour.
		want := make([]Descriptor, len(chunks))
		for i, ch := range chunks {
			want[i] = ch.Descriptor()
		}
		got := scanDescriptors(t, iotest.HalfReader(bytes.NewReader(data)), cfg)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("boundaries changed with a HalfReader:\n got %v\nwant %v", got, want)
		}
	})
}

// The same bytes must yield identical boundaries and hashes no matter how the reader
// fragments them. This is what makes boundaries reproducible across hosts and containers.
func TestBoundariesIndependentOfReadPattern(t *testing.T) {
	cfg := smallCDCConfig()
	data := deterministicBytes(300*1024, 11)

	baseline := scanDescriptors(t, bytes.NewReader(data), cfg)
	if len(baseline) < 10 {
		t.Fatalf("expected many chunks for a meaningful test, got %d", len(baseline))
	}

	readers := map[string]io.Reader{
		"one_byte_at_a_time": iotest.OneByteReader(bytes.NewReader(data)),
		"half_reader":        iotest.HalfReader(bytes.NewReader(data)),
		"data_with_eof":      iotest.DataErrReader(bytes.NewReader(data)),
		"uneven_multi_reader": io.MultiReader(bytes.NewReader(data[:1]), bytes.NewReader(data[1:7777]), bytes.NewReader(data[7777:])),
	}
	for name, r := range readers {
		t.Run(name, func(t *testing.T) {
			got := scanDescriptors(t, r, cfg)
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("descriptors differ from baseline (%d vs %d chunks)", len(got), len(baseline))
			}
		})
	}
}

func TestDeterministicAcrossRepeatedAndConcurrentRuns(t *testing.T) {
	cfg := smallCDCConfig()
	data := deterministicBytes(256*1024, 12)
	want := scanDescriptors(t, bytes.NewReader(data), cfg)

	const workers = 8
	results := make([][]Descriptor, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			descs, err := ScanReader(context.Background(), bytes.NewReader(data), cfg)
			if err != nil {
				t.Errorf("worker %d: %v", i, err)
				return
			}
			results[i] = descs
		}(i)
	}
	wg.Wait()

	for i, got := range results {
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("worker %d produced different descriptors", i)
		}
	}
}

// Locks the Gear table to its documented derivation. If this fails, chunk boundaries
// would silently change for every file, breaking cross-version deduplication.
func TestGearTableIsStableAndWellFormed(t *testing.T) {
	seen := make(map[uint64]int, 256)
	for i := 0; i < 256; i++ {
		var seed [22]byte
		copy(seed[:21], "shardfs-fastcdc-v1-b:")
		seed[21] = byte(i)
		sum := sha256.Sum256(seed[:])
		want := binary.LittleEndian.Uint64(sum[0:8]) ^ bits.RotateLeft64(binary.LittleEndian.Uint64(sum[8:16]), 17)
		if want == 0 {
			want = 0x9e3779b97f4a7c15
		}

		if gearTable[i] != want {
			t.Fatalf("gearTable[%d] = %#x, want %#x", i, gearTable[i], want)
		}
		if prev, dup := seen[gearTable[i]]; dup {
			t.Fatalf("gearTable[%d] duplicates gearTable[%d]", i, prev)
		}
		seen[gearTable[i]] = i

		if ones := bits.OnesCount64(gearTable[i]); ones < 16 || ones > 48 {
			t.Fatalf("gearTable[%d] has unbalanced bit density (%d/64 ones)", i, ones)
		}
	}
}

func TestFixedStrategyProducesExactSizes(t *testing.T) {
	data := deterministicBytes(3500, 13)
	descs := scanDescriptors(t, bytes.NewReader(data), FixedConfig(1000))

	wantSizes := []int64{1000, 1000, 1000, 500}
	if len(descs) != len(wantSizes) {
		t.Fatalf("got %d chunks, want %d", len(descs), len(wantSizes))
	}
	for i, d := range descs {
		if d.Size != wantSizes[i] {
			t.Fatalf("chunk %d size = %d, want %d", i, d.Size, wantSizes[i])
		}
		if d.Offset != int64(i)*1000 {
			t.Fatalf("chunk %d offset = %d, want %d", i, d.Offset, int64(i)*1000)
		}
	}
}

func TestContextCancellationStopsScanning(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := ScanReader(ctx, bytes.NewReader(deterministicBytes(10*1024, 14)), smallCDCConfig())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
}

func TestReaderErrorsArePropagated(t *testing.T) {
	boom := errors.New("disk on fire")
	r := io.MultiReader(bytes.NewReader(deterministicBytes(100, 15)), iotest.ErrReader(boom))

	_, err := ScanReader(context.Background(), r, smallCDCConfig())
	if !errors.Is(err, boom) {
		t.Fatalf("want wrapped reader error, got %v", err)
	}
}

func TestInvalidConfigsAreRejectedByStreamer(t *testing.T) {
	if _, err := NewStreamer(bytes.NewReader([]byte("x")), Config{Strategy: StrategyCDC, MinSize: 4096, AvgSize: 1024, MaxSize: 8192}); err == nil {
		t.Fatalf("min >= avg must be rejected")
	}
	if _, err := NewStreamer(nil, DefaultConfig()); err == nil {
		t.Fatalf("nil reader must be rejected")
	}
}
