package chunking

import (
	"bytes"
	"context"
	"testing"
)

// TestCrossRunDeterminism ensures the same byte stream always produces identical
// chunk boundaries and SHA-256 hashes across independent runs.
func TestCrossRunDeterminism(t *testing.T) {
	cfg := Config{
		Strategy:      StrategyCDC,
		MinSize:       4 * 1024,
		AvgSize:       16 * 1024,
		MaxSize:       64 * 1024,
		Normalization: 2,
	}
	payload := deterministicBytes(512*1024, 314159)

	run := func() []Descriptor {
		descs, err := ScanReader(context.Background(), bytes.NewReader(payload), cfg)
		if err != nil {
			t.Fatalf("ScanReader failed: %v", err)
		}
		return descs
	}

	first := run()
	for trial := 0; trial < 5; trial++ {
		next := run()
		if len(next) != len(first) {
			t.Fatalf("trial %d: chunk count changed %d -> %d", trial, len(first), len(next))
		}
		for i := range first {
			if first[i] != next[i] {
				t.Fatalf("trial %d chunk %d mismatch:\n  first=%+v\n  next=%+v", trial, i, first[i], next[i])
			}
		}
	}
}

// TestCDCMasksStableAcrossAvgSizes covers mask generation edge cases around powers of two.
func TestCDCMasksStableAcrossAvgSizes(t *testing.T) {
	sizes := []int64{1024, 1500, 4096, 8192, 16384, MiB, 4 * MiB, 64 * MiB}
	for _, avg := range sizes {
		maskS, maskL := cdcMasks(avg, 2)
		if maskS == 0 || maskL == 0 {
			t.Fatalf("avg=%d produced zero mask (S=%#x L=%#x)", avg, maskS, maskL)
		}
		// Stricter mask (maskS) must have more leading 1-bits than looser maskL.
		if maskS <= maskL {
			t.Fatalf("avg=%d expected maskS > maskL, got S=%#x L=%#x", avg, maskS, maskL)
		}
	}
}

// FuzzFindCDCCutPoint fuzzes the cut-point finder for crash-freedom and bound invariants.
func FuzzFindCDCCutPoint(f *testing.F) {
	f.Add(deterministicBytes(1024, 1), 64, 256, 1024)
	f.Add(deterministicBytes(4096, 2), 256, 1024, 4096)
	f.Add([]byte{0}, 64, 128, 256)
	f.Add(make([]byte, 2048), 128, 512, 2048)

	f.Fuzz(func(t *testing.T, data []byte, minSize, avgSize, maxSize int) {
		if len(data) == 0 {
			return
		}
		// Keep sizes in a practical fuzz range to avoid huge allocations / invalid configs.
		if minSize < 32 || minSize > len(data) {
			return
		}
		if avgSize <= minSize || avgSize > 8*1024*1024 {
			return
		}
		if maxSize <= avgSize || maxSize > 16*1024*1024 {
			return
		}
		maskS, maskL := cdcMasks(int64(avgSize), 2)
		cut := findCDCCutPoint(data, minSize, avgSize, maxSize, maskS, maskL)
		if cut <= 0 || cut > len(data) {
			t.Fatalf("invalid cut=%d for len=%d min=%d avg=%d max=%d", cut, len(data), minSize, avgSize, maxSize)
		}
		if cut > maxSize {
			t.Fatalf("cut=%d exceeds maxSize=%d", cut, maxSize)
		}
		if len(data) > minSize && cut < minSize && cut != len(data) {
			t.Fatalf("non-tail cut=%d below minSize=%d (len=%d)", cut, minSize, len(data))
		}
	})
}

// FuzzScanReaderRoundTrip fuzzes end-to-end ScanReader + reconstruction invariants.
func FuzzScanReaderRoundTrip(f *testing.F) {
	f.Add(deterministicBytes(8192, 7))
	f.Add([]byte("hello shardfs"))
	f.Add(make([]byte, 1024))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		// Cap fuzz payload size to keep CI/local runs bounded.
		if len(data) > 256*1024 {
			data = data[:256*1024]
		}
		cfg := Config{
			Strategy:      StrategyCDC,
			MinSize:       256,
			AvgSize:       1024,
			MaxSize:       4096,
			Normalization: 2,
		}
		descs, err := ScanReader(context.Background(), bytes.NewReader(data), cfg)
		if err != nil {
			t.Fatalf("ScanReader: %v", err)
		}
		var total int64
		for i, d := range descs {
			if d.Index != i {
				t.Fatalf("index mismatch at %d", i)
			}
			if d.Offset != total {
				t.Fatalf("offset mismatch at %d: got %d want %d", i, d.Offset, total)
			}
			if d.Size <= 0 || d.Size > cfg.MaxSize {
				t.Fatalf("invalid size %d at chunk %d", d.Size, i)
			}
			if len(d.Hash) != 64 {
				t.Fatalf("invalid hash length at chunk %d", i)
			}
			total += d.Size
		}
		if total != int64(len(data)) {
			t.Fatalf("size sum %d != payload %d", total, len(data))
		}

		// Reconstruct from descriptors via SectionReader-equivalent slicing.
		var rebuilt bytes.Buffer
		for _, d := range descs {
			part := data[d.Offset : d.Offset+d.Size]
			if !VerifyHash(part, d.Hash) {
				t.Fatalf("hash mismatch at chunk %d", d.Index)
			}
			_, _ = rebuilt.Write(part)
		}
		if !bytes.Equal(rebuilt.Bytes(), data) {
			t.Fatalf("round-trip mismatch")
		}
	})
}
