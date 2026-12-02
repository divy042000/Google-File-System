package chunking

const (
	// gearWindowBytes is the algebraic history horizon of a 64-bit Gear hash
	// under `fp = (fp << 1) + gear[b]` in Z_(2^64). Bytes more than 64 positions
	// before an evaluation index have shifted out completely (`2^64 == 0 mod 2^64`).
	gearWindowBytes = 64
)

// findCDCCutPoint returns the next content-defined chunk length within buf (`1 .. len(buf)`).
//
// Invariants guaranteed:
//   - If len(buf) <= minSize, returns len(buf) (tail / small-file chunk).
//   - Otherwise returns a cut length in `[minSize, min(len(buf), maxSize)]`.
//   - Sub-minimum byte skipping warms up the 64-byte Gear window right before minSize,
//     producing bit-identical fingerprints to scanning from byte 0 while skipping
//     nearly all hashing work inside `[0, minSize)`.
func findCDCCutPoint(buf []byte, minSize, avgSize, maxSize int, maskS, maskL uint64) int {
	n := len(buf)
	if n == 0 {
		return 0
	}
	if n > maxSize {
		n = maxSize
	}
	if n <= minSize {
		return n
	}

	normalSize := avgSize
	if normalSize > n {
		normalSize = n
	}
	if normalSize < minSize {
		normalSize = minSize
	}

	var fp uint64
	table := &gearTable

	// Warm up the 64-byte sliding window immediately preceding minSize so fp at
	// index (minSize - 1) is algebraically identical to scanning from index 0.
	warmupStart := minSize - gearWindowBytes
	if warmupStart < 0 {
		warmupStart = 0
	}
	for i := warmupStart; i < minSize-1; i++ {
		fp = (fp << 1) + table[buf[i]]
	}

	// Region 1: [minSize .. normalSize] — stricter mask suppresses premature small chunks.
	// Note: cut length after consuming buf[i] is (i + 1).
	for i := minSize - 1; i < normalSize; i++ {
		fp = (fp << 1) + table[buf[i]]
		if (fp & maskS) == 0 {
			return i + 1
		}
	}

	// Region 2: (normalSize .. n] — looser mask encourages smooth cuts before maxSize.
	for i := normalSize; i < n; i++ {
		fp = (fp << 1) + table[buf[i]]
		if (fp & maskL) == 0 {
			return i + 1
		}
	}

	return n
}
