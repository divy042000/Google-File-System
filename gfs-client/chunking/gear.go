package chunking

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
)

// gearTable is a deterministic 256-entry 64-bit lookup table used by the FastCDC
// Gear rolling hash. Entries are derived from SHA-256 over a fixed domain tag so
// chunk boundaries are 100% reproducible across platforms, architectures, and versions.
var gearTable [256]uint64

func init() {
	var seedBuf [22]byte
	copy(seedBuf[:21], "shardfs-fastcdc-v1-b:")
	for i := 0; i < 256; i++ {
		seedBuf[21] = byte(i)
		sum := sha256.Sum256(seedBuf[:])
		// Ensure balanced bit density by mixing two 64-bit lanes from SHA-256.
		lo := binary.LittleEndian.Uint64(sum[0:8])
		hi := binary.LittleEndian.Uint64(sum[8:16])
		val := lo ^ bits.RotateLeft64(hi, 17)
		if val == 0 {
			val = 0x9e3779b97f4a7c15 // Golden-ratio constant fallback (never zero)
		}
		gearTable[i] = val
	}
}

// cdcMasks computes the small-region (stricter) and large-region (looser) MSB-aligned
// bitmasks for Normalized FastCDC.
//
// Using MSB-aligned masks (`^uint64(0) << (64 - k)`) ensures the rolling hash
// `fp = (fp << 1) + gearTable[b]` incorporates up to 64 bytes of sliding context
// regardless of target chunk size.
func cdcMasks(avgSize int64, norm int) (maskS uint64, maskL uint64) {
	// Nearest integer log2(avgSize)
	targetBits := bits.Len64(uint64(avgSize)) - 1
	// Round up if avgSize is closer to the next power of two (e.g., > 1.5 * 2^targetBits)
	if uint64(avgSize) >= (uint64(3) << (targetBits - 1)) {
		targetBits++
	}

	bitsS := clampBits(targetBits+norm, 1, 62)
	bitsL := clampBits(targetBits-norm, 1, 62)

	maskS = ^uint64(0) << (64 - uint(bitsS))
	maskL = ^uint64(0) << (64 - uint(bitsL))
	return maskS, maskL
}

func clampBits(v, minV, maxV int) int {
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}
