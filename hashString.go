package metrics

const fnv64prime = 1099511628211

// hashString mixes the length in first, so that ("a", "") and ("", "a") hash apart.
func hashString(sum uint64, s string) uint64 {
	sum = (sum ^ uint64(len(s))) * fnv64prime
	for len(s) >= 8 {
		word := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		sum = (sum ^ word) * fnv64prime
		s = s[8:]
	}
	var tail uint64
	for i := range len(s) {
		tail |= uint64(s[i]) << (8 * i)
	}
	sum = (sum ^ tail) * fnv64prime
	return sum
}
