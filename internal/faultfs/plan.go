package faultfs

import (
	"hash/fnv"
	"math"
)

type CrashPlan struct {
	Keep func(file string, op int) bool
	Tear func(file string, op int) int
}

func KeepNone() CrashPlan {
	return CrashPlan{Keep: func(string, int) bool { return false }}
}

func KeepAll() CrashPlan {
	return CrashPlan{Keep: func(string, int) bool { return true }}
}

func KeepPrefix(n int) CrashPlan {
	return CrashPlan{Keep: func(_ string, op int) bool { return op < n }}
}

func RandomPlan(seed int64) CrashPlan {
	return CrashPlan{
		Keep: func(file string, op int) bool { return mix(seed, file, op, 0)&1 == 1 },
		Tear: func(file string, op int) int {
			if mix(seed, file, op, 1)%4 != 0 {
				return math.MaxInt
			}
			return int(mix(seed, file, op, 2) % 8)
		},
	}
}

func mix(seed int64, file string, op int, salt uint64) uint64 {
	h := fnv.New64a()
	h.Write([]byte(file))
	return splitmix(h.Sum64() ^ splitmix(uint64(seed)^splitmix(uint64(op)<<2|salt)))
}

func splitmix(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}
