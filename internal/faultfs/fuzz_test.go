package faultfs_test

import "testing"

func FuzzTheFakeDiskAgreesWithTheReference(f *testing.F) {
	f.Add([]byte{0, 4, 0, 4, 1, 3, 0, 8, 1, 14})
	f.Add([]byte{3, 0, 0, 4, 2, 10, 20, 30, 3, 3, 2, 14, 1, 1, 1, 1})
	f.Add([]byte{1, 5, 0, 200, 9, 99, 1, 11, 0, 1, 10, 2, 7, 15, 3, 4, 5, 6, 7, 8})
	f.Add([]byte{0, 0, 0, 3, 2, 0, 5, 1, 2, 3, 0, 13, 0, 9, 0, 14, 0, 1})
	f.Fuzz(func(t *testing.T, script []byte) {
		src := &byteSource{b: script}
		m := newModel(t, src)
		for i := 0; i < 300 && src.i < len(src.b); i++ {
			m.step()
			m.verify()
		}
	})
}
