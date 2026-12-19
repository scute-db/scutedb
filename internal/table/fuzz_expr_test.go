package table

import (
	"math/rand"
	"testing"
)

func FuzzMatchAgreesWithAFullScan(f *testing.F) {
	f.Add(int64(1), uint8(3), uint16(200), uint16(30))
	f.Add(int64(9), uint8(0), uint16(1), uint16(1))
	f.Add(int64(-4), uint8(6), uint16(600), uint16(400))
	f.Fuzz(func(t *testing.T, seed int64, depth uint8, rows uint16, deletes uint16) {
		g := randExpr{r: rand.New(rand.NewSource(seed))}
		w := selectWorld(t, 32)
		n := int64(rows % 700)
		for id := int64(0); id < n; id++ {
			mustInsert(t, w.t, selectRow(g, id))
		}
		for i := 0; i < int(deletes%200); i++ {
			_ = w.t.Delete(nil, pk(int64(g.r.Intn(700))))
		}
		for i := 0; i < 10; i++ {
			assertMatchAgrees(t, w.t, g.expr(int(depth%5)))
		}
		mustCheck(t, w.t)
	})
}
