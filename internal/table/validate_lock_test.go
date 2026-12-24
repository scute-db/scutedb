package table

import "testing"

func TestValidateAndTheOtherChecksHoldTheTableReadLockWhileTheyReadPages(t *testing.T) {
	tb, _, src := pickyWorld(t, 8)
	ops := []struct {
		name string
		run  func() error
	}{
		{"Validate", func() error { return tb.Validate() }},
		{"Check", func() error { _, err := tb.Check(); return err }},
		{"Pages", func() error { _, err := tb.Pages(); return err }},
		{"IndexPages", func() error { _, err := tb.IndexPages("u1"); return err }},
	}
	for _, op := range ops {
		reads, unlocked, shut := 0, 0, 0
		src.setHook(func() {
			reads++
			if tb.mu.TryLock() {
				tb.mu.Unlock()
				unlocked++
			}
			if tb.mu.TryRLock() {
				tb.mu.RUnlock()
			} else {
				shut++
			}
		})
		err := op.run()
		src.setHook(nil)
		if err != nil {
			t.Fatalf("%s: %v", op.name, err)
		}
		if reads == 0 || unlocked != 0 {
			t.Fatalf("%s: %d page reads, %d of them with the table lock free for a writer", op.name, reads, unlocked)
		}
		if shut != 0 {
			t.Fatalf("%s: %d of %d page reads kept other readers out", op.name, shut, reads)
		}
		if !tb.mu.TryLock() {
			t.Fatalf("%s: the table lock is still held after it returned", op.name)
		}
		tb.mu.Unlock()
	}
}
