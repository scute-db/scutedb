package recovery

func LowerMaxDPT(n int) (restore func()) {
	old := maxDPT
	maxDPT = n
	return func() { maxDPT = old }
}
