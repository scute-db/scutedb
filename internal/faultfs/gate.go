package faultfs

import "sync"

type Gate struct {
	waiting  chan struct{}
	release  chan struct{}
	released sync.Once
}

func (g *Gate) Waiting() <-chan struct{} { return g.waiting }

func (g *Gate) Release() { g.released.Do(func() { close(g.release) }) }

func (g *Gate) block() {
	close(g.waiting)
	<-g.release
}
