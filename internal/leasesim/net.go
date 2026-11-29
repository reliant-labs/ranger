package leasesim

import "time"

// The three legs of a task's connection to the control plane, which fail
// independently: a one-way partition is a window on one leg.
const (
	legReq   = iota // task -> control plane: heartbeats, deregisters
	legResp         // control plane -> task: heartbeat responses
	legWatch        // distributor -> task: assignments
	numLegs
)

// window is a partition: while now < until the leg delivers nothing.
type window struct{ until time.Duration }

// netParams describes message delivery. Delays are drawn from [delayMin,
// delayMax], except that with probability slow they are drawn up to slowMax,
// which is what reorders messages and makes responses outlive their timeouts.
type netParams struct {
	loss, dup          float64
	delayMin, delayMax time.Duration
	slow               float64
	slowMax            time.Duration
}

func healthyNet() netParams {
	return netParams{delayMin: time.Millisecond, delayMax: 20 * time.Millisecond}
}

// faultyNet is the run's baseline network while faults are on: sometimes
// clean, sometimes lossy, duplicating and slow.
func (s *sim) faultyNet() netParams {
	n := healthyNet()
	if s.chance(0.5) {
		n.loss = []float64{0.02, 0.1, 0.2}[s.rng.IntN(3)]
	}
	if s.chance(0.3) {
		n.dup = 0.05
	}
	if s.chance(0.7) {
		n.slow = []float64{0.02, 0.1, 0.25}[s.rng.IntN(3)]
		n.slowMax = s.between(500*time.Millisecond, 3*time.Second)
	}
	return n
}

func stormNet() netParams {
	return netParams{loss: 0.3, dup: 0.1, delayMin: time.Millisecond, delayMax: 100 * time.Millisecond, slow: 0.4, slowMax: 2500 * time.Millisecond}
}

func (s *sim) params() netParams {
	if s.now < s.stormUntil {
		return stormNet()
	}
	return s.net
}

func (s *sim) delay(n netParams) time.Duration {
	if n.slow > 0 && s.chance(n.slow) {
		return s.between(n.delayMax, n.slowMax)
	}
	return s.between(n.delayMin, n.delayMax)
}

func (sl *slot) blocked(leg int, now time.Duration) bool { return now < sl.win[leg].until }

// deliver sends a message across one of slot sl's legs. It is lost when the
// leg is partitioned at send time or at arrival (a message in flight when a
// partition starts does not get through), when the network drops it, and
// arrives late, twice or out of order as the network parameters say.
func (s *sim) deliver(sl *slot, leg int, name string, fn func()) {
	if sl.blocked(leg, s.now) {
		s.stat("net.partitioned")
		return
	}
	n := s.params()
	if n.loss > 0 && s.chance(n.loss) {
		s.stat("net.lost")
		return
	}
	copies := 1
	if n.dup > 0 && s.chance(n.dup) {
		copies = 2
		s.stat("net.dup")
	}
	for range copies {
		d := s.delay(n)
		s.after(d, name, func() {
			if sl.blocked(leg, s.now) {
				s.stat("net.partitioned")
				return
			}
			fn()
		})
	}
}
