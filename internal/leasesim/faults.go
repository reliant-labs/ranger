package leasesim

import (
	"time"
)

// scheduleFaults arms the fault generator: faults arrive at random intervals
// until the heal time, at one of three intensities per run. Every fault's
// effect is clipped to the heal time, so after it the cluster only has to
// recover, not outwait faults still in progress.
func (s *sim) scheduleFaults(phase time.Duration) {
	mean := []time.Duration{400 * time.Millisecond, time.Second, 2500 * time.Millisecond}[s.rng.IntN(3)]
	var next func()
	next = func() {
		if s.now >= s.healAt {
			return
		}
		s.injectFault()
		s.after(time.Duration(s.rng.ExpFloat64()*float64(mean))+time.Millisecond, "fault", next)
	}
	s.after(s.between(0, 2*time.Second), "fault", next)
}

// clip limits a fault's end to the heal time.
func (s *sim) clip(until time.Duration) time.Duration { return min(until, s.healAt) }

func (s *sim) randSlot() *slot { return s.slots[s.rng.IntN(len(s.slots))] }

func (s *sim) randLive() *proc {
	sl := s.randSlot()
	if p := sl.cur; p != nil && p.alive {
		return p
	}
	return nil
}

func (s *sim) injectFault() {
	type fault struct {
		weight int
		name   string
		fn     func()
	}
	faults := []fault{
		{20, "partition", func() {
			sl := s.randSlot()
			mask := 1 + s.rng.IntN(1<<numLegs-1)
			until := s.clip(s.now + s.between(200*time.Millisecond, maxPartition))
			for leg := range numLegs {
				if mask&(1<<leg) != 0 {
					sl.win[leg].until = max(sl.win[leg].until, until)
				}
			}
			s.stat("fault.partition")
			s.tracef("FAULT partition %s legs=%03b until %.3fs", sl.id, mask, until.Seconds())
		}},
		{15, "pause", func() {
			if p := s.randLive(); p != nil {
				p.pausedUntil = max(p.pausedUntil, s.clip(s.now+s.between(100*time.Millisecond, maxPause)))
				s.stat("fault.pause")
				s.tracef("FAULT pause %s/%s until %.3fs", p.sl.id, p.inc, p.pausedUntil.Seconds())
			}
		}},
		{12, "crash", func() {
			if p := s.randLive(); p != nil {
				p.crash()
				sl := p.sl
				s.after(s.between(0, 6*time.Second), "restart", func() { s.restart(sl, p) })
			}
		}},
		{10, "close", func() {
			if p := s.randLive(); p != nil {
				p.close()
				sl := p.sl
				s.after(s.between(0, 4*time.Second), "restart", func() { s.restart(sl, p) })
			}
		}},
		{7, "restart-zombie", func() {
			// The replacement starts while its predecessor, frozen or cut
			// off, lives on and still believes it holds a lease.
			if p := s.randLive(); p != nil {
				if s.chance(0.5) {
					p.pausedUntil = max(p.pausedUntil, s.clip(s.now+s.between(500*time.Millisecond, maxPause)))
				} else {
					until := s.clip(s.now + s.between(500*time.Millisecond, maxPartition))
					for leg := range numLegs {
						p.sl.win[leg].until = max(p.sl.win[leg].until, until)
					}
				}
				s.stat("fault.zombie")
				s.tracef("FAULT zombie %s/%s", p.sl.id, p.inc)
				s.startProc(p.sl)
			}
		}},
		{6, "leader-failover", func() {
			old := s.ldr
			if s.chance(0.5) {
				old.dead = true
			} else if s.chance(0.5) {
				old.pausedUntil = s.clip(s.now + s.between(500*time.Millisecond, 3*time.Second))
			}
			s.stat("fault.failover")
			s.tracef("FAULT leader failover")
			s.startLeader()
		}},
		{2, "recreate-job", func() {
			// The job is deleted and created again under the same name
			// while its tasks run: the new job starts from nothing, and
			// tasks still hold grants and assignments of the old one.
			s.ldr.dead = s.chance(0.5)
			s.newJob()
			s.stat("fault.recreate")
			s.tracef("FAULT recreate job -> %s", s.jobID)
			s.startLeader()
		}},
		{8, "dist-freeze", func() {
			d := s.dists[s.rng.IntN(len(s.dists))]
			d.frozenUntil = max(d.frozenUntil, s.clip(s.now+s.between(300*time.Millisecond, 5*time.Second)))
			s.stat("fault.distFreeze")
		}},
		{5, "dist-reset", func() {
			// A replica restarted against a stale snapshot: it serves an
			// older generation than it already had.
			d := s.dists[s.rng.IntN(len(s.dists))]
			if n := len(s.db.assigns); n > 1 {
				d.latest = s.db.assigns[s.rng.IntN(n-1)]
				s.stat("fault.distReset")
				for _, p := range d.watchers {
					d.push(s, p, d.latest)
				}
			}
		}},
		{4, "storm", func() {
			s.stormUntil = max(s.stormUntil, s.clip(s.now+s.between(500*time.Millisecond, 4*time.Second)))
			s.stat("fault.storm")
		}},
	}
	total := 0
	for _, f := range faults {
		total += f.weight
	}
	n := s.rng.IntN(total)
	for _, f := range faults {
		if n < f.weight {
			f.fn()
			return
		}
		n -= f.weight
	}
}

// restart starts a new process under the slot's task ID after old went away,
// unless something else already did (the heal, a zombie fault).
func (s *sim) restart(sl *slot, old *proc) {
	if sl.cur != old {
		return
	}
	s.startProc(sl)
}
