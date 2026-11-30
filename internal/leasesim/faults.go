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
		{7, "zombie", func() {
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
		{3, "recreate-job", func() {
			// The job is deleted and created again under the same name,
			// with another lease, while its tasks run. The new job starts
			// from nothing; tasks still hold grants and assignments of the
			// old one, some cut off from the control plane so they cannot
			// learn of the change, and lagging distributors redeliver the
			// old job's assignments after the new one exists. The tombstone
			// is what keeps the new leader from promoting under them.
			s.ldr.dead = s.chance(0.5)
			if s.chance(0.7) {
				for range 1 + s.rng.IntN(2) {
					sl := s.randSlot()
					until := s.clip(s.now + s.between(time.Second, 5*time.Second))
					switch s.rng.IntN(3) {
					case 0: // cut off from the control plane entirely
						for leg := range numLegs {
							sl.win[leg].until = max(sl.win[leg].until, until)
						}
					case 1: // cannot heartbeat, still told of the new job
						sl.win[legReq].until = max(sl.win[legReq].until, until)
						sl.win[legResp].until = max(sl.win[legResp].until, until)
					default: // frozen, then wakes up holding the old job
						if p := sl.cur; p != nil && p.alive {
							p.pausedUntil = max(p.pausedUntil, until)
						}
					}
				}
			}
			s.newJob(s.drawLease(false))
			s.stat("fault.recreate")
			s.tracef("FAULT recreate job -> %s lease=%v ttl=%v", s.job.id, s.job.lease, s.job.ttl)
			s.startLeader()
			s.redeliverOld(1 + s.rng.IntN(3))
		}},
		{2, "restore", func() {
			// With probability 0.4 the restore waits for the leader to have
			// a plan in hand (planned, publish not started) and then
			// freezes the leader across the restore, so its stale plan
			// lands after the outage: only the compare-and-set on the
			// latest generation stands between it and the restored history.
			s.restore(s.chance(0.4), 0)
		}},
		{4, "leader-pause", func() {
			// The leader stalls (GC, a frozen VM) without losing its lease
			// row's holder identity: work it planned before keeps landing
			// after it wakes.
			if l := s.ldr; !l.dead {
				l.pausedUntil = max(l.pausedUntil, s.clip(s.now+s.between(time.Second, 6*time.Second)))
				s.stat("fault.leaderPause")
			}
		}},
		{3, "crashloop", func() {
			if s.loopSlot != nil {
				return
			}
			// A task that restarts, same task ID and a new incarnation each
			// time, more often than a lease gap, and keeps doing so past
			// the heal: it must become flapping and lose its ranges to the
			// stable tasks, which must then get them within the bound.
			s.loopSlot = s.randSlot()
			period := s.between(500*time.Millisecond, s.job.gap-200*time.Millisecond)
			s.stat("fault.crashloop")
			s.tracef("FAULT crash loop %s every %v", s.loopSlot.id, period)
			s.crashLoop(s.loopSlot, period, []float64{0, 0.2, 1}[s.rng.IntN(3)])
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
	if s.cfg.Focus != "" {
		for i := range faults {
			if faults[i].name == s.cfg.Focus {
				faults[i].weight *= 10
			}
		}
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

// crashLoop restarts slot sl every period, from now on, crash-style or
// gracefully, forever.
func (s *sim) crashLoop(sl *slot, period time.Duration, closeP float64) {
	if s.healed {
		s.stat("crashloop.afterHeal")
	}
	if sl.cur != nil && sl.cur.alive {
		if s.chance(closeP) {
			sl.cur.close()
		} else {
			sl.cur.crash()
		}
	}
	s.startProc(sl)
	s.after(period, "crashloop", func() { s.crashLoop(sl, period, closeP) })
}

// redeliverOld has lagging distributors hand n assignments of deleted jobs to
// watchers, as a replica that has not noticed the deletion does.
func (s *sim) redeliverOld(n int) {
	if len(s.oldAssigns) == 0 {
		return
	}
	for range n {
		a := s.oldAssigns[s.rng.IntN(len(s.oldAssigns))]
		d := s.dists[s.rng.IntN(len(s.dists))]
		s.after(s.between(0, 3*time.Second), "redeliver.old", func() {
			s.stat("redeliver.old")
			if s.chance(0.5) {
				d.latest = a
			}
			for _, p := range d.watchers {
				d.push(s, p, a)
			}
		})
	}
}

// restore restores a snapshot (see the "restore" fault). When pin is set it
// first waits (up to 3s, polling) for the leader to be mid-publish.
func (s *sim) restore(pin bool, waited time.Duration) {
	if s.now >= s.healAt || len(s.snaps) < 2 || !s.dbUp() {
		return
	}
	l := s.ldr
	if pin && !l.dead && !l.busy && waited < 3*time.Second {
		s.after(10*time.Millisecond, "restore.wait", func() { s.restore(true, waited+10*time.Millisecond) })
		return
	}
	// Restore a snapshot at least one old (so that there is history to
	// lose). The operator requirement: the control plane stays unreachable
	// until the last moment the pre-restore database answered a heartbeat
	// plus one lease gap, so every lease granted before the restore has run
	// out.
	sn := s.snaps[s.rng.IntN(len(s.snaps)-1)]
	s.era++
	s.db.restore(sn)
	s.downUntil = max(s.now, s.lastServed+s.job.gap)
	if s.cfg.Knobs.RestoreWithoutOutage {
		s.downUntil = s.now
	}
	s.stat("fault.restore")
	s.tracef("FAULT restore db to t=%.3fs (gen %d); control plane down until %.3fs", sn.at.Seconds(), s.db.latest(), s.downUntil.Seconds())
	switch {
	case pin && l.busy && !l.dead:
		l.pausedUntil = max(l.pausedUntil, s.downUntil+s.between(0, 500*time.Millisecond))
		s.stat("fault.restore.pinned")
	case s.chance(0.5):
		l.dead = true
		s.startLeader()
	}
}
