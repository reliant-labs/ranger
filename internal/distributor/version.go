package distributor

import (
	"bytes"

	"google.golang.org/protobuf/proto"

	sharedv1 "github.com/reliant-labs/ranger/gen/shared/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// Bounds on the delta chain a cached version keeps (docs/design/delta-watch.md,
// Decisions 5 and 6).
const (
	// maxChain is how many deltas, at most, lead to a cached version: a
	// watcher up to this many generations behind gets deltas.
	maxChain = 8
	// ResyncAfter is how many deltas in a row one stream sends before it
	// sends a full assignment again, bounding the reach of a defect the
	// digest would not catch.
	ResyncAfter = 64
)

// Reasons a delta-accepting watcher is sent a full assignment (the reason
// attribute of ranger_watch_delta_fallbacks).
const (
	FallbackNoBase      = "no_base"
	FallbackBaseUnknown = "base_unknown"
	FallbackTooLarge    = "too_large"
	FallbackResync      = "resync"
	FallbackUnavailable = "unavailable"
)

// Version is one cached assignment of a job: the wire form every watcher is
// sent, and — when deltas are on and it decodes — its digest and the deltas
// that lead to it from the generations before. It is immutable and shared.
//
// It holds no decoded model: a decoded 150,000-range assignment is about
// 5.6 times its encoding, and a Version lives as long as the slowest stream
// still sending it. Only the cache entry keeps the newest model, which the
// next publish's delta is computed from.
type Version struct {
	wire *sharedv1.Assignment
	size int // proto.Size(wire)

	// digest is set when the assignment decoded (hasDigest).
	digest    keyspace.Digest
	hasDigest bool

	// chain is the deltas that lead to this version, oldest first: links[i]
	// goes from its base to links[i+1]'s base, the last to this version.
	chain []link
	// prev is the version this one was built from, and prevReason why the
	// chain holds no delta from it ("" when it does, or there is none).
	prev       keyspace.Digest
	prevReason string
}

type link struct {
	base  keyspace.Digest
	delta *sharedv1.AssignmentDelta
	size  int // proto.Size(delta)
}

// Wire is the assignment; shared, never modified.
func (v *Version) Wire() *sharedv1.Assignment {
	if v == nil {
		return nil
	}
	return v.wire
}

// Size is the encoded size of Wire.
func (v *Version) Size() int { return v.size }

// Digest is the assignment's digest; ok is false when deltas are off or it
// did not decode, and then no deltas are sent to or from it.
func (v *Version) Digest() (d keyspace.Digest, ok bool) { return v.digest, v.hasDigest }

// newVersion builds the cached version of a, with the delta from prev when
// deltas are on and both decode; prevModel is prev's decoded assignment (nil
// when it did not decode). It returns the version and a's decoded
// assignment, which the caller keeps for the next publish (nil when deltas
// are off or it does not decode). It is the costly step of a publish — a
// decode, a digest and a diff of the whole assignment — done once per
// replica, whatever the number of watchers.
func newVersion(prev *Version, prevModel *keyspace.Assignment, a *sharedv1.Assignment, deltas bool) (*Version, *keyspace.Assignment) {
	if a == nil {
		return nil, nil
	}
	v := &Version{wire: a, size: proto.Size(a)}
	if !deltas {
		return v, nil
	}
	m, err := keyspace.FromProto(a)
	if err != nil {
		// The SDK would refuse it too; it is sent whole and fails there.
		return v, nil
	}
	v.digest, v.hasDigest = m.Digest(), true
	if prev == nil || !prev.hasDigest || prevModel == nil || prevModel.JobID != m.JobID || m.Generation <= prevModel.Generation {
		// A first load, a recreated job, a restored history: no chain.
		return v, m
	}
	v.prev = prev.digest
	d, err := keyspace.NewDelta(prevModel, m, prev.digest, v.digest)
	if err != nil {
		v.prevReason = FallbackUnavailable
		return v, m
	}
	d.CreatedAt = a.GetCreatedAt()
	l := link{base: prev.digest, delta: d, size: proto.Size(d)}
	if l.size > v.size/2 {
		v.prevReason = FallbackTooLarge
		return v, m
	}
	// Keep the newest links that fit: at most maxChain, together within
	// half the full size (a longer path would not be sent).
	chain := append(append(make([]link, 0, len(prev.chain)+1), prev.chain...), l)
	total := 0
	for _, x := range chain {
		total += x.size
	}
	for len(chain) > maxChain || total > v.size/2 {
		total -= chain[0].size
		chain = chain[1:]
	}
	v.chain = chain
	return v, m
}

// Held is what a watcher holds: the job id, the generation and, when known,
// the digest of its assignment.
type Held struct {
	JobID      string
	Generation uint64
	Digest     keyspace.Digest
	HasDigest  bool
}

// Plan is how to bring a delta-accepting watcher from what it holds to v:
// the deltas to send, in order, or — when Fallback is set — a full
// assignment, for that reason.
type Plan struct {
	Deltas   []*sharedv1.AssignmentDelta
	Bytes    int // total encoded size of Deltas
	Fallback string
}

// Plan returns how to bring a watcher holding h to v, given that it has been
// sent sinceFull deltas since its last full assignment. A watcher that holds
// v already gets an empty plan: nothing to send.
func (v *Version) Plan(h Held, sinceFull int) Plan {
	switch {
	case !v.hasDigest:
		return Plan{Fallback: FallbackUnavailable}
	case !h.HasDigest || h.JobID != v.wire.GetJobId():
		return Plan{Fallback: FallbackNoBase}
	case h.Digest == v.digest:
		return Plan{}
	}
	for i, l := range v.chain {
		if !bytes.Equal(l.base[:], h.Digest[:]) {
			continue
		}
		path := v.chain[i:]
		if sinceFull+len(path) > ResyncAfter {
			return Plan{Fallback: FallbackResync}
		}
		p := Plan{Deltas: make([]*sharedv1.AssignmentDelta, len(path))}
		for k, x := range path {
			p.Deltas[k] = x.delta
			p.Bytes += x.size
		}
		return p
	}
	if v.prevReason != "" && h.Digest == v.prev {
		return Plan{Fallback: v.prevReason}
	}
	return Plan{Fallback: FallbackBaseUnknown}
}
