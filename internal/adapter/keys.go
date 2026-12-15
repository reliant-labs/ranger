package adapter

import (
	"fmt"
	"math"

	connect "connectrpc.com/connect/v2"

	adapterv1 "github.com/reliant-labs/ranger/gen/ranger/adapter/v1"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

// MaxBatch bounds the keys of one RouteBatch or Owns call and the samples of
// one RecordLoad call, so one call cannot pin unbounded memory.
const MaxBatch = 10_000

// sliceKey turns a wire key into a key-space position. raw and text are
// hashed with the job's hash (XXH64_63); on a PREHASHED job only slice_key is
// valid, as in the Go SDK (whose raw-key methods panic there). A slice_key
// outside the key space is refused, never masked: masking would hide a
// client's hashing bug.
func sliceKey(k *adapterv1.Key, prehashed bool) (keyspace.Key, error) {
	switch v := k.GetValue().(type) {
	case *adapterv1.Key_SliceKey:
		if v.SliceKey >= keyspace.Size {
			return 0, fmt.Errorf("slice_key %d is outside the key space [0, 2^63)", v.SliceKey)
		}
		return keyspace.Key(v.SliceKey), nil
	case *adapterv1.Key_Raw:
		if prehashed {
			return 0, errPrehashed
		}
		return keyspace.Hash(v.Raw), nil
	case *adapterv1.Key_Text:
		if prehashed {
			return 0, errPrehashed
		}
		return keyspace.HashString(v.Text), nil
	default:
		return 0, errNoKey
	}
}

var (
	errNoKey     = fmt.Errorf("key is required: set raw, text or slice_key")
	errPrehashed = fmt.Errorf("the job is PREHASHED: send slice_key, not raw or text")
)

// sliceKeys converts a batch, failing on the first bad key with its index.
func sliceKeys(keys []*adapterv1.Key, prehashed bool) ([]keyspace.Key, error) {
	if len(keys) > MaxBatch {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "%d keys; at most %d per call", len(keys), MaxBatch)
	}
	out := make([]keyspace.Key, len(keys))
	for i, k := range keys {
		sk, err := sliceKey(k, prehashed)
		if err != nil {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "keys[%d]: %v", i, err)
		}
		out[i] = sk
	}
	return out, nil
}

// oneKey converts a single request key.
func oneKey(k *adapterv1.Key, prehashed bool) (keyspace.Key, error) {
	sk, err := sliceKey(k, prehashed)
	if err != nil {
		return 0, connect.NewError(connect.CodeInvalidArgument, err.Error())
	}
	return sk, nil
}

// sample is one validated load sample.
type sample struct {
	key  keyspace.Key
	cost float64
}

// samples validates a RecordLoad batch: every key must be valid (a bad one
// fails the call, so nothing is recorded twice on a retry), and a cost of 0
// counts as 1 (one request). Negative, NaN and infinite costs are dropped, as
// the SDKs drop them.
func samples(in []*adapterv1.LoadSample, prehashed bool) ([]sample, error) {
	if len(in) > MaxBatch {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "%d samples; at most %d per call", len(in), MaxBatch)
	}
	out := make([]sample, 0, len(in))
	for i, s := range in {
		sk, err := sliceKey(s.GetKey(), prehashed)
		if err != nil {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "samples[%d]: %v", i, err)
		}
		c := s.GetCost()
		if c == 0 {
			c = 1
		}
		if !(c > 0) || math.IsInf(c, 1) {
			continue
		}
		out = append(out, sample{key: sk, cost: c})
	}
	return out, nil
}
