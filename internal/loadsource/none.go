package loadsource

import (
	"context"

	"github.com/reliant-labs/ranger/internal/store"
	"github.com/reliant-labs/ranger/pkg/keyspace"
)

func init() { Register("none", newNone) }

// none reports no measurements, so balancers weigh every range by its width.
type none struct{}

func newNone(p Params, _ Env) (Source, error) {
	if err := p.Check(); err != nil {
		return nil, err
	}
	return none{}, nil
}

// Load returns no load.
func (none) Load(context.Context, store.Job, []store.Task, *keyspace.Assignment) ([]keyspace.RangeLoad, error) {
	return nil, nil
}
