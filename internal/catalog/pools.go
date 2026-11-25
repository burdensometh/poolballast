package catalog

import (
	"context"
	"database/sql"
	"sync"

	"poolballast/internal/agent"
	"poolballast/internal/wire"
)

func scanPool(s Scanner) (Pool, error) {
	var p Pool
	err := s.Scan(&p.Name, &p.Endpoint, &p.CreatedAt)
	return p, err
}

func GetPool(ctx context.Context, q Queryer, name string) (Pool, error) {
	return scanOne(q.QueryRowContext(ctx, "SELECT name,endpoint,created_at FROM pools WHERE name=$1", name), scanPool, "pool")
}

func Pools(ctx context.Context, q Queryer) ([]Pool, error) {
	return collect(ctx, q, scanPool, "SELECT name,endpoint,created_at FROM pools ORDER BY name")
}

type Nodes struct {
	store   *Store
	mu      sync.Mutex
	clients map[string]*agent.Client
}

func NewNodes(store *Store) *Nodes {
	return &Nodes{store: store, clients: make(map[string]*agent.Client)}
}

func (n *Nodes) client(address string) (*agent.Client, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if c := n.clients[address]; c != nil {
		return c, nil
	}
	c, err := agent.NewClient(address)
	if err == nil {
		n.clients[address] = c
	}
	return c, err
}

func (n *Nodes) Get(ctx context.Context, name string) (*agent.Client, error) {
	p, err := GetPool(ctx, n.store.SQL(), name)
	if err != nil {
		return nil, err
	}
	return n.client(p.Endpoint)
}

func (n *Nodes) Add(ctx context.Context, name, address string) (Pool, error) {
	if !wire.Name(name) {
		return Pool{}, wire.Bad("invalid pool name")
	}
	c, err := n.client(address)
	if err != nil {
		return Pool{}, wire.Bad(err.Error())
	}
	view, err := c.Inventory(ctx)
	if err != nil {
		return Pool{}, err
	}
	if view.Pool != name {
		return Pool{}, wire.Conflict("agent reports a different pool name")
	}
	var pool Pool
	err = n.store.Tx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, "INSERT INTO pools(name,endpoint) VALUES($1,$2) ON CONFLICT DO NOTHING", name, address)
		if err != nil {
			return err
		}
		pool, err = GetPool(ctx, tx, name)
		if err != nil {
			return err
		}
		if pool.Endpoint != address {
			return wire.Conflict("pool already registered at another endpoint")
		}
		changed, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if changed == 1 {
			return EventAt(ctx, tx, "pool_registered", name, map[string]any{"block_size": view.BlockSize, "blocks": view.CapacityBlocks})
		}
		return nil
	})
	return pool, err
}
