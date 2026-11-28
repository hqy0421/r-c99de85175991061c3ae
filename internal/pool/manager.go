package pool

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sanjeepan23/pgmux/internal/config"
	"github.com/sanjeepan23/pgmux/internal/metrics"
)

// Manager owns all pools.
type Manager struct {
	dialer atomic.Pointer[Dialer]
	cfg    atomic.Pointer[config.Config]

	mu      sync.Mutex
	pools   map[Key]*Pool
	budgets map[string]*budget // one per database alias, shared by every user's pool
}

// NewManager returns a Manager that dials servers with d.
func NewManager(cfg *config.Config, d *Dialer) *Manager {
	m := &Manager{pools: map[Key]*Pool{}, budgets: map[string]*budget{}}
	m.dialer.Store(d)
	m.cfg.Store(cfg)
	return m
}

// Dialer returns the current dialer.
func (m *Manager) Dialer() *Dialer { return m.dialer.Load() }

// Get returns the pool for key and creates it if needed. The login is used only when the pool is new.
func (m *Manager) Get(key Key, login Login) *Pool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.pools[key]; ok {
		return p
	}
	b := m.budgetLocked(key.Database)
	p := newPool(key, m.cfg.Load().PoolFor(key.Database), login, m.Dialer, b)
	b.addPool(p)
	m.pools[key] = p
	return p
}

// budgetLocked returns the budget for a database alias, creating it from the current config.
func (m *Manager) budgetLocked(db string) *budget {
	b, ok := m.budgets[db]
	if !ok {
		b = newBudget(m.cfg.Load().MaxDBConnections(db))
		m.budgets[db] = b
	}
	return b
}

// Pools returns all pools sorted by user and database.
func (m *Manager) Pools() []*Pool {
	m.mu.Lock()
	out := make([]*Pool, 0, len(m.pools))
	for _, p := range m.pools {
		out = append(out, p)
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key.User != out[j].Key.User {
			return out[i].Key.User < out[j].Key.User
		}
		return out[i].Key.Database < out[j].Key.Database
	})
	return out
}

// Reload applies a new config and dialer to all pools.
func (m *Manager) Reload(cfg *config.Config, d *Dialer) {
	m.cfg.Store(cfg)
	if d != nil {
		m.dialer.Store(d)
	}
	m.mu.Lock()
	budgets := make(map[string]*budget, len(m.budgets))
	for db, b := range m.budgets {
		budgets[db] = b
	}
	m.mu.Unlock()
	for db, b := range budgets {
		b.setLimit(cfg.MaxDBConnections(db))
	}
	for _, p := range m.Pools() {
		p.Resize(cfg.PoolFor(p.Key.Database))
	}
}

// Run does pool maintenance once a second until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, p := range m.Pools() {
				p.maintain(ctx)
			}
		}
	}
}

// Close closes idle connections and stops all pools from handing out connections.
func (m *Manager) Close() {
	for _, p := range m.Pools() {
		p.close()
	}
}

// MetricStats returns pool snapshots for the Prometheus gauges.
func (m *Manager) MetricStats() []metrics.PoolStat {
	pools := m.Pools()
	out := make([]metrics.PoolStat, 0, len(pools))
	for _, p := range pools {
		s := p.Stats()
		out = append(out, metrics.PoolStat{
			User: s.User, Database: s.Database, Mode: s.Mode,
			ClientsActive: s.Clients, ClientsWaiting: s.ClientsWaiting,
			ServersActive: s.ServersActive, ServersIdle: s.ServersIdle, MaxSize: s.MaxSize,
		})
	}
	return out
}
