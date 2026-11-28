package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sanjeepan23/pgmux/internal/config"
)

// newTestManager builds a Manager on one fake server from a YAML config.
func newTestManager(t *testing.T, srv *fakeServer, yaml string) *Manager {
	t.Helper()
	cfg, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(cfg, srv.dialer(t)())
	t.Cleanup(m.Close)
	return m
}

func parseConfig(t *testing.T, yaml string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// waitFor polls cond until it holds or the deadline passes, and fails the test otherwise.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func totalServers(pools ...*Pool) int {
	n := 0
	for _, p := range pools {
		n += p.Stats().ServersTotal
	}
	return n
}

func TestBudgetCapsAliasTotal(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 4, query_wait_timeout: 100ms}
databases:
  app: {max_db_connections: 3}
`)
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a"})
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b"})
	// Both pools are below their own max_size, but together they hit the budget.
	var held []*Conn
	for i := 0; i < 2; i++ {
		c, err := pa.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	c, err := pb.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	held = append(held, c)
	// The budget is spent: neither pool may dial a fourth connection.
	if _, err := pa.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	if _, err := pb.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	// A released connection goes back to its own pool's idle list...
	pa.Release(held[0])
	c, err = pa.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	pa.Release(c)
	// ...and a destroyed connection frees the alias budget for the other pool.
	pa.Destroy(held[1])
	c, err = pb.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	pb.Release(c)
	pb.Release(held[2])
	if n := totalServers(pa, pb); n != 3 {
		t.Fatalf("alias holds %d connections, budget is 3", n)
	}
	waitFor(t, "destroyed connection to close", func() bool { return srv.open.Load() == 3 })
}

func TestBudgetCapsAliasTotalStress(t *testing.T) {
	srv := newFakeServer(t)
	// Short lifetimes and idle timeouts recycle connections, so budget slots pass
	// between the pools the way the maintenance loop recycles them in production.
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 4, max_lifetime: 20ms, idle_timeout: 50ms, query_wait_timeout: 5s}
databases:
  app: {max_db_connections: 3}
`)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go m.Run(ctx)
	var pools []*Pool
	for _, u := range []string{"a", "b", "c", "d"} {
		pools = append(pools, m.Get(Key{User: u, Database: "app"}, Login{User: u}))
	}
	var held, maxHeld atomic.Int64
	var wg sync.WaitGroup
	for _, p := range pools {
		for i := 0; i < 5; i++ {
			wg.Add(1)
			go func(p *Pool) {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					c, err := p.Acquire(context.Background())
					if err != nil {
						t.Error(err)
						return
					}
					n := held.Add(1)
					for {
						m := maxHeld.Load()
						if n <= m || maxHeld.CompareAndSwap(m, n) {
							break
						}
					}
					time.Sleep(100 * time.Microsecond)
					held.Add(-1)
					p.Release(c)
				}
			}(p)
		}
	}
	wg.Wait()
	if maxHeld.Load() > 3 {
		t.Fatalf("held %d at once, budget is 3", maxHeld.Load())
	}
	if n := totalServers(pools...); n > 3 {
		t.Fatalf("alias holds %d connections, budget is 3", n)
	}
	b := m.budgets["app"]
	b.mu.Lock()
	used := b.used
	b.mu.Unlock()
	if used != totalServers(pools...) {
		t.Fatalf("budget accounting drifted: used = %d, pools hold %d", used, totalServers(pools...))
	}
}

func TestBudgetKeepsPerPoolLimit(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 2, query_wait_timeout: 100ms}
databases:
  app: {max_db_connections: 8}
`)
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a"})
	c1, err := pa.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := pa.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The pool is at its own max_size even though the alias budget has room.
	if _, err := pa.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	// Another user's pool can still spend the budget.
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b"})
	c3, err := pb.Acquire(context.Background())
	if err != nil {
		t.Fatalf("the other user's pool should dial: %v", err)
	}
	pa.Release(c1)
	pa.Release(c2)
	pb.Release(c3)
}

func TestBudgetSlotPassesToOtherPool(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 4, query_wait_timeout: 5s}
databases:
  app: {max_db_connections: 1}
`)
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a"})
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b"})
	c, err := pa.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan *Conn, 1)
	go func() {
		c2, err := pb.Acquire(context.Background())
		if err != nil {
			t.Error(err)
		}
		got <- c2
	}()
	waitFor(t, "b to queue", func() bool { return pb.Stats().ClientsWaiting == 1 })
	// Destroying the only connection hands its budget slot to the other user's waiter.
	pa.Destroy(c)
	select {
	case c2 := <-got:
		if c2 == nil {
			t.Fatal("waiter got no connection")
		}
		pb.Release(c2)
	case <-time.After(2 * time.Second):
		t.Fatal("freed budget slot did not reach the other pool's waiter")
	}
	if srv.dials.Load() != 2 {
		t.Fatalf("dials = %d, want 2", srv.dials.Load())
	}
}

func TestBudgetFreedOnDialFailure(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 4, query_wait_timeout: 200ms}
databases:
  app: {max_db_connections: 1}
`)
	srv.close()
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a"})
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b"})
	if _, err := pa.Acquire(context.Background()); err == nil {
		t.Fatal("expected a dial error")
	}
	// The failed dial returned its slot, so b's acquire fails on the dial, not on the budget.
	if _, err := pb.Acquire(context.Background()); err == nil || errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want a dial error, not a budget wait", err)
	}
	if n := totalServers(pa, pb); n != 0 {
		t.Fatalf("failed dials left %d connections counted", n)
	}
}

func TestBudgetMinSizeWarmUp(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 2, min_size: 2}
databases:
  app: {max_db_connections: 3}
`)
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a", Password: "x"})
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b", Password: "x"})
	pa.maintain(context.Background())
	pb.maintain(context.Background())
	waitFor(t, "warm-up dials", func() bool { return srv.dials.Load() == 3 })
	waitFor(t, "warm-up releases", func() bool { return totalServers(pa, pb) == 3 })
	if s := pa.Stats(); s.ServersTotal != 2 {
		t.Fatalf("pool a warmed to %d, want its min_size 2", s.ServersTotal)
	}
	// The budget is spent, so another maintenance round warms nothing more.
	pa.maintain(context.Background())
	pb.maintain(context.Background())
	time.Sleep(50 * time.Millisecond)
	if srv.dials.Load() != 3 {
		t.Fatalf("warm-up dialed %d connections, budget is 3", srv.dials.Load())
	}
}

func TestBudgetShrinkDrainsGradually(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 2, query_wait_timeout: 100ms}
databases:
  app: {max_db_connections: 4}
`)
	pa := m.Get(Key{User: "a", Database: "app"}, Login{User: "a"})
	pb := m.Get(Key{User: "b", Database: "app"}, Login{User: "b"})
	var conns []*Conn
	for _, p := range []*Pool{pa, pa, pb, pb} {
		c, err := p.Acquire(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	// Shrinking the budget must not cut the connections that are checked out.
	m.Reload(parseConfig(t, `
auth: {method: trust}
pool: {default_size: 2, query_wait_timeout: 100ms}
databases:
  app: {max_db_connections: 2}
`), nil)
	if srv.open.Load() != 4 {
		t.Fatalf("shrink cut live connections: open = %d, want 4", srv.open.Load())
	}
	// Connections come back over the new limit, so the excess retires on release.
	for i, c := range conns {
		[]*Pool{pa, pa, pb, pb}[i].Release(c)
	}
	if n := totalServers(pa, pb); n != 2 {
		t.Fatalf("after draining: %d connections, want the new budget 2", n)
	}
	waitFor(t, "excess connections to close", func() bool { return srv.open.Load() == 2 })
	// The shrunk budget binds: b reuses its two idle connections, a cannot dial past them.
	c1, err := pb.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := pb.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pa.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	pb.Release(c1)
	pb.Release(c2)
	// Growing the budget lets waiting pools dial again.
	m.Reload(parseConfig(t, `
auth: {method: trust}
pool: {default_size: 2, query_wait_timeout: 100ms}
databases:
  app: {max_db_connections: 10}
`), nil)
	c3, err := pa.Acquire(context.Background())
	if err != nil {
		t.Fatalf("grew the budget but a cannot dial: %v", err)
	}
	pa.Release(c3)
}

func TestBudgetAliasIsolation(t *testing.T) {
	srv := newFakeServer(t)
	m := newTestManager(t, srv, `
auth: {method: trust}
pool: {default_size: 6, query_wait_timeout: 100ms}
databases:
  a1: {max_db_connections: 1}
  a2: {max_db_connections: 5}
`)
	p1 := m.Get(Key{User: "u", Database: "a1"}, Login{User: "u"})
	p2 := m.Get(Key{User: "u", Database: "a2"}, Login{User: "u"})
	c, err := p1.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// a1's budget is spent, so its own pool waits even below its max_size.
	if _, err := p1.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	// a2 has its own budget and is unaffected by a1 being full.
	var cs []*Conn
	for i := 0; i < 5; i++ {
		c2, err := p2.Acquire(context.Background())
		if err != nil {
			t.Fatalf("alias a2 should dial while a1 is full: %v", err)
		}
		cs = append(cs, c2)
	}
	// a2's own budget still binds at its own limit.
	if _, err := p2.Acquire(context.Background()); !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("err = %v, want ErrWaitTimeout", err)
	}
	p1.Release(c)
	for _, c2 := range cs {
		p2.Release(c2)
	}
}
