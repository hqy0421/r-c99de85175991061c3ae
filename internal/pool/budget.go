package pool

import "sync"

// budget caps the server connections of all pools that share one database alias.
// Idle, dialing and checked-out connections each hold one slot, so the alias as a
// whole stays within its limit no matter how many users have pools. A nil budget
// (or a zero limit) means no cap.
type budget struct {
	mu    sync.Mutex
	limit int
	used  int
	pools map[*Pool]struct{}
}

func newBudget(limit int) *budget {
	return &budget{limit: limit, pools: map[*Pool]struct{}{}}
}

// addPool registers p so that freed slots wake its waiters.
func (b *budget) addPool(p *Pool) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.pools[p] = struct{}{}
	b.mu.Unlock()
}

// tryAcquire takes a slot for one new connection. It reports false when the budget is spent.
func (b *budget) tryAcquire() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit > 0 && b.used >= b.limit {
		return false
	}
	b.used++
	return true
}

// release returns n slots and wakes the pools of the alias, so a waiter of any
// user can spend a freed slot. Callers must not hold a pool lock: wake takes it.
func (b *budget) release(n int) {
	if b == nil || n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	b.mu.Unlock()
	b.wake()
}

// setLimit changes the cap. Shrinking does not touch live connections: pools
// retire the excess as clients release them. Growing wakes waiters.
func (b *budget) setLimit(n int) {
	if b == nil {
		return
	}
	b.mu.Lock()
	grew := n <= 0 || n > b.limit
	b.limit = n
	b.mu.Unlock()
	if grew {
		b.wake()
	}
}

// over reports whether the alias holds more connections than the limit allows.
func (b *budget) over() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.limit > 0 && b.used > b.limit
}

// wake lets every pool of the alias retry its waiters.
func (b *budget) wake() {
	b.mu.Lock()
	pools := make([]*Pool, 0, len(b.pools))
	for p := range b.pools {
		pools = append(pools, p)
	}
	b.mu.Unlock()
	for _, p := range pools {
		p.dispatch()
	}
}
