package usagelimit

import "sync"

// InFlightTracker prevents concurrent requests from collectively overshooting
// a usage limit. Every check that passes reserves quota; the caller must
// release it when the operation fails or is cancelled. On success the
// reservation stays and the database value will reflect it on the next read.
// It is process-local; after a restart only committed database values count,
// which is correct because no in-flight operations survive a restart.
// Different users never block each other.
type InFlightTracker struct {
	mu sync.Mutex
	rs map[int32]*userInFlight
}

type userInFlight struct {
	memos   int64
	storage int64
}

// NewInFlightTracker returns an empty tracker ready for use.
func NewInFlightTracker() *InFlightTracker {
	return &InFlightTracker{rs: make(map[int32]*userInFlight)}
}

// ReserveMemo reserves one memo slot for userID when dbCount+inFlight is still
// below limit (or limit ≤ 0, which is unlimited). It returns true when the
// reservation succeeded.
func (t *InFlightTracker) ReserveMemo(dbCount, limit int64, userID int32) bool {
	if t == nil {
		return limit <= 0 || dbCount < limit
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.ensure(userID)
	if limit > 0 && dbCount+u.memos >= limit {
		return false
	}
	u.memos++
	return true
}

// ReleaseMemo releases one reserved memo slot.
func (t *InFlightTracker) ReleaseMemo(userID int32) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.rs[userID]
	if u != nil && u.memos > 0 {
		u.memos--
	}
}

// ReserveStorage reserves size bytes for userID when dbUsage+inFlight+size is
// still at or below limit (or limit ≤ 0). Returns true when the reservation
// succeeded.
func (t *InFlightTracker) ReserveStorage(dbUsage, limit, size int64, userID int32) bool {
	if t == nil {
		return limit <= 0 || dbUsage+size <= limit
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.ensure(userID)
	if limit > 0 && dbUsage+u.storage+size > limit {
		return false
	}
	u.storage += size
	return true
}

// ReleaseStorage releases size bytes of reserved storage.
func (t *InFlightTracker) ReleaseStorage(size int64, userID int32) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.rs[userID]
	if u != nil {
		u.storage -= size
		if u.storage < 0 {
			u.storage = 0
		}
	}
}

// InFlight returns the current in-flight memo count and storage bytes for
// userID so callers can include them in a usage snapshot.
func (t *InFlightTracker) InFlight(userID int32) (memos, storage int64) {
	if t == nil {
		return 0, 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	u := t.rs[userID]
	if u == nil {
		return 0, 0
	}
	return u.memos, u.storage
}

func (t *InFlightTracker) ensure(userID int32) *userInFlight {
	u, ok := t.rs[userID]
	if !ok {
		u = &userInFlight{}
		t.rs[userID] = u
	}
	return u
}
