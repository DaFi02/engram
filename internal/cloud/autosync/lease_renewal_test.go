package autosync

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Gentleman-Programming/engram/v3/internal/store"
)

// manualClock is a deterministic UTC clock for lease tests.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newManualClock(start time.Time) *manualClock {
	return &manualClock{now: start.UTC()}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// leaseContractStore mirrors store.AcquireSyncLease/ReleaseSyncLease semantics
// with an explicit lease_until and owner so tests can interleave a competing
// owner deterministically.
type leaseContractStore struct {
	*fakeLocalStore
	leaseUntil      time.Time
	releaseCalls    int
	acquireErr      error
	acquireOwnerLog []string
}

func newLeaseContractStore() *leaseContractStore {
	return &leaseContractStore{fakeLocalStore: newFakeLocalStore()}
}

func (s *leaseContractStore) AcquireSyncLease(_ string, owner string, ttl time.Duration, now time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaseCalls++
	s.acquireOwnerLog = append(s.acquireOwnerLog, owner)
	if s.acquireErr != nil {
		return false, s.acquireErr
	}
	if !s.leaseUntil.IsZero() && s.leaseUntil.After(now) && s.leaseOwner != "" && s.leaseOwner != owner {
		return false, nil
	}
	s.leaseOwner = owner
	s.leaseUntil = now.Add(ttl).UTC()
	return true, nil
}

func (s *leaseContractStore) ReleaseSyncLease(_ string, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseCalls++
	if s.leaseOwner == "" || s.leaseOwner == owner {
		s.leaseOwner = ""
		s.leaseUntil = time.Time{}
	}
	return nil
}

func (s *leaseContractStore) snapshotLease() (owner string, until time.Time, calls int, releases int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.leaseOwner, s.leaseUntil, s.leaseCalls, s.releaseCalls
}

func (s *leaseContractStore) forceLease(owner string, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.leaseOwner = owner
	s.leaseUntil = until
}

func (s *leaseContractStore) setAcquireErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acquireErr = err
}

func newTwoProjectMutationStore() *leaseContractStore {
	ls := newLeaseContractStore()
	ls.mutations = []store.SyncMutation{
		{Seq: 1, Entity: "obs", EntityKey: "k1", Op: "upsert", Project: "alpha", Payload: `{"id":"k1"}`},
		{Seq: 2, Entity: "obs", EntityKey: "k2", Op: "upsert", Project: "alpha", Payload: `{"id":"k2"}`},
	}
	return ls
}

func leaseTestConfig() Config {
	cfg := DefaultConfig()
	cfg.TargetKey = "cloud"
	cfg.LeaseOwner = "worker-a"
	cfg.LeaseInterval = 30 * time.Second
	cfg.PushBatchSize = 1
	return cfg
}

func TestCycleOutlivingLeaseIntervalKeepsLeaseExclusive(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := newManualClock(t0)
	ls := newTwoProjectMutationStore()
	tr := newFakeTransport()
	tr.pushResult = &PushMutationsResult{AcceptedSeqs: []int64{1}}

	var pushCalls int
	var competitorErr error
	var competitorAcquired bool
	tr.pushHook = func(string) {
		pushCalls++
		switch pushCalls {
		case 1:
			clock.Advance(20 * time.Second)
		case 2:
			clock.Advance(15 * time.Second) // t0+35s, past the original 30s TTL
			acquired, err := ls.AcquireSyncLease("cloud", "worker-b", 30*time.Second, clock.Now())
			if err != nil {
				competitorErr = err
				return
			}
			competitorAcquired = acquired
		}
	}

	mgr := New(ls, tr, leaseTestConfig())
	mgr.now = clock.Now
	mgr.cycle(context.Background())

	if competitorErr != nil {
		t.Fatalf("competing acquire error: %v", competitorErr)
	}
	if competitorAcquired {
		t.Fatal("competing owner acquired the lease mid-cycle")
	}
	if got := mgr.Status().Phase; got != PhaseHealthy {
		t.Fatalf("phase = %q, want %q", got, PhaseHealthy)
	}
	if got := atomic.LoadInt32(&tr.pushCalls); got != 2 {
		t.Fatalf("push calls = %d, want 2", got)
	}
	owner, until, _, _ := ls.snapshotLease()
	if owner != "worker-a" {
		t.Fatalf("lease owner = %q, want worker-a", owner)
	}
	if !until.After(t0.Add(2 * leaseTestConfig().LeaseInterval)) {
		t.Fatalf("lease_until = %v, want renewal beyond %v to cover whole cycle", until, t0.Add(2*leaseTestConfig().LeaseInterval))
	}
	ls.mu.Lock()
	acked := append([]int64(nil), ls.ackedSeqs...)
	ls.mu.Unlock()
	if len(acked) != 2 {
		t.Fatalf("acked seqs = %v, want both mutations acknowledged", acked)
	}
}

func TestCompetingOwnerAcquiresAfterReleaseAndExpiry(t *testing.T) {
	t.Run("release", func(t *testing.T) {
		t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(t0)
		ls := newLeaseContractStore()
		tr := newFakeTransport()
		cfg := leaseTestConfig()
		mgr := New(ls, tr, cfg)
		mgr.now = clock.Now

		mgr.cycle(context.Background())
		if owner, _, _, _ := ls.snapshotLease(); owner != "worker-a" {
			t.Fatalf("lease owner after cycle = %q, want worker-a", owner)
		}
		mgr.releaseLease()

		acquired, err := ls.AcquireSyncLease("cloud", "worker-b", cfg.LeaseInterval, clock.Now())
		if err != nil || !acquired {
			t.Fatalf("competing acquire after release = (%t, %v), want (true, nil)", acquired, err)
		}
		// Release only clears the caller's own lease.
		if err := ls.ReleaseSyncLease("cloud", "worker-a"); err != nil {
			t.Fatalf("release foreign owner: %v", err)
		}
		if owner, _, _, _ := ls.snapshotLease(); owner != "worker-b" {
			t.Fatalf("foreign release cleared owner %q, want worker-b", owner)
		}
	})

	t.Run("expiry", func(t *testing.T) {
		t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
		clock := newManualClock(t0)
		ls := newLeaseContractStore()
		tr := newFakeTransport()
		cfg := leaseTestConfig()
		mgr := New(ls, tr, cfg)
		mgr.now = clock.Now

		mgr.cycle(context.Background())
		clock.Advance(cfg.LeaseInterval + time.Second)

		acquired, err := ls.AcquireSyncLease("cloud", "worker-b", cfg.LeaseInterval, clock.Now())
		if err != nil || !acquired {
			t.Fatalf("competing acquire after expiry = (%t, %v), want (true, nil)", acquired, err)
		}
	})
}

func TestLostLeaseRenewalStopsCycle(t *testing.T) {
	for _, tc := range []struct {
		name        string
		lose        func(*leaseContractStore, time.Time)
		wantMessage string
	}{
		{
			name: "lease taken by another owner",
			lose: func(ls *leaseContractStore, now time.Time) {
				ls.forceLease("worker-b", now.Add(30*time.Second))
			},
			wantMessage: "could not confirm ownership",
		},
		{
			name: "store error",
			lose: func(ls *leaseContractStore, _ time.Time) {
				ls.setAcquireErr(errors.New("lease store unavailable"))
			},
			wantMessage: "lease store unavailable",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
			clock := newManualClock(t0)
			ls := newTwoProjectMutationStore()
			tr := newFakeTransport()
			tr.pushResult = &PushMutationsResult{AcceptedSeqs: []int64{1}}

			var pushCalls int
			tr.pushHook = func(string) {
				pushCalls++
				if pushCalls == 1 {
					clock.Advance(20 * time.Second) // renewal due before ack
					tc.lose(ls, clock.Now())
				}
			}

			mgr := New(ls, tr, leaseTestConfig())
			mgr.now = clock.Now
			mgr.cycle(context.Background())

			if got := atomic.LoadInt32(&tr.pushCalls); got != 1 {
				t.Fatalf("push calls = %d, want cycle to stop after first push", got)
			}
			if got := atomic.LoadInt32(&tr.pullCalls); got != 0 {
				t.Fatalf("pull calls = %d, want 0 after lost renewal", got)
			}
			ls.mu.Lock()
			acked := append([]int64(nil), ls.ackedSeqs...)
			failureMessage := ls.failureMessage
			ls.mu.Unlock()
			if len(acked) != 0 {
				t.Fatalf("acked seqs = %v, want no acks after lost renewal", acked)
			}
			st := mgr.Status()
			if st.Phase != PhasePushFailed {
				t.Fatalf("phase = %q, want %q", st.Phase, PhasePushFailed)
			}
			if st.ConsecutiveFailures != 1 {
				t.Fatalf("consecutive failures = %d, want 1", st.ConsecutiveFailures)
			}
			if !strings.Contains(st.LastError, "lease") || !strings.Contains(st.LastError, tc.wantMessage) {
				t.Fatalf("last error = %q, want lease failure containing %q", st.LastError, tc.wantMessage)
			}
			if !strings.Contains(failureMessage, tc.wantMessage) {
				t.Fatalf("persisted failure = %q, want lease failure containing %q", failureMessage, tc.wantMessage)
			}
		})
	}
}

func TestCycleShorterThanLeaseIntervalAcquiresOnce(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := newManualClock(t0)
	ls := newTwoProjectMutationStore()
	tr := newFakeTransport()
	tr.pushResult = &PushMutationsResult{AcceptedSeqs: []int64{1}}
	cfg := leaseTestConfig()
	mgr := New(ls, tr, cfg)
	mgr.now = clock.Now

	mgr.cycle(context.Background())

	owner, _, calls, releases := ls.snapshotLease()
	if owner != cfg.LeaseOwner {
		t.Fatalf("lease owner = %q, want %q", owner, cfg.LeaseOwner)
	}
	if calls != 1 {
		t.Fatalf("lease acquire calls = %d, want 1 for a cycle shorter than TTL", calls)
	}
	if releases != 0 {
		t.Fatalf("release calls after short cycle = %d, want 0 until shutdown", releases)
	}

	mgr.releaseLease()
	owner, _, _, releases = ls.snapshotLease()
	if owner != "" {
		t.Fatalf("lease owner after release = %q, want empty", owner)
	}
	if releases != 1 {
		t.Fatalf("release calls after shutdown = %d, want 1", releases)
	}
}
