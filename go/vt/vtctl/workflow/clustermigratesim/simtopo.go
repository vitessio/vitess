/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clustermigratesim

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"

	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
)

const simTopoType = "simtopo"

var (
	simTopoRegisterOnce sync.Once
	simTopoNextID       atomic.Uint64
	simTopoMu           sync.RWMutex
	simTopoRegistry     = make(map[string]*simTopoBackend)
)

type simTopoBackend struct {
	cluster string
	factory *memorytopo.Factory
	faults  *FaultController
	locks   *simLockManager
}

type simTopoFactory struct{}

// simLockEntry holds one active SimClock-driven topo lock lease.
type simLockEntry struct {
	id        uint64
	contents  string
	expiresAt time.Time
	expired   bool
}

// simLockManager implements deterministic etcd-like lease-TTL locking driven by
// SimClock so clock jumps or stalled operators can actually lose their lock
// lease and allow a competing operator to enter.
type simLockManager struct {
	mu            sync.Mutex
	clock         *SimClock
	nextID        uint64
	locks         map[string]*simLockEntry
	wake          chan struct{}
	leaseExpiries int64
}

func newSimLockManager(clock *SimClock) *simLockManager {
	m := &simLockManager{
		clock: clock,
		locks: make(map[string]*simLockEntry),
		wake:  make(chan struct{}),
	}
	if clock != nil {
		clock.OnAdvance(func(now time.Time) {
			m.expireLeases(now)
		})
	}
	return m
}

func (m *simLockManager) broadcastLocked() {
	close(m.wake)
	m.wake = make(chan struct{})
}

func (m *simLockManager) expireLeases(now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	for dir, entry := range m.locks {
		if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
			entry.expired = true
			delete(m.locks, dir)
			m.leaseExpiries++
			changed = true
		}
	}
	if changed {
		m.broadcastLocked()
	}
}

func (m *simLockManager) expireAll() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	expired := 0
	for dir, entry := range m.locks {
		entry.expired = true
		delete(m.locks, dir)
		m.leaseExpiries++
		expired++
	}
	if expired > 0 {
		m.broadcastLocked()
	}
	return expired
}

func (m *simLockManager) activeLockCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.locks)
}

func (m *simLockManager) leaseExpiryCount() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.leaseExpiries
}

func (m *simLockManager) lock(ctx context.Context, dirPath, contents string, ttl time.Duration, tryOnly bool) (topo.LockDescriptor, error) {
	if ttl <= 0 {
		ttl = 45 * time.Second
	}
	for {
		m.mu.Lock()
		now := time.Now()
		if m.clock != nil {
			now = m.clock.Now()
		}
		if cur, ok := m.locks[dirPath]; ok {
			if !cur.expiresAt.IsZero() && !now.Before(cur.expiresAt) {
				cur.expired = true
				delete(m.locks, dirPath)
				m.leaseExpiries++
				m.broadcastLocked()
			} else {
				if tryOnly {
					m.mu.Unlock()
					return nil, topo.NewError(topo.NodeExists, dirPath)
				}
				w := m.wake
				m.mu.Unlock()
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-w:
					continue
				}
			}
		}
		m.nextID++
		entry := &simLockEntry{
			id:        m.nextID,
			contents:  contents,
			expiresAt: now.Add(ttl),
		}
		m.locks[dirPath] = entry
		m.mu.Unlock()
		return &simLockDescriptor{
			mgr:     m,
			dirPath: dirPath,
			entry:   entry,
		}, nil
	}
}

type simLockDescriptor struct {
	mgr     *simLockManager
	dirPath string
	entry   *simLockEntry
}

func (d *simLockDescriptor) Check(ctx context.Context) error {
	d.mgr.mu.Lock()
	defer d.mgr.mu.Unlock()
	if d.entry.expired {
		return topo.NewError(topo.Interrupted, "sim: topo lock lease expired for "+d.dirPath)
	}
	if d.mgr.clock != nil && !d.entry.expiresAt.IsZero() && !d.mgr.clock.Now().Before(d.entry.expiresAt) {
		d.entry.expired = true
		if cur := d.mgr.locks[d.dirPath]; cur == d.entry {
			delete(d.mgr.locks, d.dirPath)
			d.mgr.leaseExpiries++
			d.mgr.broadcastLocked()
		}
		return topo.NewError(topo.Interrupted, "sim: topo lock lease expired for "+d.dirPath)
	}
	if cur := d.mgr.locks[d.dirPath]; cur != d.entry {
		return topo.NewError(topo.Interrupted, "sim: topo lock lost for "+d.dirPath)
	}
	return nil
}

func (d *simLockDescriptor) Unlock(ctx context.Context) error {
	d.mgr.mu.Lock()
	defer d.mgr.mu.Unlock()
	if cur := d.mgr.locks[d.dirPath]; cur == d.entry {
		delete(d.mgr.locks, d.dirPath)
		d.mgr.broadcastLocked()
	}
	return nil
}

func ensureSimTopoRegistered() {
	simTopoRegisterOnce.Do(func() {
		topo.RegisterFactory(simTopoType, &simTopoFactory{})
	})
}

func registerSimTopoBackend(ctx context.Context, cluster string, cells []string, faults *FaultController, clock *SimClock) (string, *topo.Server, *simLockManager, func()) {
	ensureSimTopoRegistered()
	id := simTopoNextID.Add(1)
	addr := fmt.Sprintf("sim-%09d-%s", id, cluster)
	memTs, memFactory := memorytopo.NewServerAndFactory(ctx, cells...)
	for _, cell := range cells {
		if err := memTs.UpdateCellInfoFields(ctx, cell, func(ci *topodatapb.CellInfo) error {
			ci.ServerAddress = addr
			ci.Root = "/vitess"
			return nil
		}); err != nil {
			panic(fmt.Sprintf("simtopo: UpdateCellInfoFields(%s) failed: %v", cell, err))
		}
	}

	locks := newSimLockManager(clock)
	simTopoMu.Lock()
	simTopoRegistry[addr] = &simTopoBackend{
		cluster: cluster,
		factory: memFactory,
		faults:  faults,
		locks:   locks,
	}
	simTopoMu.Unlock()

	ts, err := topo.OpenServer(simTopoType, addr, "/vitess")
	if err != nil {
		panic(fmt.Sprintf("simtopo: OpenServer(%s) failed: %v", addr, err))
	}

	cleanup := func() {
		ts.Close()
		memTs.Close()
		simTopoMu.Lock()
		delete(simTopoRegistry, addr)
		simTopoMu.Unlock()
	}
	return addr, ts, locks, cleanup
}

func (f *simTopoFactory) HasGlobalReadOnlyCell(serverAddr, root string) bool {
	return false
}

func (f *simTopoFactory) Create(cell, serverAddr, root string) (topo.Conn, error) {
	simTopoMu.RLock()
	backend := simTopoRegistry[serverAddr]
	simTopoMu.RUnlock()
	if backend == nil {
		return nil, fmt.Errorf("simtopo: unknown backend %q", serverAddr)
	}
	if err := backend.faults.CheckCell(backend.cluster, cell, "Open"); err != nil {
		return nil, err
	}
	if err := backend.faults.Check("topo", backend.cluster, "Open", cell, false); err != nil {
		return nil, err
	}
	inner, err := backend.factory.Create(cell, serverAddr, root)
	if err != nil {
		return nil, err
	}
	return &faultTopoConn{
		inner:   inner,
		cluster: backend.cluster,
		cell:    cell,
		faults:  backend.faults,
		locks:   backend.locks,
	}, nil
}

// faultTopoConn wraps a memorytopo topo.Conn to route every operation through
// FaultController while executing real Vitess topo semantics and SimClock leases.
type faultTopoConn struct {
	inner   topo.Conn
	cluster string
	cell    string
	faults  *FaultController
	locks   *simLockManager
}

func (c *faultTopoConn) checkCell(op string) error {
	if c.cell == "" || c.cell == topo.GlobalCell || c.cell == topo.GlobalReadOnlyCell {
		return nil
	}
	return c.faults.CheckCell(c.cluster, c.cell, op)
}

func (c *faultTopoConn) ListDir(ctx context.Context, dirPath string, full bool) ([]topo.DirEntry, error) {
	if err := c.checkCell("ListDir"); err != nil {
		return nil, err
	}
	if err := c.faults.Check("topo", c.cluster, "ListDir", dirPath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.inner.ListDir(ctx, dirPath, full)
}

func (c *faultTopoConn) Create(ctx context.Context, filePath string, contents []byte) (topo.Version, error) {
	if err := c.checkCell("Create"); err != nil {
		return nil, err
	}
	if err := c.faults.Check("topo", c.cluster, "Create", filePath, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ver, err := c.inner.Create(ctx, filePath, contents)
	if err != nil {
		return nil, err
	}
	if aErr := c.faults.CheckAfter("topo", c.cluster, "Create", filePath); aErr != nil {
		return nil, aErr
	}
	return ver, nil
}

func (c *faultTopoConn) Update(ctx context.Context, filePath string, contents []byte, version topo.Version) (topo.Version, error) {
	if err := c.checkCell("Update"); err != nil {
		return nil, err
	}
	if err := c.faults.Check("topo", c.cluster, "Update", filePath, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ver, err := c.inner.Update(ctx, filePath, contents, version)
	if err != nil {
		return nil, err
	}
	if aErr := c.faults.CheckAfter("topo", c.cluster, "Update", filePath); aErr != nil {
		return nil, aErr
	}
	return ver, nil
}

func (c *faultTopoConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if err := c.checkCell("Get"); err != nil {
		return nil, nil, err
	}
	if err := c.faults.Check("topo", c.cluster, "Get", filePath, false); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return c.inner.Get(ctx, filePath)
}

func (c *faultTopoConn) GetVersion(ctx context.Context, filePath string, version int64) ([]byte, error) {
	if err := c.faults.Check("topo", c.cluster, "GetVersion", filePath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.inner.GetVersion(ctx, filePath, version)
}

func (c *faultTopoConn) List(ctx context.Context, filePathPrefix string) ([]topo.KVInfo, error) {
	if err := c.faults.Check("topo", c.cluster, "List", filePathPrefix, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.inner.List(ctx, filePathPrefix)
}

func (c *faultTopoConn) Delete(ctx context.Context, filePath string, version topo.Version) error {
	if err := c.faults.Check("topo", c.cluster, "Delete", filePath, true); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.inner.Delete(ctx, filePath, version); err != nil {
		return err
	}
	return c.faults.CheckAfter("topo", c.cluster, "Delete", filePath)
}

func (c *faultTopoConn) Lock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "Lock", dirPath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.locks.lock(ctx, dirPath, contents, 0, false)
}

func (c *faultTopoConn) LockWithTTL(ctx context.Context, dirPath, contents string, ttl time.Duration) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "LockWithTTL", dirPath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.locks.lock(ctx, dirPath, contents, ttl, false)
}

func (c *faultTopoConn) LockName(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "LockName", dirPath, false); err != nil {
		return nil, err
	}
	return c.locks.lock(ctx, dirPath, contents, 0, false)
}

func (c *faultTopoConn) TryLock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "TryLock", dirPath, false); err != nil {
		return nil, err
	}
	return c.locks.lock(ctx, dirPath, contents, 0, true)
}

func (c *faultTopoConn) Watch(ctx context.Context, filePath string) (*topo.WatchData, <-chan *topo.WatchData, error) {
	if err := c.faults.Check("topo", c.cluster, "Watch", filePath, false); err != nil {
		return nil, nil, err
	}
	return c.inner.Watch(ctx, filePath)
}

func (c *faultTopoConn) WatchRecursive(ctx context.Context, path string) ([]*topo.WatchDataRecursive, <-chan *topo.WatchDataRecursive, error) {
	if err := c.faults.Check("topo", c.cluster, "WatchRecursive", path, false); err != nil {
		return nil, nil, err
	}
	return c.inner.WatchRecursive(ctx, path)
}

func (c *faultTopoConn) NewLeaderParticipation(name, id string) (topo.LeaderParticipation, error) {
	return c.inner.NewLeaderParticipation(name, id)
}

func (c *faultTopoConn) Close() {
	c.inner.Close()
}
