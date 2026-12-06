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
}

type simTopoFactory struct{}

func ensureSimTopoRegistered() {
	simTopoRegisterOnce.Do(func() {
		topo.RegisterFactory(simTopoType, &simTopoFactory{})
	})
}

func registerSimTopoBackend(ctx context.Context, cluster string, cells []string, faults *FaultController) (string, *topo.Server, func()) {
	ensureSimTopoRegistered()
	id := simTopoNextID.Add(1)
	addr := fmt.Sprintf("sim-%d-%s", id, cluster)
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

	simTopoMu.Lock()
	simTopoRegistry[addr] = &simTopoBackend{
		cluster: cluster,
		factory: memFactory,
		faults:  faults,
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
	return addr, ts, cleanup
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
		faults:  backend.faults,
	}, nil
}

// faultTopoConn wraps a memorytopo topo.Conn to route every operation through
// FaultController while executing real Vitess topo semantics.
type faultTopoConn struct {
	inner   topo.Conn
	cluster string
	faults  *FaultController
}

func (c *faultTopoConn) ListDir(ctx context.Context, dirPath string, full bool) ([]topo.DirEntry, error) {
	if err := c.faults.Check("topo", c.cluster, "ListDir", dirPath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.inner.ListDir(ctx, dirPath, full)
}

func (c *faultTopoConn) Create(ctx context.Context, filePath string, contents []byte) (topo.Version, error) {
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
	return c.inner.Lock(ctx, dirPath, contents)
}

func (c *faultTopoConn) LockWithTTL(ctx context.Context, dirPath, contents string, ttl time.Duration) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "LockWithTTL", dirPath, false); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.inner.LockWithTTL(ctx, dirPath, contents, ttl)
}

func (c *faultTopoConn) LockName(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "LockName", dirPath, false); err != nil {
		return nil, err
	}
	return c.inner.LockName(ctx, dirPath, contents)
}

func (c *faultTopoConn) TryLock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	if err := c.faults.Check("topo", c.cluster, "TryLock", dirPath, false); err != nil {
		return nil, err
	}
	return c.inner.TryLock(ctx, dirPath, contents)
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
