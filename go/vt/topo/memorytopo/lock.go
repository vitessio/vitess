/*
Copyright 2019 The Vitess Authors.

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

package memorytopo

import (
	"context"
	"fmt"
	"time"

	"vitess.io/vitess/go/vt/topo"
)

// convertError converts a context error into a topo error.
func convertError(err error, nodePath string) error {
	switch err {
	case context.Canceled:
		return topo.NewError(topo.Interrupted, nodePath)
	case context.DeadlineExceeded:
		return topo.NewError(topo.Timeout, nodePath)
	}
	return err
}

// memoryTopoLockDescriptor implements topo.LockDescriptor.
type memoryTopoLockDescriptor struct {
	c       *Conn
	dirPath string
}

// TryLock is part of the topo.Conn interface. It returns NodeExists instead
// of waiting for a held lock.
func (c *Conn) TryLock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	c.factory.callstats.Add([]string{"TryLock"}, 1)

	c.factory.mu.Lock()
	err := c.factory.getOperationError(TryLock, dirPath)
	c.factory.mu.Unlock()
	if err != nil {
		return nil, err
	}

	return c.lock(ctx, dirPath, contents, false, false)
}

// Lock is part of the topo.Conn interface.
func (c *Conn) Lock(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	c.factory.callstats.Add([]string{"Lock"}, 1)

	c.factory.mu.Lock()
	err := c.factory.getOperationError(Lock, dirPath)
	c.factory.mu.Unlock()
	if err != nil {
		return nil, err
	}

	return c.lock(ctx, dirPath, contents, false, true)
}

// LockWithTTL is part of the topo.Conn interface. It behaves the same as Lock
// as TTLs are not supported in memorytopo.
func (c *Conn) LockWithTTL(ctx context.Context, dirPath, contents string, _ time.Duration) (topo.LockDescriptor, error) {
	c.factory.callstats.Add([]string{"LockWithTTL"}, 1)

	c.factory.mu.Lock()
	err := c.factory.getOperationError(Lock, dirPath)
	c.factory.mu.Unlock()
	if err != nil {
		return nil, err
	}

	return c.lock(ctx, dirPath, contents, false, true)
}

// LockName is part of the topo.Conn interface.
func (c *Conn) LockName(ctx context.Context, dirPath, contents string) (topo.LockDescriptor, error) {
	c.factory.callstats.Add([]string{"LockName"}, 1)
	return c.lock(ctx, dirPath, contents, true, true)
}

// Lock is part of the topo.Conn interface.
func (c *Conn) lock(ctx context.Context, dirPath, contents string, named, wait bool) (topo.LockDescriptor, error) {
	for {
		if err := c.dial(ctx); err != nil {
			return nil, err
		}

		c.factory.mu.Lock()

		// Read under the lock, which SetError takes to change it.
		if err := c.factory.err; err != nil {
			c.factory.mu.Unlock()
			return nil, err
		}

		var n *node
		if named {
			n = c.factory.getOrCreatePath(c.cell, dirPath)
		} else {
			n = c.factory.nodeByPath(c.cell, dirPath)
		}
		if n == nil {
			c.factory.mu.Unlock()
			return nil, topo.NewError(topo.NoNode, dirPath)
		}

		if l := n.lock; l != nil {
			// Someone else has the lock. Just wait for it.
			c.factory.mu.Unlock()
			if !wait {
				return nil, topo.NewError(topo.NodeExists, "lock already exists at path "+dirPath)
			}
			select {
			case <-l:
				// Node was unlocked, try again to grab it.
				continue
			case <-ctx.Done():
				// Done waiting
				return nil, convertError(ctx.Err(), dirPath)
			}
		}

		// No one has the lock, grab it.
		n.lock = make(chan struct{})
		n.lockContents = contents
		for _, w := range n.watches {
			if w.lock == nil {
				continue
			}
			w.lock <- contents
		}
		c.factory.mu.Unlock()
		return &memoryTopoLockDescriptor{
			c:       c,
			dirPath: dirPath,
		}, nil
	}
}

// Check is part of the topo.LockDescriptor interface. A lock is lost only
// when a test adds a CheckLock error.
func (ld *memoryTopoLockDescriptor) Check(ctx context.Context) error {
	ld.c.factory.mu.Lock()
	defer ld.c.factory.mu.Unlock()
	return ld.c.factory.getOperationError(CheckLock, ld.dirPath)
}

// Unlock is part of the topo.LockDescriptor interface.
func (ld *memoryTopoLockDescriptor) Unlock(ctx context.Context) error {
	return ld.c.unlock(ctx, ld.dirPath)
}

func (c *Conn) unlock(ctx context.Context, dirPath string) error {
	if c.closed.Load() {
		return ErrConnectionClosed
	}

	c.factory.mu.Lock()
	defer c.factory.mu.Unlock()

	n := c.factory.nodeByPath(c.cell, dirPath)
	if n == nil {
		return topo.NewError(topo.NoNode, dirPath)
	}
	if n.lock == nil {
		return fmt.Errorf("node %v is not locked", dirPath)
	}
	close(n.lock)
	n.lock = nil
	n.lockContents = ""
	return nil
}
