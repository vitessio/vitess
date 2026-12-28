/*
Copyright 2024 The Vitess Authors.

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

package topo

import (
	"context"
	"path"
)

type keyspaceLock struct {
	keyspace string
}

var _ iTopoLock = (*keyspaceLock)(nil)

func (s *keyspaceLock) Type() string {
	return "keyspace"
}

func (s *keyspaceLock) ResourceName() string {
	return s.keyspace
}

func (s *keyspaceLock) Path() string {
	return path.Join(KeyspacesPath, s.keyspace)
}

// LockKeyspace will lock the keyspace, and return:
// - a context with a locksInfo structure for future reference.
// - an unlock method
// - an error if anything failed.
func (ts *Server) LockKeyspace(ctx context.Context, keyspace, action string, opts ...LockOption) (context.Context, func(*error), error) {
	return ts.internalLock(ctx, &keyspaceLock{
		keyspace: keyspace,
	}, action, opts...)
}

// CheckKeyspaceLocked can be called on a context to make sure we have the lock
// for a given keyspace.
func CheckKeyspaceLocked(ctx context.Context, keyspace string) error {
	return checkLocked(ctx, &keyspaceLock{
		keyspace: keyspace,
	})
}

// KeyspaceLockChecker returns a function that checks that the lock that ctx
// holds on keyspace is still held. KeyspaceLockChecker, like CheckKeyspaceLocked,
// waits while another lock is acquired through ctx, but the returned function
// doesn't, so it can keep the lock's lease alive during that wait. The returned
// function must not be called once the lock is released.
func KeyspaceLockChecker(
	ctx context.Context, keyspace string,
) (func(context.Context) error, error) {
	lockDescriptor, err := heldLock(ctx, &keyspaceLock{keyspace: keyspace})
	if err != nil {
		return nil, err
	}
	return lockDescriptor.Check, nil
}
