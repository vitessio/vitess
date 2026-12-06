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

package workflow

import (
	"context"
	"time"

	"vitess.io/vitess/go/vt/logutil"
	"vitess.io/vitess/go/vt/vtctl/workflow/clustermigrate"
)

// Clock abstracts wall-clock reads and sleeps so deterministic simulation tests
// can control virtual time without real sleeps.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

// serverOptions configure a Workflow Server. serverOptions are set by
// the ServerOption values passed to the server functions.
type serverOptions struct {
	logger logutil.Logger

	// clock overrides wall-clock time and sleeps when non-nil.
	clock Clock

	// maxShardConcurrency bounds parallel shard fanout when > 0 (1 = deterministic serial).
	maxShardConcurrency int

	// clusterMigrateOpts forwards extra clustermigrate.Option values (such as
	// BuggifyConfig for DST mutation self-tests).
	clusterMigrateOpts []clustermigrate.Option
}

// ServerOption configures how we perform the certain operations.
type ServerOption interface {
	apply(*serverOptions)
}

// funcServerOption wraps a function that modifies serverOptions into
// an implementation of the ServerOption interface.
type funcServerOption struct {
	f func(*serverOptions)
}

func (fso *funcServerOption) apply(so *serverOptions) {
	fso.f(so)
}

func newFuncServerOption(f func(*serverOptions)) *funcServerOption {
	return &funcServerOption{
		f: f,
	}
}

// WithLogger determines the customer logger to use. If this option
// is not provided then the default system logger will be used.
func WithLogger(l logutil.Logger) ServerOption {
	return newFuncServerOption(func(o *serverOptions) {
		o.logger = l
	})
}

// WithClock overrides wall-clock time and sleep operations on the Server.
func WithClock(c Clock) ServerOption {
	return newFuncServerOption(func(o *serverOptions) {
		o.clock = c
	})
}

// WithClusterMigrateOptions passes extra options to the isolated clustermigrate.Service.
func WithClusterMigrateOptions(opts ...clustermigrate.Option) ServerOption {
	return newFuncServerOption(func(o *serverOptions) {
		o.clusterMigrateOpts = append(o.clusterMigrateOpts, opts...)
	})
}

// WithMaxShardConcurrency limits parallel per-shard fanout (0 = unbounded, 1 = deterministic).
func WithMaxShardConcurrency(limit int) ServerOption {
	return newFuncServerOption(func(o *serverOptions) {
		o.maxShardConcurrency = limit
	})
}

// workflowActionOptions configure a workflow's optional behavior when
// performing actions in the worfklow server. Note: these should be used
// for options that are rarely used so that most callers do not need to
// specify any values for them. workflowActionOptions are set by the
// WorkflowActionOption values passed to the server functions.
type workflowActionOptions struct {
	ignoreSourceKeyspace bool
}

// WorkflowActionOption alters how we perform the certain workflow operations
// in the worfklow server.
type WorkflowActionOption interface {
	apply(*workflowActionOptions)
}

// funcWorkflowActionOption wraps a function that modifies workflowActionOptions
// into an implementation of the WorkflowActionOption interface.
type funcWorkflowActionOption struct {
	f func(*workflowActionOptions)
}

func (fwo *funcWorkflowActionOption) apply(wo *workflowActionOptions) {
	fwo.f(wo)
}

func newFuncWorkflowActionOption(f func(*workflowActionOptions)) *funcWorkflowActionOption {
	return &funcWorkflowActionOption{
		f: f,
	}
}

func IgnoreSourceKeyspace() WorkflowActionOption {
	return newFuncWorkflowActionOption(func(o *workflowActionOptions) {
		o.ignoreSourceKeyspace = true
	})
}
