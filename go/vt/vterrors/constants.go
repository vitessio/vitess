/*
Copyright 2021 The Vitess Authors.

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

package vterrors

import "regexp"

// Operation not allowed error
const (
	NotServing   = "operation not allowed in state NOT_SERVING"
	ShuttingDown = "operation not allowed in state SHUTTING_DOWN"
)

// RxOp regex for operation not allowed error
var RxOp = regexp.MustCompile("operation not allowed in state (NOT_SERVING|SHUTTING_DOWN)")

// Constants for error messages
const (
	// TxEngineClosed for transaction engine closed error
	TxEngineClosed = "tx engine can't accept new connections in state %v"

	// PrimaryVindexNotSet is the error message to be used when there is no primary vindex found on a table
	PrimaryVindexNotSet = "table '%s' does not have a primary vindex"

	// WrongTablet for invalid tablet type error
	WrongTablet = "wrong tablet type"

	// WrongKeyspaceShard is the format for a tablet rejecting a target whose
	// keyspace or shard does not match its own; RxWrongKeyspaceShard matches
	// it. Sharing the definition here keeps the producer (the tablet's target
	// validation) and the consumer (vtgate's stale-target classification) on
	// one message shape across the RPC boundary, which a Go error sentinel
	// cannot cross.
	WrongKeyspaceShard = "invalid %s %v does not match expected %v"

	// TxKillerRollback purpose when acquire lock on connection for rolling back transaction.
	TxKillerRollback = "in use: for tx killer rollback"

	// RevertedPartialExec is the error message to be used when a partial DML execution failure is reverted using savepoint.
	RevertedPartialExec = "reverted partial DML execution failure"

	// TxRollbackOnPartialExec is the error message to be used when a transaction is rolled back to reverse changes of partial DML execution
	TxRollbackOnPartialExec = "transaction rolled back to reverse changes of partial DML execution"

	// PartialExecCommitted is the error message to be used when a DML fails on some shards after each shard ran it in
	// autocommit mode, so that there is nothing to roll back on the shards where it succeeded.
	PartialExecCommitted = "partial DML execution: the statement may have been committed on some shards"

	// PartialLookupExecCommitted is the variant of PartialExecCommitted for a write to a lookup vindex table, which
	// VTGate runs on behalf of the client's DML. That write may also have succeeded before another part of the DML
	// failed.
	PartialLookupExecCommitted = "partial DML execution: the write to the lookup vindex table may have been committed on some shards"
)

// ConnectionRefused is for gRPC client not being able to connect to a server
const ConnectionRefused = "connection refused"

// GTIDSetMismatch is the error message prefix when a tablet doesn't have the requested GTID position.
const GTIDSetMismatch = "GTIDSet Mismatch"

// RxWrongTablet regex for invalid tablet type error
var RxWrongTablet = regexp.MustCompile("(wrong|invalid) tablet type")

// RxWrongKeyspaceShard matches WrongKeyspaceShard errors: a tablet rejecting a
// target whose keyspace or shard does not match its own.
var RxWrongKeyspaceShard = regexp.MustCompile("invalid (keyspace|shard) .* does not match expected")

// TxClosed regex for connection closed
var TxClosed = regexp.MustCompile("transaction ([a-z0-9:]+) (?:ended|not found|in use: for tx killer rollback)")
