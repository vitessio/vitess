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

package mysql

import (
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/sqlparser"

	querypb "vitess.io/vitess/go/vt/proto/query"
)

// This file contains the methods needed to execute streaming queries.

// ExecuteStreamFetch starts a streaming query.  Fields(), FetchNext() and
// CloseResult() can be called once this is successful.
// Returns a SQLError.
func (c *Conn) ExecuteStreamFetch(query string) (err error) {
	defer func() {
		if err != nil {
			if sqlerr, ok := err.(*sqlerror.SQLError); ok {
				sqlerr.Query = sqlparser.TruncateQuery(query, c.truncateErrLen)
			}
		}
	}()

	// Sanity check.
	if c.fields != nil {
		return sqlerror.NewSQLError(sqlerror.CRCommandsOutOfSync, sqlerror.SSUnknownSQLState, "streaming query already in progress")
	}

	// From here on, an error other than a server ERR packet can leave part of
	// the response unread, so don't let the next command read it.
	defer func() {
		c.closeIfOutOfSync(err)
	}()

	// Reset the OK packet captured from the previous streaming query.
	c.streamOK = nil

	// Send the query as a COM_QUERY packet.
	if err := c.WriteComQuery(query); err != nil {
		return err
	}

	// Get the result.
	var packetOk PacketOK
	colNumber, err := c.readComQueryResponse(&packetOk)
	if err != nil {
		return err
	}
	if colNumber == 0 {
		// OK packet, means no results. Save an empty Fields array. The OK packet
		// is the only place a no-resultset query's RowsAffected, InsertID, Info
		// and status flags appear, so capture them for the caller, mirroring the
		// Result the buffered ExecuteFetch path builds from the same packet.
		c.streamOK = &sqltypes.Result{
			RowsAffected:        packetOk.affectedRows,
			InsertID:            packetOk.lastInsertID,
			InsertIDChanged:     packetOk.lastInsertID > 0,
			SessionStateChanges: packetOk.sessionStateData,
			StatusFlags:         packetOk.statusFlags,
			Info:                packetOk.info,
		}
		c.fields = make([]*querypb.Field, 0)
		return nil
	}

	// Read the fields, save them.
	fields := make([]querypb.Field, colNumber)
	fieldsPointers := make([]*querypb.Field, colNumber)

	// Read column headers. One packet per column.
	// Build the fields.
	for i := range colNumber {
		fieldsPointers[i] = &fields[i]
		if err := c.readColumnDefinition(fieldsPointers[i], i); err != nil {
			return err
		}
	}

	// Read the EOF after the fields if necessary.
	if c.Capabilities&CapabilityClientDeprecateEOF == 0 {
		// EOF is only present here if it's not deprecated.
		data, err := c.readEphemeralPacket()
		if err != nil {
			return sqlerror.NewSQLErrorf(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "%v", err)
		}
		defer c.recycleReadPacket()
		if c.isEOFPacket(data) {
			// This is what we expect.
			// Warnings and status flags are ignored.
			// goto: end
		} else if isErrorPacket(data) {
			return c.parseServerErrorPacket(data)
		} else {
			return sqlerror.NewSQLErrorf(sqlerror.CRCommandsOutOfSync, sqlerror.SSUnknownSQLState, "unexpected packet after fields: %v", data)
		}
	}

	c.fields = fieldsPointers
	return nil
}

// Fields returns the fields for an ongoing streaming query.
func (c *Conn) Fields() ([]*querypb.Field, error) {
	if c.fields == nil {
		return nil, sqlerror.NewSQLError(sqlerror.CRCommandsOutOfSync, sqlerror.SSUnknownSQLState, "no streaming query in progress")
	}
	if len(c.fields) == 0 {
		// The query returned an empty field list.
		return nil, nil
	}
	return c.fields, nil
}

// FetchNext returns the next result for an ongoing streaming query.
// It returns (nil, nil) if there is nothing more to read.
func (c *Conn) FetchNext(in []sqltypes.Value) ([]sqltypes.Value, error) {
	if c.fields == nil {
		// We are already done, and the result was closed.
		return nil, sqlerror.NewSQLError(sqlerror.CRCommandsOutOfSync, sqlerror.SSUnknownSQLState, "no streaming query in progress")
	}

	if len(c.fields) == 0 {
		// We received no fields, so there is no data.
		return nil, nil
	}

	data, err := c.ReadPacket()
	if err != nil {
		// The response is half read, so we can't tell where it ends. Mark the
		// result done and close the connection so it isn't reused.
		c.fields = nil
		c.Close()
		return nil, err
	}

	if c.isEOFPacket(data) {
		// Warnings and status flags are ignored, but the terminator still has
		// to parse: a truncated one means we can't tell where the response
		// ends, so close the connection like for a malformed row.
		c.fields = nil
		if _, err := c.parseTerminator(data); err != nil {
			c.Close()
			return nil, err
		}
		return nil, nil
	} else if isErrorPacket(data) {
		// An error packet terminates the result set: the server sends nothing
		// further for this query. Mark the result done so a later CloseResult
		// does not block reading packets that will never arrive.
		c.fields = nil
		err, ok := parseErrorPacket(data)
		if !ok {
			// A truncated ERR packet didn't come from the server as is, so we
			// can't be sure the response ended here.
			c.Close()
		}
		return nil, err
	}

	// Regular row.
	row, err := c.parseRow(data, c.fields, readLenEncStringAsBytes, in)
	if err != nil {
		// The rest of the result is still on the socket and we can't trust it
		// enough to drain it, so end the stream and close the connection.
		c.fields = nil
		c.Close()
		return nil, err
	}
	return row, nil
}

// StreamOKResult returns the OK-packet result of the streaming query started by
// the most recent ExecuteStreamFetch when it returned no resultset (e.g. a CALL
// of a procedure that performs DML), or nil when it returned a resultset. It is
// meant to be consulted after the resultset (if any) has been fully fetched.
func (c *Conn) StreamOKResult() *sqltypes.Result {
	return c.streamOK
}

// CloseResult can be used to terminate a streaming query
// early. It just drains the remaining values.
func (c *Conn) CloseResult() {
	row := make([]sqltypes.Value, 0, len(c.fields))
	for c.fields != nil {
		rows, err := c.FetchNext(row[:0])
		if err != nil || rows == nil {
			// We either got an error, or got the last result.
			c.fields = nil
		}
	}
}
