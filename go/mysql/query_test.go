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
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"vitess.io/vitess/go/mysql/collations"
	"vitess.io/vitess/go/mysql/sqlerror"
	"vitess.io/vitess/go/sqltypes"
	querypb "vitess.io/vitess/go/vt/proto/query"
)

// Utility function to write sql query as packets to test parseComPrepare
func preparePacket(t *testing.T, query string) []byte {
	data := make([]byte, len(query)+1+PacketHeaderSize)
	// Not sure if it makes a difference
	pos := PacketHeaderSize
	pos = writeByte(data, pos, ComPrepare)
	copy(data[pos:], query)
	return data
}

func MockPrepareData(t *testing.T) (*PrepareData, *sqltypes.Result) {
	sql := "select * from test_table where id = ?"

	result := &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:    "id",
				Type:    querypb.Type_INT32,
				Charset: collations.CollationBinaryID,
				Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_INT32, []byte("1")),
			},
		},
		RowsAffected: 1,
	}

	prepare := &PrepareData{
		StatementID: 18,
		PrepareStmt: sql,
		ParamsCount: 1,
		ParamsType:  []int32{263},
		ColumnNames: []string{"id"},
		BindVars: map[string]*querypb.BindVariable{
			"v1": sqltypes.Int32BindVariable(10),
		},
	}

	return prepare, result
}

func TestComInitDB(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	// Write ComInitDB packet, read it, compare.
	if err := cConn.writeComInitDB("my_db"); err != nil {
		require.NoError(t, err)
	}
	data, err := sConn.ReadPacket()
	require.NoErrorf(t, err, "sConn.ReadPacket - ComInitDB failed: %v %v", data, err)
	require.NotEmptyf(t, data, "sConn.ReadPacket - ComInitDB failed: %v", data)
	require.Equalf(t, byte(ComInitDB), data[0], "sConn.ReadPacket - ComInitDB failed: %v", data)
	db := sConn.parseComInitDB(data)
	assert.Equal(t, "my_db", db, "parseComInitDB returned unexpected data: %v", db)
}

// expectComSetOption reads a COM_SET_OPTION packet on sConn, checks that it
// carries the expected operand, and then sends the given response.
func expectComSetOption(t *testing.T, sConn *Conn, operand uint16, respond func() error) {
	t.Helper()

	// A server starts a new packet sequence for every command it reads.
	sConn.sequence = 0

	data, err := sConn.ReadPacket()
	require.NoErrorf(t, err, "sConn.ReadPacket - ComSetOption failed: %v %v", data, err)
	require.NotEmptyf(t, data, "sConn.ReadPacket - ComSetOption failed: %v", data)
	require.Equalf(t, byte(ComSetOption), data[0], "sConn.ReadPacket - ComSetOption failed: %v", data)
	operation, ok := sConn.parseComSetOption(data)
	require.True(t, ok, "parseComSetOption failed unexpectedly")
	require.Equal(t, operand, operation, "parseComSetOption returned unexpected data: %v", operation)
	require.NoError(t, respond())
}

func TestSetMultiStatements(t *testing.T) {
	t.Run("toggles the capability", func(t *testing.T) {
		listener, sConn, cConn := createSocketPair(t)
		t.Cleanup(func() {
			listener.Close()
			sConn.Close()
			cConn.Close()
		})

		for _, on := range []bool{true, true, false, true} {
			operand := multiStatementsOff
			if on {
				operand = multiStatementsOn
			}

			errCh := make(chan error, 1)
			go func() {
				errCh <- cConn.SetMultiStatements(on)
			}()
			expectComSetOption(t, sConn, operand, func() error {
				return sConn.writeEndResult(false, 0, 0, 0)
			})
			require.NoError(t, <-errCh)

			if on {
				require.NotZero(t, cConn.Capabilities&CapabilityClientMultiStatements, "MultiStatements capability must be set after enabling it")
			} else {
				require.Zero(t, cConn.Capabilities&CapabilityClientMultiStatements, "MultiStatements capability must be cleared after disabling it")
			}
		}
	})

	t.Run("starts a new packet sequence", func(t *testing.T) {
		listener, sConn, cConn := createSocketPair(t)
		t.Cleanup(func() {
			listener.Close()
			sConn.Close()
			cConn.Close()
		})

		// Simulate a connection on which a command has already been run.
		cConn.sequence = 5

		errCh := make(chan error, 1)
		go func() {
			errCh <- cConn.SetMultiStatements(true)
		}()
		// The server rejects the packet if it does not start a new sequence.
		expectComSetOption(t, sConn, multiStatementsOn, func() error {
			return sConn.writeEndResult(false, 0, 0, 0)
		})
		require.NoError(t, <-errCh)
	})

	t.Run("keeps the connection usable when the server refuses", func(t *testing.T) {
		listener, sConn, cConn := createSocketPair(t)
		t.Cleanup(func() {
			listener.Close()
			sConn.Close()
			cConn.Close()
		})

		errCh := make(chan error, 1)
		go func() {
			errCh <- cConn.SetMultiStatements(true)
		}()
		expectComSetOption(t, sConn, multiStatementsOn, func() error {
			return sConn.writeErrorPacket(sqlerror.ERUnknownComError, sqlerror.SSNetError, "unknown command")
		})

		err := <-errCh
		require.ErrorContains(t, err, "unknown command")
		require.Zero(t, cConn.Capabilities&CapabilityClientMultiStatements, "MultiStatements capability must stay unset when the server refuses")
		require.False(t, cConn.IsClosed(), "connection must stay usable when the server refuses")
	})

	t.Run("closes the connection when the response is lost", func(t *testing.T) {
		listener, sConn, cConn := createSocketPair(t)
		t.Cleanup(func() {
			listener.Close()
			sConn.Close()
			cConn.Close()
		})

		errCh := make(chan error, 1)
		go func() {
			errCh <- cConn.SetMultiStatements(true)
		}()

		data, err := sConn.ReadPacket()
		require.NoErrorf(t, err, "sConn.ReadPacket - ComSetOption failed: %v %v", data, err)
		require.Equalf(t, byte(ComSetOption), data[0], "sConn.ReadPacket - ComSetOption failed: %v", data)
		// Drop the connection instead of answering: the client cannot know
		// whether the server applied the option.
		sConn.Close()

		require.Error(t, <-errCh)
		require.Zero(t, cConn.Capabilities&CapabilityClientMultiStatements, "MultiStatements capability must stay unset when the response is lost")
		require.True(t, cConn.IsClosed(), "connection must be closed when the response is lost")
	})
}

func TestComStmtPrepare(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	sql := "select * from test_table where id = ?"
	mockData := preparePacket(t, sql)

	if err := cConn.writePacket(mockData); err != nil {
		require.NoError(t, err)
	}

	data, err := sConn.ReadPacket()
	require.NoError(t, err, "sConn.ReadPacket - ComPrepare failed: %v", err)

	parsedQuery := sConn.parseComPrepare(data)
	require.Equal(t, sql, parsedQuery, "Received incorrect query, want: %v, got: %v", sql, parsedQuery)

	prepare, result := MockPrepareData(t)
	sConn.PrepareData = make(map[uint32]*PrepareData)
	sConn.PrepareData[prepare.StatementID] = prepare

	// write the response to the client
	if err := sConn.writePrepare(result.Fields, prepare); err != nil {
		require.NoError(t, err)
	}

	resp, err := cConn.ReadPacket()
	require.NoError(t, err, "cConn.ReadPacket failed: %v", err)
	require.Equal(t, prepare.StatementID, uint32(resp[1]), "Received incorrect Statement ID, want: %v, got: %v", prepare.StatementID, resp[1])
}

func TestComStmtPrepareUpdStmt(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	sql := "UPDATE test SET __bit = ?, __tinyInt = ?, __tinyIntU = ?, __smallInt = ?, __smallIntU = ?, __mediumInt = ?, __mediumIntU = ?, __int = ?, __intU = ?, __bigInt = ?, __bigIntU = ?, __decimal = ?, __float = ?, __double = ?, __date = ?, __datetime = ?, __timestamp = ?, __time = ?, __year = ?, __char = ?, __varchar = ?, __binary = ?, __varbinary = ?, __tinyblob = ?, __tinytext = ?, __blob = ?, __text = ?, __enum = ?, __set = ? WHERE __id = 0"
	mockData := preparePacket(t, sql)

	err := cConn.writePacket(mockData)
	require.NoError(t, err, "writePacket failed")

	data, err := sConn.ReadPacket()
	require.NoError(t, err, "sConn.ReadPacket - ComPrepare failed")

	parsedQuery := sConn.parseComPrepare(data)
	require.Equal(t, sql, parsedQuery, "Received incorrect query")

	paramsCount := uint16(29)
	prepare := &PrepareData{
		StatementID: 1,
		PrepareStmt: sql,
		ParamsCount: paramsCount,
	}
	sConn.PrepareData = make(map[uint32]*PrepareData)
	sConn.PrepareData[prepare.StatementID] = prepare

	// write the response to the client
	err = sConn.writePrepare(nil, prepare)
	require.NoError(t, err, "sConn.writePrepare failed")

	resp, err := cConn.ReadPacket()
	require.NoError(t, err, "cConn.ReadPacket failed")
	require.EqualValues(t, prepare.StatementID, resp[1], "Received incorrect Statement ID")

	for range paramsCount {
		resp, err := cConn.ReadPacket()
		require.NoError(t, err, "cConn.ReadPacket failed")
		require.EqualValues(t, 0xfd, resp[17], "Received incorrect Statement ID")
	}
}

func TestComStmtSendLongData(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	prepare, result := MockPrepareData(t)
	cConn.PrepareData = make(map[uint32]*PrepareData)
	cConn.PrepareData[prepare.StatementID] = prepare
	if err := cConn.writePrepare(result.Fields, prepare); err != nil {
		require.NoError(t, err)
	}

	// Since there's no writeComStmtSendLongData, we'll write a prepareStmt and check if we can read the StatementID
	data, err := sConn.ReadPacket()
	require.NoErrorf(t, err, "sConn.ReadPacket - ComStmtClose failed: %v %v", data, err)
	require.NotEmptyf(t, data, "sConn.ReadPacket - ComStmtClose failed: %v", data)
	stmtID, paramID, chunkData, ok := sConn.parseComStmtSendLongData(data)
	require.True(t, ok, "parseComStmtSendLongData failed")
	require.Equal(t, uint16(1), paramID, "Received incorrect ParamID, want %v, got %v:", paramID, 1)
	require.Equal(t, prepare.StatementID, stmtID, "Received incorrect value, want: %v, got: %v", uint32(data[1]), prepare.StatementID)
	// Check length of chunkData, Since its a subset of `data` and compare with it after we subtract the number of bytes that was read from it.
	// sizeof(uint32) + sizeof(uint16) + 1 = 7
	require.Len(t, chunkData, len(data)-7, "Received bad chunkData")
}

func TestComStmtExecute(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	prepare, _ := MockPrepareData(t)
	cConn.PrepareData = make(map[uint32]*PrepareData)
	cConn.PrepareData[prepare.StatementID] = prepare

	// This is simulated packets for `select * from test_table where id = ?`
	data := []byte{23, 18, 0, 0, 0, 128, 1, 0, 0, 0, 0, 1, 1, 128, 1}

	stmtID, _, err := sConn.parseComStmtExecute(cConn.PrepareData, data)
	require.NoError(t, err, "parseComStmtExeute failed: %v", err)
	require.Equal(t, uint32(18), stmtID, "Parsed incorrect values")
}

// TestComStmtExecuteDecimalParameterIsValidated pins that a binary-protocol
// prepared statement is covered by vtgate's bind variable gate. The client
// picks each parameter's type, and a MYSQL_TYPE_NEWDECIMAL parameter's bytes
// are copied verbatim into a DECIMAL bind variable, a type the encoders write
// into a statement unquoted. Before the gate rejected over-long decimals this
// payload passed sqltypes.NewValue and reached the tablet as SQL text, so a
// MySQL-protocol client had the same splice as a gRPC caller.
func TestComStmtExecuteDecimalParameterIsValidated(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	t.Cleanup(func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	})

	prepare := &PrepareData{
		StatementID: 1,
		PrepareStmt: "select * from test_table where id = :v1",
		ParamsCount: 1,
		ParamsType:  make([]int32, 1),
		BindVars:    map[string]*querypb.BindVariable{},
	}
	payload := []byte(strings.Repeat("1", 80) + "; drop table test_table #")
	data := []byte{
		ComStmtExecute,
		1, 0, 0, 0, // statement id
		0,          // cursor flags
		1, 0, 0, 0, // iteration count
		0,       // null bitmap
		1,       // new params bound
		0xf6, 0, // MYSQL_TYPE_NEWDECIMAL, no flags
		byte(len(payload)), // length-encoded string
	}
	data = append(data, payload...)

	stmtID, _, err := sConn.parseComStmtExecute(map[uint32]*PrepareData{1: prepare}, data)
	require.NoError(t, err)
	require.EqualValues(t, 1, stmtID)

	// The client's bytes, unparsed, under the type the client chose.
	bv := prepare.BindVars["v1"]
	require.NotNil(t, bv)
	assert.Equal(t, querypb.Type_DECIMAL, bv.Type)
	assert.Equal(t, payload, bv.Value)

	// vtgate.Execute runs this before anything else.
	err = sqltypes.ValidateBindVariables(prepare.BindVars)
	require.ErrorContains(t, err, "v1: invalid DECIMAL literal")
}

func TestComStmtExecuteUpdStmt(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	prepareDataMap := map[uint32]*PrepareData{
		1: {
			StatementID: 1,
			ParamsCount: 29,
			ParamsType:  make([]int32, 29),
			BindVars:    map[string]*querypb.BindVariable{},
		},
	}

	// This is simulated packets for update query
	data := []byte{
		0x29, 0x01, 0x00, 0x00, 0x17, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x01, 0x10, 0x00, 0x01, 0x00, 0x01, 0x80, 0x02, 0x00, 0x02, 0x80, 0x03, 0x00, 0x03,
		0x80, 0x03, 0x00, 0x03, 0x80, 0x08, 0x00, 0x08, 0x80, 0x00, 0x00, 0x04, 0x00, 0x05, 0x00, 0x0a,
		0x00, 0x0c, 0x00, 0x07, 0x00, 0x0b, 0x00, 0x0d, 0x80, 0xfe, 0x00, 0xfe, 0x00, 0xfc, 0x00, 0xfc,
		0x00, 0xfc, 0x00, 0xfe, 0x00, 0xfc, 0x00, 0xfe, 0x00, 0xfe, 0x00, 0xfe, 0x00, 0x08, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00, 0xaa, 0xe0, 0x80, 0xff, 0x00, 0x80, 0xff, 0xff, 0x00, 0x00, 0x80, 0xff,
		0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00, 0x80, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x80, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x15, 0x31, 0x32, 0x33,
		0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x2e, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37,
		0x38, 0x39, 0xd0, 0x0f, 0x49, 0x40, 0x44, 0x17, 0x41, 0x54, 0xfb, 0x21, 0x09, 0x40, 0x04, 0xe0,
		0x07, 0x08, 0x08, 0x0b, 0xe0, 0x07, 0x08, 0x08, 0x11, 0x19, 0x3b, 0x00, 0x00, 0x00, 0x00, 0x0b,
		0xe0, 0x07, 0x08, 0x08, 0x11, 0x19, 0x3b, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x01, 0x08, 0x00, 0x00,
		0x00, 0x07, 0x3b, 0x3b, 0x00, 0x00, 0x00, 0x00, 0x04, 0x31, 0x39, 0x39, 0x39, 0x08, 0x31, 0x32,
		0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x0c, 0xe9, 0x9f, 0xa9, 0xe5, 0x86, 0xac, 0xe7, 0x9c, 0x9f,
		0xe8, 0xb5, 0x9e, 0x08, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x08, 0x31, 0x32, 0x33,
		0x34, 0x35, 0x36, 0x37, 0x38, 0x08, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x0c, 0xe9,
		0x9f, 0xa9, 0xe5, 0x86, 0xac, 0xe7, 0x9c, 0x9f, 0xe8, 0xb5, 0x9e, 0x08, 0x31, 0x32, 0x33, 0x34,
		0x35, 0x36, 0x37, 0x38, 0x0c, 0xe9, 0x9f, 0xa9, 0xe5, 0x86, 0xac, 0xe7, 0x9c, 0x9f, 0xe8, 0xb5,
		0x9e, 0x03, 0x66, 0x6f, 0x6f, 0x07, 0x66, 0x6f, 0x6f, 0x2c, 0x62, 0x61, 0x72,
	}

	stmtID, _, err := sConn.parseComStmtExecute(prepareDataMap, data[4:]) // first 4 are header
	require.NoError(t, err)
	require.EqualValues(t, 1, stmtID)

	prepData := prepareDataMap[stmtID]
	assert.EqualValues(t, querypb.Type_BIT, prepData.ParamsType[0], "got: %s", querypb.Type(prepData.ParamsType[0]))
	assert.EqualValues(t, querypb.Type_INT8, prepData.ParamsType[1], "got: %s", querypb.Type(prepData.ParamsType[1]))
	assert.EqualValues(t, querypb.Type_INT8, prepData.ParamsType[2], "got: %s", querypb.Type(prepData.ParamsType[2]))
	assert.EqualValues(t, querypb.Type_INT16, prepData.ParamsType[3], "got: %s", querypb.Type(prepData.ParamsType[3]))
	assert.EqualValues(t, querypb.Type_INT16, prepData.ParamsType[4], "got: %s", querypb.Type(prepData.ParamsType[4]))
	assert.EqualValues(t, querypb.Type_INT32, prepData.ParamsType[5], "got: %s", querypb.Type(prepData.ParamsType[5]))
	assert.EqualValues(t, querypb.Type_INT32, prepData.ParamsType[6], "got: %s", querypb.Type(prepData.ParamsType[6]))
	assert.EqualValues(t, querypb.Type_INT32, prepData.ParamsType[7], "got: %s", querypb.Type(prepData.ParamsType[7]))
	assert.EqualValues(t, querypb.Type_INT32, prepData.ParamsType[8], "got: %s", querypb.Type(prepData.ParamsType[8]))
	assert.EqualValues(t, querypb.Type_INT64, prepData.ParamsType[9], "got: %s", querypb.Type(prepData.ParamsType[9]))
	assert.EqualValues(t, querypb.Type_INT64, prepData.ParamsType[10], "got: %s", querypb.Type(prepData.ParamsType[10]))
	assert.EqualValues(t, querypb.Type_DECIMAL, prepData.ParamsType[11], "got: %s", querypb.Type(prepData.ParamsType[11]))
	assert.EqualValues(t, querypb.Type_FLOAT32, prepData.ParamsType[12], "got: %s", querypb.Type(prepData.ParamsType[12]))
	assert.EqualValues(t, querypb.Type_FLOAT64, prepData.ParamsType[13], "got: %s", querypb.Type(prepData.ParamsType[13]))
	assert.EqualValues(t, querypb.Type_DATE, prepData.ParamsType[14], "got: %s", querypb.Type(prepData.ParamsType[14]))
	assert.EqualValues(t, querypb.Type_DATETIME, prepData.ParamsType[15], "got: %s", querypb.Type(prepData.ParamsType[15]))
	assert.EqualValues(t, querypb.Type_TIMESTAMP, prepData.ParamsType[16], "got: %s", querypb.Type(prepData.ParamsType[16]))
	assert.EqualValues(t, querypb.Type_TIME, prepData.ParamsType[17], "got: %s", querypb.Type(prepData.ParamsType[17]))
	assert.EqualValues(t, querypb.Type_YEAR, prepData.ParamsType[18], "got: %s", querypb.Type(prepData.ParamsType[18]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[19], "got: %s", querypb.Type(prepData.ParamsType[19]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[20], "got: %s", querypb.Type(prepData.ParamsType[20]))
	assert.EqualValues(t, querypb.Type_TEXT, prepData.ParamsType[21], "got: %s", querypb.Type(prepData.ParamsType[21]))
	assert.EqualValues(t, querypb.Type_TEXT, prepData.ParamsType[22], "got: %s", querypb.Type(prepData.ParamsType[22]))
	assert.EqualValues(t, querypb.Type_TEXT, prepData.ParamsType[23], "got: %s", querypb.Type(prepData.ParamsType[23]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[24], "got: %s", querypb.Type(prepData.ParamsType[24]))
	assert.EqualValues(t, querypb.Type_TEXT, prepData.ParamsType[25], "got: %s", querypb.Type(prepData.ParamsType[25]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[26], "got: %s", querypb.Type(prepData.ParamsType[26]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[27], "got: %s", querypb.Type(prepData.ParamsType[27]))
	assert.EqualValues(t, querypb.Type_CHAR, prepData.ParamsType[28], "got: %s", querypb.Type(prepData.ParamsType[28]))
}

func TestComStmtClose(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	prepare, result := MockPrepareData(t)
	cConn.PrepareData = make(map[uint32]*PrepareData)
	cConn.PrepareData[prepare.StatementID] = prepare
	if err := cConn.writePrepare(result.Fields, prepare); err != nil {
		require.NoError(t, err)
	}

	// Since there's no writeComStmtClose, we'll write a prepareStmt and check if we can read the StatementID
	data, err := sConn.ReadPacket()
	require.NoErrorf(t, err, "sConn.ReadPacket - ComStmtClose failed: %v %v", data, err)
	require.NotEmptyf(t, data, "sConn.ReadPacket - ComStmtClose failed: %v", data)
	stmtID, ok := sConn.parseComStmtClose(data)
	require.True(t, ok, "parseComStmtClose failed")
	require.Equal(t, prepare.StatementID, stmtID, "Received incorrect value, want: %v, got: %v", uint32(data[1]), prepare.StatementID)
}

// This test has been added to verify that IO errors in a connection lead to SQL Server lost errors
// So that we end up closing the connection higher up the stack and not reusing it.
// This test was added in response to a panic that was run into.
func TestSQLErrorOnServerClose(t *testing.T) {
	// Create socket pair for the server and client
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	err := cConn.WriteComQuery("close before rows read")
	require.NoError(t, err)

	handler := &testRun{}
	_ = sConn.handleNextCommand(handler)

	// From the server we will receive a field packet which the client will read
	// At that point, if the server crashes and closes the connection.
	// We should be getting a Connection lost error.
	_, _, _, err = cConn.ReadQueryResult(100, true)
	require.Error(t, err)
	require.True(t, sqlerror.IsConnLostDuringQuery(err), err.Error())
}

func TestQueries(t *testing.T) {
	listener, sConn, cConn := createSocketPair(t)
	defer func() {
		listener.Close()
		sConn.Close()
		cConn.Close()
	}()

	// Smallest result
	checkQuery(t, "tiny", sConn, cConn, &sqltypes.Result{})

	// Typical Insert result
	checkQuery(t, "insert", sConn, cConn, &sqltypes.Result{
		RowsAffected:    0x8010203040506070,
		InsertID:        0x0102030405060708,
		InsertIDChanged: true,
	})

	// Typical Select with TYPE_AND_NAME.
	// One value is also NULL.
	checkQuery(t, "type and name", sConn, cConn, &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:    "id",
				Type:    querypb.Type_INT32,
				Charset: collations.CollationBinaryID,
				Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
			},
			{
				Name:    "name",
				Type:    querypb.Type_VARCHAR,
				Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_INT32, []byte("10")),
				sqltypes.MakeTrusted(querypb.Type_VARCHAR, []byte("nice name")),
			},
			{
				sqltypes.MakeTrusted(querypb.Type_INT32, []byte("20")),
				sqltypes.NULL,
			},
		},
	})

	// Typical Select with TYPE_AND_NAME.
	// All types are represented.
	// One row has all NULL values.
	checkQuery(t, "all types", sConn, cConn, &sqltypes.Result{
		Fields: []*querypb.Field{
			{Name: "Type_INT8     ", Type: querypb.Type_INT8, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_UINT8    ", Type: querypb.Type_UINT8, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Type_INT16    ", Type: querypb.Type_INT16, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_UINT16   ", Type: querypb.Type_UINT16, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Type_INT24    ", Type: querypb.Type_INT24, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_UINT24   ", Type: querypb.Type_UINT24, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Type_INT32    ", Type: querypb.Type_INT32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_UINT32   ", Type: querypb.Type_UINT32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Type_INT64    ", Type: querypb.Type_INT64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_UINT64   ", Type: querypb.Type_UINT64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG | querypb.MySqlFlag_UNSIGNED_FLAG)},
			{Name: "Type_FLOAT32  ", Type: querypb.Type_FLOAT32, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_FLOAT64  ", Type: querypb.Type_FLOAT64, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_TIMESTAMP", Type: querypb.Type_TIMESTAMP, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG | querypb.MySqlFlag_TIMESTAMP_FLAG)},
			{Name: "Type_DATE     ", Type: querypb.Type_DATE, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_TIME     ", Type: querypb.Type_TIME, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_DATETIME ", Type: querypb.Type_DATETIME, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_YEAR     ", Type: querypb.Type_YEAR, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_UNSIGNED_FLAG | querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_DECIMAL  ", Type: querypb.Type_DECIMAL, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_NUM_FLAG)},
			{Name: "Type_TEXT     ", Type: querypb.Type_TEXT, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "Type_BLOB     ", Type: querypb.Type_BLOB, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_VARCHAR  ", Type: querypb.Type_VARCHAR, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "Type_VARBINARY", Type: querypb.Type_VARBINARY, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_CHAR     ", Type: querypb.Type_CHAR, Charset: uint32(collations.MySQL8().DefaultConnectionCharset())},
			{Name: "Type_BINARY   ", Type: querypb.Type_BINARY, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_BIT      ", Type: querypb.Type_BIT, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG)},
			{Name: "Type_ENUM     ", Type: querypb.Type_ENUM, Charset: uint32(collations.MySQL8().DefaultConnectionCharset()), Flags: uint32(querypb.MySqlFlag_ENUM_FLAG)},
			{Name: "Type_SET      ", Type: querypb.Type_SET, Charset: uint32(collations.MySQL8().DefaultConnectionCharset()), Flags: uint32(querypb.MySqlFlag_SET_FLAG)},
			// Skip TUPLE, not possible in Result.
			{Name: "Type_GEOMETRY ", Type: querypb.Type_GEOMETRY, Charset: collations.CollationBinaryID, Flags: uint32(querypb.MySqlFlag_BINARY_FLAG | querypb.MySqlFlag_BLOB_FLAG)},
			{Name: "Type_JSON     ", Type: querypb.Type_JSON, Charset: collations.CollationUtf8mb4ID},
			{Name: "Type_VECTOR   ", Type: querypb.Type_VECTOR, Charset: collations.CollationBinaryID},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_INT8, []byte("Type_INT8")),
				sqltypes.MakeTrusted(querypb.Type_UINT8, []byte("Type_UINT8")),
				sqltypes.MakeTrusted(querypb.Type_INT16, []byte("Type_INT16")),
				sqltypes.MakeTrusted(querypb.Type_UINT16, []byte("Type_UINT16")),
				sqltypes.MakeTrusted(querypb.Type_INT24, []byte("Type_INT24")),
				sqltypes.MakeTrusted(querypb.Type_UINT24, []byte("Type_UINT24")),
				sqltypes.MakeTrusted(querypb.Type_INT32, []byte("Type_INT32")),
				sqltypes.MakeTrusted(querypb.Type_UINT32, []byte("Type_UINT32")),
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("Type_INT64")),
				sqltypes.MakeTrusted(querypb.Type_UINT64, []byte("Type_UINT64")),
				sqltypes.MakeTrusted(querypb.Type_FLOAT32, []byte("Type_FLOAT32")),
				sqltypes.MakeTrusted(querypb.Type_FLOAT64, []byte("Type_FLOAT64")),
				sqltypes.MakeTrusted(querypb.Type_TIMESTAMP, []byte("Type_TIMESTAMP")),
				sqltypes.MakeTrusted(querypb.Type_DATE, []byte("Type_DATE")),
				sqltypes.MakeTrusted(querypb.Type_TIME, []byte("Type_TIME")),
				sqltypes.MakeTrusted(querypb.Type_DATETIME, []byte("Type_DATETIME")),
				sqltypes.MakeTrusted(querypb.Type_YEAR, []byte("Type_YEAR")),
				sqltypes.MakeTrusted(querypb.Type_DECIMAL, []byte("Type_DECIMAL")),
				sqltypes.MakeTrusted(querypb.Type_TEXT, []byte("Type_TEXT")),
				sqltypes.MakeTrusted(querypb.Type_BLOB, []byte("Type_BLOB")),
				sqltypes.MakeTrusted(querypb.Type_VARCHAR, []byte("Type_VARCHAR")),
				sqltypes.MakeTrusted(querypb.Type_VARBINARY, []byte("Type_VARBINARY")),
				sqltypes.MakeTrusted(querypb.Type_CHAR, []byte("Type_CHAR")),
				sqltypes.MakeTrusted(querypb.Type_BINARY, []byte("Type_BINARY")),
				sqltypes.MakeTrusted(querypb.Type_BIT, []byte("Type_BIT")),
				sqltypes.MakeTrusted(querypb.Type_ENUM, []byte("Type_ENUM")),
				sqltypes.MakeTrusted(querypb.Type_SET, []byte("Type_SET")),
				sqltypes.MakeTrusted(querypb.Type_GEOMETRY, []byte("Type_GEOMETRY")),
				sqltypes.MakeTrusted(querypb.Type_JSON, []byte("Type_JSON")),
				sqltypes.MakeTrusted(querypb.Type_VECTOR, []byte("Type_VECTOR")),
			},
			{
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
				sqltypes.NULL,
			},
		},
	})

	// Typical Select with TYPE_AND_NAME.
	// First value first column is an empty string, so it's encoded as 0.
	checkQuery(t, "first empty string", sConn, cConn, &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Name:    "name",
				Type:    querypb.Type_VARCHAR,
				Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_VARCHAR, []byte("")),
			},
			{
				sqltypes.MakeTrusted(querypb.Type_VARCHAR, []byte("nice name")),
			},
		},
	})

	// Typical Select with TYPE_ONLY.
	checkQuery(t, "type only", sConn, cConn, &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:    querypb.Type_INT64,
				Charset: collations.CollationBinaryID,
				Flags:   uint32(querypb.MySqlFlag_NUM_FLAG),
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("10")),
			},
			{
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("20")),
			},
		},
	})

	// Typical Select with ALL.
	checkQuery(t, "complete", sConn, cConn, &sqltypes.Result{
		Fields: []*querypb.Field{
			{
				Type:         querypb.Type_INT64,
				Name:         "cool column name",
				Table:        "table name",
				OrgTable:     "org table",
				Database:     "fine db",
				OrgName:      "crazy org",
				ColumnLength: 0x80020304,
				Charset:      0x1234,
				Decimals:     36,
				Flags: uint32(querypb.MySqlFlag_NOT_NULL_FLAG |
					querypb.MySqlFlag_PRI_KEY_FLAG |
					querypb.MySqlFlag_PART_KEY_FLAG |
					querypb.MySqlFlag_NUM_FLAG),
			},
		},
		Rows: [][]sqltypes.Value{
			{
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("10")),
			},
			{
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("20")),
			},
			{
				sqltypes.MakeTrusted(querypb.Type_INT64, []byte("30")),
			},
		},
	})
}

func checkQuery(t *testing.T, query string, sConn, cConn *Conn, result *sqltypes.Result) {
	// The protocol depends on the CapabilityClientDeprecateEOF flag.
	// So we want to test both cases.

	sConn.Capabilities = 0
	cConn.Capabilities = 0
	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, true /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, false /* wantfields */, true /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, false /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, false /* wantfields */, false /* allRows */, false /* warnings */)

	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, true /* allRows */, true /* warnings */)

	sConn.Capabilities = CapabilityClientDeprecateEOF
	cConn.Capabilities = CapabilityClientDeprecateEOF
	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, true /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, false /* wantfields */, true /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, false /* allRows */, false /* warnings */)
	checkQueryInternal(t, query, sConn, cConn, result, false /* wantfields */, false /* allRows */, false /* warnings */)

	checkQueryInternal(t, query, sConn, cConn, result, true /* wantfields */, true /* allRows */, true /* warnings */)
}

func checkQueryInternal(t *testing.T, query string, sConn, cConn *Conn, result *sqltypes.Result, wantfields, allRows, warnings bool) {
	if sConn.Capabilities&CapabilityClientDeprecateEOF > 0 {
		query += " NOEOF"
	} else {
		query += " EOF"
	}
	if wantfields {
		query += " FIELDS"
	} else {
		query += " NOFIELDS"
	}
	if allRows {
		query += " ALL"
	} else {
		query += " PARTIAL"
	}

	var warningCount uint16
	if warnings {
		query += " WARNINGS"
		warningCount = 99
	} else {
		query += " NOWARNINGS"
	}

	var fatalError string
	// Use a go routine to run ExecuteFetch.
	wg := sync.WaitGroup{}
	wg.Go(func() {
		maxrows := 10000
		if !allRows {
			// Asking for just one row max. The results that have more will fail.
			maxrows = 1
		}
		got, gotWarnings, err := cConn.ExecuteFetchWithWarningCount(query, maxrows, wantfields)
		if !allRows && len(result.Rows) > 1 {
			if err == nil || !strings.Contains(err.Error(), "Row count exceeded") {
				fatalError = fmt.Sprintf("expected 'Row count exceeded' error, got: %v", err)
			}
			return
		}
		if err != nil {
			fatalError = fmt.Sprintf("executeFetch failed: %v", err)
			return
		}
		expected := *result
		if !wantfields {
			expected.Fields = nil
		}
		if !got.Equal(&expected) {
			for i, f := range got.Fields {
				if i < len(expected.Fields) && !proto.Equal(f, expected.Fields[i]) {
					t.Logf("Query = %v", query)
					t.Logf("Got      field(%v) = %v", i, f)
					t.Logf("Expected field(%v) = %v", i, expected.Fields[i])
				}
			}
			fatalError = fmt.Sprintf("ExecuteFetch(wantfields=%v) returned:\n%v\nBut was expecting:\n%v", wantfields, got, expected)
			return
		}

		if gotWarnings != warningCount {
			assert.Failf(t, "ExecuteFetch warnings mismatch", "ExecuteFetch(%v) expected %v warnings got %v", query, warningCount, gotWarnings)
			return
		}

		// Test ExecuteStreamFetch, build a Result.
		expected = *result
		if err := cConn.ExecuteStreamFetch(query); err != nil {
			fatalError = fmt.Sprintf("ExecuteStreamFetch(%v) failed: %v", query, err)
			return
		}
		got = &sqltypes.Result{}
		got.RowsAffected = result.RowsAffected
		got.InsertID = result.InsertID
		got.InsertIDChanged = result.InsertIDUpdated()
		got.Fields, err = cConn.Fields()
		if err != nil {
			fatalError = fmt.Sprintf("Fields(%v) failed: %v", query, err)
			return
		}
		if len(got.Fields) == 0 {
			got.Fields = nil
		}
		for {
			row, err := cConn.FetchNext(nil)
			if err != nil {
				fatalError = fmt.Sprintf("FetchNext(%v) failed: %v", query, err)
				return
			}
			if row == nil {
				// Done.
				break
			}
			got.Rows = append(got.Rows, row)
		}
		cConn.CloseResult()

		if !got.Equal(&expected) {
			for i, f := range got.Fields {
				if i < len(expected.Fields) && !proto.Equal(f, expected.Fields[i]) {
					t.Logf("========== Got      field(%v) = %v", i, f)
					t.Logf("========== Expected field(%v) = %v", i, expected.Fields[i])
				}
			}
			for i, row := range got.Rows {
				if i < len(expected.Rows) && !reflect.DeepEqual(row, expected.Rows[i]) {
					t.Logf("========== Got      row(%v) = %v", i, RowString(row))
					t.Logf("========== Expected row(%v) = %v", i, RowString(expected.Rows[i]))
				}
			}
			if expected.RowsAffected != got.RowsAffected {
				t.Logf("========== Got      RowsAffected = %v", got.RowsAffected)
				t.Logf("========== Expected RowsAffected = %v", expected.RowsAffected)
			}
			assert.Failf(t, "ExecuteStreamFetch result mismatch", "\nExecuteStreamFetch(%v) returned:\n%+v\nBut was expecting:\n%+v\n", query, got, &expected)
		}
	})

	// The other side gets the request, and sends the result.
	// Twice, once for ExecuteFetch, once for ExecuteStreamFetch.
	count := 2
	if !allRows && len(result.Rows) > 1 {
		// short-circuit one test, the go routine returned and didn't
		// do the streaming query.
		count--
	}

	handler := testHandler{
		result:   result,
		warnings: warningCount,
	}

	for i := 0; i < count; i++ {
		kontinue := sConn.handleNextCommand(&handler)
		require.True(t, kontinue, "error handling command: %d", i)
	}

	wg.Wait()
	require.Empty(t, fatalError, fatalError)
}

func RowString(row []sqltypes.Value) string {
	l := len(row)
	result := fmt.Sprintf("%v values:", l)
	var resultSb767 strings.Builder
	for _, val := range row {
		fmt.Fprintf(&resultSb767, " %v", val)
	}
	result += resultSb767.String()
	return result
}

// TestVal2MySQLZeroDateTime verifies that the MySQL zero DATE/DATETIME/TIMESTAMP
// value is serialized in the binary protocol as a zero-length value, matching
// what MySQL itself emits, so clients decode it identically over the text and
// binary protocols.
func TestVal2MySQLZeroDateTime(t *testing.T) {
	testcases := []struct {
		name string
		val  sqltypes.Value
	}{
		{"datetime", sqltypes.MakeTrusted(sqltypes.Datetime, []byte("0000-00-00 00:00:00"))},
		{"datetime with microseconds", sqltypes.MakeTrusted(sqltypes.Datetime, []byte("0000-00-00 00:00:00.000000"))},
		{"date", sqltypes.MakeTrusted(sqltypes.Date, []byte("0000-00-00"))},
		{"timestamp", sqltypes.MakeTrusted(sqltypes.Timestamp, []byte("0000-00-00 00:00:00"))},
	}
	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			out, err := val2MySQL(tc.val)
			require.NoError(t, err)
			require.Equal(t, []byte{0x00}, out)

			l, err := val2MySQLLen(tc.val)
			require.NoError(t, err)
			require.Equal(t, len(out), l)
		})
	}
}

// TestVal2MySQLNonZeroDateTime guards that a non-zero DATE/DATETIME value keeps
// its full binary encoding and is not mistaken for the zero value.
func TestVal2MySQLNonZeroDateTime(t *testing.T) {
	dt := sqltypes.MakeTrusted(sqltypes.Datetime, []byte("2020-01-02 03:04:05"))
	out, err := val2MySQL(dt)
	require.NoError(t, err)
	require.Equal(t, byte(0x07), out[0])
	l, err := val2MySQLLen(dt)
	require.NoError(t, err)
	require.Equal(t, len(out), l)

	// A year of "0001" contains a non-zero digit and must not be treated as zero.
	d := sqltypes.MakeTrusted(sqltypes.Date, []byte("0001-00-00"))
	out, err = val2MySQL(d)
	require.NoError(t, err)
	require.Equal(t, byte(0x04), out[0])
}

// TestIsZeroDateTime pins the exact set of textual forms treated as the MySQL
// zero temporal value. Only the canonical zero DATE/DATETIME/TIMESTAMP forms
// (including all-zero fractional seconds) are zero; malformed values fall
// through to the normal length-based path instead of being silently accepted
// as a zero-length date.
func TestIsZeroDateTime(t *testing.T) {
	testcases := []struct {
		raw  string
		want bool
	}{
		{"0000-00-00", true},
		{"0000-00-00 00:00:00", true},
		{"0000-00-00 00:00:00.0", true},
		{"0000-00-00 00:00:00.000000", true},
		{"", false},
		{"2020-01-02 03:04:05", false},
		{"0001-00-00", false},
		{"0000-00-00 00:00:01", false},
		{"----", false},
		{"0000/00/00", false},
		{"0000-00-00 00:00:00.", false},
		{"0000-00-00 00:00:00.0000000", false}, // 7 fractional digits
		{"0000-00-00 00:00:00.00000a", false},
	}
	for _, tc := range testcases {
		t.Run(tc.raw, func(t *testing.T) {
			assert.Equal(t, tc.want, isZeroDateTime([]byte(tc.raw)))
		})
	}
}

// rowPacket builds a text-protocol row packet. A nil value is encoded as SQL NULL,
// an empty-but-non-nil one as a zero-length string, since the two take different
// branches in parseRow and must not be confused for each other.
func rowPacket(t testing.TB, values [][]byte) []byte {
	size := 0
	for _, v := range values {
		if v == nil {
			size++
			continue
		}
		size += lenEncStringSize(string(v))
	}

	data := make([]byte, size)
	pos := 0
	for _, v := range values {
		if v == nil {
			pos = writeByte(data, pos, NullValue)
			continue
		}
		pos = writeLenEncString(data, pos, string(v))
	}
	require.Equal(t, size, pos, "row packet size mismatch")
	return data
}

func varcharFields(n int) []*querypb.Field {
	fields := make([]*querypb.Field, n)
	for i := range fields {
		fields[i] = &querypb.Field{
			Name:    fmt.Sprintf("c%d", i),
			Type:    querypb.Type_VARCHAR,
			Charset: uint32(collations.MySQL8().DefaultConnectionCharset()),
		}
	}
	return fields
}

// parseRowCopyShapes returns the row shapes the per-row copy has to handle. The NULL
// and zero-length cases are the interesting ones: a NULL holds no bytes at all, and a
// zero-length value still has to be rewritten rather than left aliasing the packet.
func parseRowCopyShapes() []struct {
	name   string
	values [][]byte
} {
	wide := make([][]byte, 20)
	for i := range wide {
		wide[i] = []byte(fmt.Sprintf("value-%d", i))
	}

	return []struct {
		name   string
		values [][]byte
	}{
		{"narrow", [][]byte{[]byte("10"), []byte("nice name")}},
		{"wide", wide},
		{"all NULL", [][]byte{nil, nil, nil}},
		{"all empty", [][]byte{{}, {}, {}}},
		{"leading empty", [][]byte{{}, []byte("a"), []byte("b")}},
		{"trailing empty", [][]byte{[]byte("a"), []byte("b"), {}}},
		{"interleaved NULL and empty", [][]byte{nil, {}, []byte("a"), nil, {}, []byte("b")}},
		{"single large value", [][]byte{[]byte(strings.Repeat("x", 1<<16))}},
	}
}

// TestParseRowCopyAllocations pins the allocation count the per-row copy exists for:
// 2 per row whatever its width, against 1+C for a copy per value.
func TestParseRowCopyAllocations(t *testing.T) {
	const cols = 20
	values := make([][]byte, cols)
	for i := range values {
		values[i] = []byte(fmt.Sprintf("value-%d", i))
	}
	data := rowPacket(t, values)
	fields := varcharFields(cols)

	c := &Conn{}
	var sink []sqltypes.Value
	var err error

	perValue := testing.AllocsPerRun(100, func() {
		sink, err = c.parseRow(data, fields, readLenEncStringAsBytesCopy, nil)
	})
	require.NoError(t, err)
	require.Len(t, sink, cols)
	assert.Equal(t, float64(1+cols), perValue, "a copy per value allocates 1+C times")

	perRow := testing.AllocsPerRun(100, func() {
		sink, err = c.parseRowCopy(data, fields)
	})
	require.NoError(t, err)
	require.Len(t, sink, cols)
	assert.Equal(t, float64(2), perRow, "the per-row copy allocates twice whatever the width")
}

// TestParseRowCopyCapEqualsLen locks in that each value's capacity ends at its length.
// The values share one buffer, so a value with spare capacity would let an append to
// it overwrite the next column. If a future edit drops the third index from the
// sub-slice in parseRowCopy nothing else fails, so this is a hard require on every
// value rather than a spot check.
func TestParseRowCopyCapEqualsLen(t *testing.T) {
	c := &Conn{}
	for _, shape := range parseRowCopyShapes() {
		t.Run(shape.name, func(t *testing.T) {
			row, err := c.parseRowCopy(rowPacket(t, shape.values), varcharFields(len(shape.values)))
			require.NoError(t, err)
			require.Len(t, row, len(shape.values))

			for i, v := range row {
				require.Equal(t, len(v.Raw()), cap(v.Raw()), "column %d capacity runs past its length", i)
			}
		})
	}
}

// TestParseRowCopyNoPacketAliasing covers the reason the buffered path copies at all:
// readEphemeralPacket takes its buffer from bufPool and the read loop hands it straight
// back after every row, so a row that aliased the packet would see its bytes overwritten
// by a later query on the same connection.
func TestParseRowCopyNoPacketAliasing(t *testing.T) {
	values := [][]byte{[]byte("10"), nil, []byte("nice name"), {}}
	data := rowPacket(t, values)

	row, err := (&Conn{}).parseRowCopy(data, varcharFields(len(values)))
	require.NoError(t, err)

	// Scribble over the packet the way bufPool reuse would.
	for i := range data {
		data[i] = 'Z'
	}

	require.Equal(t, "10", row[0].ToString())
	require.True(t, row[1].IsNull())
	require.Equal(t, "nice name", row[2].ToString())
	require.Empty(t, row[3].ToString())
	require.False(t, row[3].IsNull(), "a zero-length value is not a NULL")
}

// TestParseRowCopyMatchesPerValueCopy compares the per-row copy against the copy per
// value it replaces. require.Equal on two byte slices is bytes.Equal, which treats nil
// and empty as equal, so nil-ness is asserted separately: a NULL must not collapse into
// an empty string, nor an empty string into a NULL.
func TestParseRowCopyMatchesPerValueCopy(t *testing.T) {
	c := &Conn{}
	for _, shape := range parseRowCopyShapes() {
		t.Run(shape.name, func(t *testing.T) {
			data := rowPacket(t, shape.values)
			fields := varcharFields(len(shape.values))

			want, err := c.parseRow(data, fields, readLenEncStringAsBytesCopy, nil)
			require.NoError(t, err)
			got, err := c.parseRowCopy(data, fields)
			require.NoError(t, err)

			require.Len(t, got, len(want))
			for i := range want {
				require.Equal(t, want[i].Type(), got[i].Type(), "column %d type", i)
				require.Equal(t, want[i].Raw(), got[i].Raw(), "column %d bytes", i)
				require.Equal(t, want[i].Raw() == nil, got[i].Raw() == nil, "column %d nil-ness", i)
				require.True(t, want[i].Equal(got[i]), "column %d", i)
			}
		})
	}
}

// TestParseRowCopyMalformedPacket checks the error path is the one parseRow already
// returns, and that a half-filled buffer is simply dropped rather than returned.
func TestParseRowCopyMalformedPacket(t *testing.T) {
	for _, tc := range []struct {
		name   string
		data   []byte
		fields int
	}{
		{"truncated value", []byte{0x01, 'a', 0x09, 'b', 'c', 'd'}, 2},
		{"oversized 8-byte length", []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				row []sqltypes.Value
				err error
			)
			require.NotPanics(t, func() {
				row, err = (&Conn{}).parseRowCopy(tc.data, varcharFields(tc.fields))
			})
			require.Error(t, err)
			require.Nil(t, row)

			var sqlErr *sqlerror.SQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, sqlerror.CRMalformedPacket, sqlErr.Number())
		})
	}
}

// TestParseRowCopyShortPacket covers packets that run out before the fields do. The
// reader-injection path reaches its NULL check through an unguarded `data[pos]` and
// panics on these _(`index out of range`)_, recovered per-query by
// `TabletServer.HandlePanic` but still a panic per malformed row. parseRowCopy
// bounds-checks its own walk, so a truncated row is a malformed-packet error like any
// other. This is the test that fails if parseRowCopy is ever rewritten to delegate its
// walk back to parseRow.
func TestParseRowCopyShortPacket(t *testing.T) {
	for _, tc := range []struct {
		name   string
		data   []byte
		fields int
	}{
		{"empty packet", []byte{}, 1},
		{"ends at a column boundary", []byte{0x01, 'a'}, 2},
		{"ends mid-value", []byte{0x01, 'a', 0x09, 'b', 'c'}, 2},
		{"truncated length prefix", []byte{0x01, 'a', 0xfc}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				row []sqltypes.Value
				err error
			)
			require.NotPanics(t, func() {
				row, err = (&Conn{}).parseRowCopy(tc.data, varcharFields(tc.fields))
			})
			require.Error(t, err)
			require.Nil(t, row)

			var sqlErr *sqlerror.SQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, sqlerror.CRMalformedPacket, sqlErr.Number())
		})
	}
}

// TestReadQueryResultClosesOnMalformedPacket checks that a client that can't
// read a query response to its end closes the connection, both through
// ExecuteFetch and through ExecuteStreamFetch. The rest of the response is left
// unread on the socket, so a connection that stayed open would hand those
// packets to the next query as its response.
func TestReadQueryResultClosesOnMalformedPacket(t *testing.T) {
	fields := []*querypb.Field{{Name: "c", Type: querypb.Type_VARCHAR}}
	goodRow := []sqltypes.Value{sqltypes.NewVarChar("abc")}

	writeRaw := func(t *testing.T, c *Conn, payload []byte) {
		data, pos := c.startEphemeralPacketWithHeader(len(payload))
		copy(data[pos:], payload)
		require.NoError(t, c.writeEphemeralPacket())
	}
	// A length prefix of 10 followed by only 3 bytes.
	badRow := []byte{10, 'a', 'b', 'c'}

	tests := []struct {
		name string
		// eofOnly is set for cases that only exist without CLIENT_DEPRECATE_EOF.
		eofOnly bool
		write   func(t *testing.T, sConn *Conn)
	}{
		{
			// Two bad rows, so a streaming client that drains the result after
			// the first error stops at the second one.
			name: "malformed rows",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(goodRow))
				writeRaw(t, sConn, badRow)
				writeRaw(t, sConn, badRow)
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			// The row ends at a column boundary, so there is nothing left to
			// read for the second column.
			name: "row with a missing column",
			write: func(t *testing.T, sConn *Conn) {
				twoRow := []sqltypes.Value{goodRow[0], goodRow[0]}
				shortRow := []byte{3, 'a', 'b', 'c'}
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: []*querypb.Field{fields[0], fields[0]}}))
				require.NoError(t, sConn.writeRow(twoRow))
				writeRaw(t, sConn, shortRow)
				writeRaw(t, sConn, shortRow)
				require.NoError(t, sConn.writeRow(twoRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			name: "empty packet instead of a row",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(goodRow))
				writeRaw(t, sConn, nil)
				writeRaw(t, sConn, nil)
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			name: "malformed column definition",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.sendColumnCount(2))
				// The catalog claims 3 bytes but the packet ends after 1.
				writeRaw(t, sConn, []byte{3, 'd'})
				require.NoError(t, sConn.writeColumnDefinition(fields[0]))
				if sConn.Capabilities&CapabilityClientDeprecateEOF == 0 {
					require.NoError(t, sConn.writeEOFPacket(sConn.StatusFlags, 0))
				}
				require.NoError(t, sConn.writeRow([]sqltypes.Value{goodRow[0], goodRow[0]}))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			name:    "row instead of EOF after fields",
			eofOnly: true,
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.sendColumnCount(1))
				require.NoError(t, sConn.writeColumnDefinition(fields[0]))
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			// An ERR packet cut off inside the error code. The client makes the
			// error up itself, so it can't treat it as the end of the response.
			name: "truncated ERR packet instead of a result",
			write: func(t *testing.T, sConn *Conn) {
				writeRaw(t, sConn, []byte{ErrPacket, 0xd8})
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			name: "truncated ERR packet after a row",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(goodRow))
				writeRaw(t, sConn, []byte{ErrPacket, 0xd8, 0x07})
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			// A one-byte terminator has no status flags, so the client can't
			// tell where the response ends.
			name: "truncated terminator after rows",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(goodRow))
				writeRaw(t, sConn, []byte{EOFPacket})
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
		{
			name: "malformed column count",
			write: func(t *testing.T, sConn *Conn) {
				// A column count of 1 with a stray byte after it.
				writeRaw(t, sConn, []byte{1, 0})
				require.NoError(t, sConn.writeColumnDefinition(fields[0]))
				if sConn.Capabilities&CapabilityClientDeprecateEOF == 0 {
					require.NoError(t, sConn.writeEOFPacket(sConn.StatusFlags, 0))
				}
				require.NoError(t, sConn.writeRow(goodRow))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
		},
	}

	type mode struct {
		name string
		run  func(c *Conn) error
	}
	modes := []mode{
		{"stream", func(c *Conn) error {
			if err := c.ExecuteStreamFetch("select c from t"); err != nil {
				return err
			}
			// Like DBConnection.ExecuteStreamFetch, read rows until something
			// goes wrong and then drain the rest with CloseResult.
			defer c.CloseResult()
			for {
				row, err := c.FetchNext(nil)
				if err != nil {
					return err
				}
				if row == nil {
					return nil
				}
			}
		}},
	}
	for _, wantfields := range []bool{false, true} {
		modes = append(modes, mode{fmt.Sprintf("fetch/wantfields=%v", wantfields), func(c *Conn) error {
			_, err := c.ExecuteFetch("select c from t", FETCH_ALL_ROWS, wantfields)
			return err
		}})
	}

	for _, tt := range tests {
		for _, deprecateEOF := range []bool{false, true} {
			if deprecateEOF && tt.eofOnly {
				continue
			}
			for _, m := range modes {
				t.Run(fmt.Sprintf("%s/deprecateEOF=%v/%s", tt.name, deprecateEOF, m.name), func(t *testing.T) {
					listener, sConn, cConn := createSocketPair(t)
					t.Cleanup(func() {
						listener.Close()
						sConn.Close()
						cConn.Close()
					})

					var caps uint32
					if deprecateEOF {
						caps = CapabilityClientDeprecateEOF
					}
					sConn.Capabilities = caps
					cConn.Capabilities = caps

					// Queue the whole response before the client asks for it.
					// It's small enough to sit in the socket buffer, and the
					// client's COM_QUERY is sequence 0, so the reply starts at 1.
					sConn.sequence = 1
					tt.write(t, sConn)

					require.Error(t, m.run(cConn))
					assert.True(t, cConn.IsClosed(), "connection must be closed after a response it couldn't read")

					// The next query fails with a connection error, which is
					// what makes the pools throw the connection away.
					_, err := cConn.ExecuteFetch("select 1", FETCH_ALL_ROWS, false)
					assert.True(t, sqlerror.IsConnErr(err), "expected a connection error, got %v", err)
				})
			}
		}
	}
}

// TestReadQueryResultKeepsConnOnClientRangeServerError checks that an ERR packet
// from the server keeps the connection open even when its code is in the client
// range (2000-2999), which a proxy such as vtgate can forward. The ERR packet
// ends the response, so the connection is still in sync and can be reused.
func TestReadQueryResultKeepsConnOnClientRangeServerError(t *testing.T) {
	fields := []*querypb.Field{{Name: "c", Type: querypb.Type_VARCHAR}}
	row := []sqltypes.Value{sqltypes.NewVarChar("abc")}

	tests := []struct {
		name  string
		write func(t *testing.T, sConn *Conn)
		// eofOnly runs the case only without CapabilityClientDeprecateEOF,
		// where an EOF packet follows the column definitions.
		eofOnly bool
		// maxrows, when set, limits the fetch so the client drains the rest
		// of the response. Such cases only run in fetch mode.
		maxrows int
	}{
		{
			name: "error instead of a result",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
		},
		{
			name: "error after a row",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
		},
		{
			name: "error instead of the EOF after the fields",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.sendColumnCount(uint64(len(fields))))
				for _, f := range fields {
					require.NoError(t, sConn.writeColumnDefinition(f))
				}
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
			eofOnly: true,
		},
		{
			name: "error while draining after maxrows",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
			maxrows: 1,
		},
		{
			name: "error in a later result while draining after maxrows",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeEndResult(true, 0, 0, 0))
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
			maxrows: 1,
		},
		{
			name: "error instead of the EOF after the fields of a later result while draining after maxrows",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeEndResult(true, 0, 0, 0))
				require.NoError(t, sConn.sendColumnCount(uint64(len(fields))))
				for _, f := range fields {
					require.NoError(t, sConn.writeColumnDefinition(f))
				}
				require.NoError(t, sConn.writeErrorPacket(sqlerror.CRServerLost, sqlerror.SSUnknownSQLState, "lost connection to backend"))
			},
			eofOnly: true,
			maxrows: 1,
		},
	}

	type mode struct {
		name string
		run  func(c *Conn, maxrows int) error
	}
	modes := []mode{
		{"stream", func(c *Conn, _ int) error {
			if err := c.ExecuteStreamFetch("select c from t"); err != nil {
				return err
			}
			defer c.CloseResult()
			for {
				r, err := c.FetchNext(nil)
				if err != nil {
					return err
				}
				if r == nil {
					return nil
				}
			}
		}},
		{"fetch", func(c *Conn, maxrows int) error {
			_, err := c.ExecuteFetch("select c from t", maxrows, true)
			return err
		}},
	}

	for _, tt := range tests {
		for _, deprecateEOF := range []bool{false, true} {
			if tt.eofOnly && deprecateEOF {
				continue
			}
			for _, m := range modes {
				if tt.maxrows != 0 && m.name != "fetch" {
					continue
				}
				maxrows := FETCH_ALL_ROWS
				if tt.maxrows != 0 {
					maxrows = tt.maxrows
				}
				t.Run(fmt.Sprintf("%s/deprecateEOF=%v/%s", tt.name, deprecateEOF, m.name), func(t *testing.T) {
					listener, sConn, cConn := createSocketPair(t)
					t.Cleanup(func() {
						listener.Close()
						sConn.Close()
						cConn.Close()
					})

					var caps uint32
					if deprecateEOF {
						caps = CapabilityClientDeprecateEOF
					}
					sConn.Capabilities = caps
					cConn.Capabilities = caps

					sConn.sequence = 1
					tt.write(t, sConn)

					err := m.run(cConn, maxrows)
					require.Error(t, err)
					var sqlErr *sqlerror.SQLError
					require.ErrorAs(t, err, &sqlErr)
					assert.Equal(t, sqlerror.CRServerLost, sqlErr.Number())
					assert.False(t, cConn.IsClosed(), "an ERR packet ends the response, the connection must stay open")

					// The connection is still in sync, so the next query reads its own response.
					sConn.sequence = 1
					require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
					require.NoError(t, sConn.writeRow(row))
					require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
					res, err := cConn.ExecuteFetch("select c from t", FETCH_ALL_ROWS, false)
					require.NoError(t, err)
					require.Len(t, res.Rows, 1)
					assert.Equal(t, "abc", res.Rows[0][0].ToString())
				})
			}
		}
	}
}

// TestReadQueryResultDrainsAllResultsAfterMaxrows checks that hitting maxrows
// drains the whole response, not just the first result set. A CALL sends its
// result sets followed by a final OK packet, and a multi-statement query can
// mix result sets and OK packets. Whatever is left unread would be taken as
// the next query's response on a connection that stays open.
func TestReadQueryResultDrainsAllResultsAfterMaxrows(t *testing.T) {
	fields := []*querypb.Field{{Name: "c", Type: querypb.Type_VARCHAR}}
	row := []sqltypes.Value{sqltypes.NewVarChar("abc")}
	writeRaw := func(t *testing.T, c *Conn, payload []byte) {
		data, pos := c.startEphemeralPacketWithHeader(len(payload))
		copy(data[pos:], payload)
		require.NoError(t, c.writeEphemeralPacket())
	}
	writeResultSet := func(t *testing.T, c *Conn, rows int, more bool) {
		require.NoError(t, c.writeFields(&sqltypes.Result{Fields: fields}))
		for range rows {
			require.NoError(t, c.writeRow(row))
		}
		require.NoError(t, c.writeEndResult(more, 0, 0, 0))
	}

	tests := []struct {
		name  string
		write func(t *testing.T, sConn *Conn)
		// eofOnly is set for cases that only exist without CLIENT_DEPRECATE_EOF.
		eofOnly bool
		// closed is set when the client can't find the end of the response,
		// so it must close the connection instead of draining.
		closed bool
	}{
		{
			name: "CALL with two result sets",
			write: func(t *testing.T, sConn *Conn) {
				writeResultSet(t, sConn, 2, true)
				writeResultSet(t, sConn, 2, true)
				require.NoError(t, sConn.writeOKPacket(&PacketOK{affectedRows: 7}))
			},
		},
		{
			name: "result sets and OK packets",
			write: func(t *testing.T, sConn *Conn) {
				writeResultSet(t, sConn, 2, true)
				require.NoError(t, sConn.writeOKPacket(&PacketOK{affectedRows: 7, statusFlags: ServerMoreResultsExists}))
				writeResultSet(t, sConn, 1, false)
			},
		},
		{
			// A one-byte terminator has no status flags, so the client can't
			// tell whether more results follow.
			name: "truncated terminator",
			write: func(t *testing.T, sConn *Conn) {
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeRow(row))
				writeRaw(t, sConn, []byte{EOFPacket})
				writeResultSet(t, sConn, 1, false)
			},
			closed: true,
		},
		{
			name:    "row instead of the EOF after the fields of a later result",
			eofOnly: true,
			write: func(t *testing.T, sConn *Conn) {
				writeResultSet(t, sConn, 2, true)
				require.NoError(t, sConn.sendColumnCount(1))
				require.NoError(t, sConn.writeColumnDefinition(fields[0]))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeRow(row))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
			},
			closed: true,
		},
	}

	for _, tt := range tests {
		for _, deprecateEOF := range []bool{false, true} {
			if deprecateEOF && tt.eofOnly {
				continue
			}
			t.Run(fmt.Sprintf("%s/deprecateEOF=%v", tt.name, deprecateEOF), func(t *testing.T) {
				listener, sConn, cConn := createSocketPair(t)
				t.Cleanup(func() {
					listener.Close()
					sConn.Close()
					cConn.Close()
				})

				var caps uint32
				if deprecateEOF {
					caps = CapabilityClientDeprecateEOF
				}
				sConn.Capabilities = caps
				cConn.Capabilities = caps

				sConn.sequence = 1
				tt.write(t, sConn)

				_, err := cConn.ExecuteFetch("call p()", 1, true)
				if tt.closed {
					require.Error(t, err)
					assert.True(t, cConn.IsClosed(), "connection must be closed after a response it couldn't read")
					return
				}
				require.ErrorContains(t, err, "Row count exceeded")
				require.False(t, cConn.IsClosed(), "the response was drained, the connection must stay open")

				// The next query must read its own response, not what's left of the CALL.
				sConn.sequence = 1
				require.NoError(t, sConn.writeFields(&sqltypes.Result{Fields: fields}))
				require.NoError(t, sConn.writeRow([]sqltypes.Value{sqltypes.NewVarChar("next")}))
				require.NoError(t, sConn.writeEndResult(false, 0, 0, 0))
				res, err := cConn.ExecuteFetch("select c from t", FETCH_ALL_ROWS, false)
				require.NoError(t, err)
				require.Len(t, res.Rows, 1)
				assert.Equal(t, "next", res.Rows[0][0].ToString())
			})
		}
	}
}
