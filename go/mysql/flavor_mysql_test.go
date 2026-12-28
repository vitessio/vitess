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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"vitess.io/vitess/go/mysql/replication"
)

func TestMysql8SetReplicationSourceCommand(t *testing.T) {
	params := &ConnParams{
		Uname: "username",
		Pass:  "password",
	}
	host := "localhost"
	port := int32(123)
	connectRetry := 1234
	want := `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_AUTO_POSITION = 1`

	conn := &Conn{flavor: mysqlFlavor8{}}
	got := conn.SetReplicationSourceCommand(params, host, port, 0, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor.SetReplicationSourceCommand(%#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, connectRetry, got, want)

	heartbeatInterval := 5.4
	want = `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_HEARTBEAT_PERIOD = 5.4,
  SOURCE_AUTO_POSITION = 1`

	got = conn.SetReplicationSourceCommand(params, host, port, heartbeatInterval, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor.SetReplicationSourceCommand(%#v, %#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, heartbeatInterval, connectRetry, got, want)
}

func TestMysql8SetReplicationSourceCommandSSL(t *testing.T) {
	params := &ConnParams{
		Uname:     "username",
		Pass:      "password",
		SslCa:     "ssl-ca",
		SslCaPath: "ssl-ca-path",
		SslCert:   "ssl-cert",
		SslKey:    "ssl-key",
	}
	params.EnableSSL()
	host := "localhost"
	port := int32(123)
	connectRetry := 1234
	want := `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  SOURCE_SSL = 1,
  SOURCE_TLS_VERSION = 'TLSv1.3',
  SOURCE_SSL_CA = 'ssl-ca',
  SOURCE_SSL_CAPATH = 'ssl-ca-path',
  SOURCE_SSL_CERT = 'ssl-cert',
  SOURCE_SSL_KEY = 'ssl-key',
  SOURCE_AUTO_POSITION = 1`

	conn := &Conn{flavor: mysqlFlavor8{}}
	got := conn.SetReplicationSourceCommand(params, host, port, 0, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor.SetReplicationSourceCommand(%#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, connectRetry, got, want)
}

func TestMysql8SetReplicationPositionCommands(t *testing.T) {
	pos := replication.Position{GTIDSet: replication.Mysql56GTIDSet{}}
	conn := &Conn{flavor: mysqlFlavor8{}}
	queries := conn.SetReplicationPositionCommands(pos)
	assert.Equal(t, []string{"RESET MASTER", "SET GLOBAL gtid_purged = ''"}, queries)
}

func TestMysql82SetReplicationPositionCommands(t *testing.T) {
	pos := replication.Position{GTIDSet: replication.Mysql56GTIDSet{}}
	conn := &Conn{flavor: mysqlFlavor82{}}
	queries := conn.SetReplicationPositionCommands(pos)
	assert.Equal(t, []string{"RESET BINARY LOGS AND GTIDS", "SET GLOBAL gtid_purged = ''"}, queries)
}

func TestMysql8ResetReplicationParametersCommands(t *testing.T) {
	conn := &Conn{flavor: mysqlFlavor8{}}
	queries := conn.ResetReplicationParametersCommands()
	assert.Equal(t, []string{"RESET REPLICA ALL"}, queries)
}

func TestMysql82ResetReplicationParametersCommands(t *testing.T) {
	conn := &Conn{flavor: mysqlFlavor82{}}
	queries := conn.ResetReplicationParametersCommands()
	assert.Equal(t, []string{"RESET REPLICA ALL"}, queries)
}

func TestMysql9SetReplicationPositionCommands(t *testing.T) {
	pos := replication.Position{GTIDSet: replication.Mysql56GTIDSet{}}
	conn := &Conn{flavor: mysqlFlavor9{}}
	queries := conn.SetReplicationPositionCommands(pos)
	assert.Equal(t, []string{"RESET BINARY LOGS AND GTIDS", "SET GLOBAL gtid_purged = ''"}, queries)
}

func TestMysql9ResetReplicationParametersCommands(t *testing.T) {
	conn := &Conn{flavor: mysqlFlavor9{}}
	queries := conn.ResetReplicationParametersCommands()
	assert.Equal(t, []string{"RESET REPLICA ALL"}, queries)
}

func TestMysql9SetReplicationSourceCommand(t *testing.T) {
	params := &ConnParams{
		Uname: "username",
		Pass:  "password",
	}
	host := "localhost"
	port := int32(123)
	connectRetry := 1234
	want := `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_AUTO_POSITION = 1`

	conn := &Conn{flavor: mysqlFlavor9{}}
	got := conn.SetReplicationSourceCommand(params, host, port, 0, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor9.SetReplicationSourceCommand(%#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, connectRetry, got, want)

	heartbeatInterval := 5.4
	want = `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  GET_SOURCE_PUBLIC_KEY = 1,
  SOURCE_HEARTBEAT_PERIOD = 5.4,
  SOURCE_AUTO_POSITION = 1`

	got = conn.SetReplicationSourceCommand(params, host, port, heartbeatInterval, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor9.SetReplicationSourceCommand(%#v, %#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, heartbeatInterval, connectRetry, got, want)
}

func TestMysql9SetReplicationSourceCommandSSL(t *testing.T) {
	params := &ConnParams{
		Uname:     "username",
		Pass:      "password",
		SslCa:     "ssl-ca",
		SslCaPath: "ssl-ca-path",
		SslCert:   "ssl-cert",
		SslKey:    "ssl-key",
	}
	params.EnableSSL()
	host := "localhost"
	port := int32(123)
	connectRetry := 1234
	want := `CHANGE REPLICATION SOURCE TO
  SOURCE_HOST = 'localhost',
  SOURCE_PORT = 123,
  SOURCE_USER = 'username',
  SOURCE_PASSWORD = 'password',
  SOURCE_CONNECT_RETRY = 1234,
  SOURCE_SSL = 1,
  SOURCE_TLS_VERSION = 'TLSv1.3',
  SOURCE_SSL_CA = 'ssl-ca',
  SOURCE_SSL_CAPATH = 'ssl-ca-path',
  SOURCE_SSL_CERT = 'ssl-cert',
  SOURCE_SSL_KEY = 'ssl-key',
  SOURCE_AUTO_POSITION = 1`

	conn := &Conn{flavor: mysqlFlavor9{}}
	got := conn.SetReplicationSourceCommand(params, host, port, 0, connectRetry)
	assert.Equal(t, want, got, "mysqlFlavor9.SetReplicationSourceCommand(%#v, %#v, %#v, %#v) = %#v, want %#v", params, host, port, connectRetry, got, want)
}

// TestMysqlReplicationTLSVersion checks that the replication statements
// that enable TLS ask for TLS 1.3, in the flavors and functions that the
// tests above don't cover, and that the ones without TLS name no version.
func TestMysqlReplicationTLSVersion(t *testing.T) {
	ssl := &ConnParams{
		Host:  "localhost",
		Port:  123,
		Uname: "username",
		Pass:  "password",
		SslCa: "ssl-ca",
	}
	ssl.EnableSSL()
	plain := &ConnParams{Host: "localhost", Port: 123, Uname: "username", Pass: "password"}

	legacy := &Conn{flavor: mysqlFlavor57{}}
	want := `CHANGE MASTER TO
  MASTER_HOST = 'localhost',
  MASTER_PORT = 123,
  MASTER_USER = 'username',
  MASTER_PASSWORD = 'password',
  MASTER_CONNECT_RETRY = 1,
  MASTER_SSL = 1,
  MASTER_TLS_VERSION = 'TLSv1.3',
  MASTER_SSL_CA = 'ssl-ca',
  MASTER_AUTO_POSITION = 1`
	assert.Equal(t, want, legacy.SetReplicationSourceCommand(ssl, "localhost", 123, 0, 1))
	got := legacy.SetReplicationSourceCommand(plain, "localhost", 123, 0, 1)
	assert.NotContains(t, got, "TLS_VERSION")

	recent := &Conn{flavor: mysqlFlavor8{}}
	want = "CHANGE REPLICATION SOURCE TO SOURCE_HOST='localhost', SOURCE_PORT=123, " +
		"SOURCE_USER='username', SOURCE_PASSWORD='password', SOURCE_AUTO_POSITION=1, " +
		"SOURCE_SSL=1, SOURCE_TLS_VERSION='TLSv1.3', SOURCE_SSL_CA='ssl-ca';"
	assert.Equal(t, want, recent.CatchupToGTIDCommands(ssl, replication.Position{})[2])
	want = "CHANGE MASTER TO MASTER_HOST='localhost', MASTER_PORT=123, " +
		"MASTER_USER='username', MASTER_PASSWORD='password', MASTER_AUTO_POSITION=1, " +
		"MASTER_SSL=1, MASTER_TLS_VERSION='TLSv1.3', MASTER_SSL_CA='ssl-ca';"
	assert.Equal(t, want, legacy.CatchupToGTIDCommands(ssl, replication.Position{})[2])
	for _, conn := range []*Conn{recent, legacy} {
		cmds := conn.CatchupToGTIDCommands(plain, replication.Position{})
		assert.NotContains(t, strings.Join(cmds, "\n"), "TLS_VERSION", "flavor %T", conn.flavor)
	}
}
