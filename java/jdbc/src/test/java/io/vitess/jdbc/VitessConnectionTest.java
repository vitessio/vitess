/*
 * Copyright 2019 The Vitess Authors.

 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at

 *     http://www.apache.org/licenses/LICENSE-2.0

 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.vitess.jdbc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.vitess.client.Context;
import io.vitess.client.RpcClient;
import io.vitess.client.SQLFuture;
import io.vitess.client.VTGateConnection;
import io.vitess.client.VTSession;
import io.vitess.client.cursor.Cursor;
import io.vitess.proto.Query;
import io.vitess.proto.Query.ExecuteOptions.TransactionIsolation;
import io.vitess.proto.Topodata;
import io.vitess.proto.Vtgate;
import io.vitess.proto.Vtrpc;
import io.vitess.util.Constants;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import org.junit.Test;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;

/**
 * Created by harshit.gangal on 19/01/16.
 */
public class VitessConnectionTest extends BaseTest {

  @Test
  public void testVitessConnection() throws SQLException {
    VitessConnection vitessConnection = new VitessConnection(dbURL, new Properties());
    assertFalse(vitessConnection.isClosed());
    assertNull(vitessConnection.getDbProperties());
  }

  @Test
  public void testCreateStatement() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    Statement statement = vitessConnection.createStatement();
    assertEquals(vitessConnection, statement.getConnection());
  }

  @Test
  public void testCreateStatementForClose() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertFailsOnClosedConnection(vitessConnection, vitessConnection::createStatement);
  }

  @Test
  public void testnativeSQL() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertEquals("query", vitessConnection.nativeSQL("query"));
  }

  @Test
  public void testCreatePreperedStatement() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    PreparedStatement preparedStatementstatement = vitessConnection.prepareStatement("query");
    assertEquals(vitessConnection, preparedStatementstatement.getConnection());
  }

  @Test
  public void testCreatePreparedStatementForClose() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertFailsOnClosedConnection(vitessConnection,
        () -> vitessConnection.prepareStatement("query"));
  }

  @Test
  public void testDefaultGetAutoCommit() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertTrue(vitessConnection.getAutoCommit());
  }

  @Test
  public void testDefaultGetAutoCommitForClose() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertFailsOnClosedConnection(vitessConnection, vitessConnection::getAutoCommit);
  }

  @Test
  public void testDefaultSetAutoCommit() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setAutoCommit(false);
    assertFalse(vitessConnection.getAutoCommit());
  }

  @Test
  public void testDefaultSetAutoCommitForClose() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertFailsOnClosedConnection(vitessConnection, () -> vitessConnection.setAutoCommit(false));
  }

  @Test
  public void testCommit() throws Exception {
    VTSession mockSession = Mockito.mock(VTSession.class);
    VitessConnection vitessConnection = getVitessConnection();
    Field privateVTSessionField = VitessConnection.class.getDeclaredField("vtSession");
    privateVTSessionField.setAccessible(true);
    privateVTSessionField.set(vitessConnection, mockSession);
    Mockito.when(mockSession.isInTransaction()).thenReturn(false);
    Mockito.when(mockSession.isAutoCommit()).thenReturn(false);
    vitessConnection.commit();
  }

  @Test(expected = SQLException.class)
  public void testCommitForException() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setAutoCommit(true);
    vitessConnection.commit();
  }

  @Test
  public void testRollback() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setAutoCommit(false);
    vitessConnection.rollback();
  }

  @Test(expected = SQLException.class)
  public void testRollbackForException() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setAutoCommit(true);
    vitessConnection.rollback();
  }

  @Test
  public void testClosed() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setAutoCommit(false);
    vitessConnection.close();
    assertTrue(vitessConnection.isClosed());
  }

  @Test(expected = SQLException.class)
  public void testClosedForException() throws Exception {
    VTSession mockSession = Mockito.mock(VTSession.class);
    VitessConnection vitessConnection = getVitessConnection();
    Field privateVTSessionField = VitessConnection.class.getDeclaredField("vtSession");
    privateVTSessionField.setAccessible(true);
    privateVTSessionField.set(vitessConnection, mockSession);
    Mockito.when(mockSession.isInTransaction()).thenReturn(true);
    Mockito.when(mockSession.isAutoCommit()).thenReturn(true);
    vitessConnection.close();
  }

  @Test
  public void testGetCatalog() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    assertEquals("keyspace", vitessConnection.getCatalog());
  }

  @Test
  public void testSetCatalog() throws SQLException {
    VitessConnection vitessConnection = getVitessConnection();
    vitessConnection.setCatalog("myDB");
    assertEquals("myDB", vitessConnection.getCatalog());
  }

  @Test
  public void testPropertiesFromJdbcUrl() throws SQLException {
    String url = "jdbc:vitess://locahost:9000/vt_keyspace/keyspace?TABLET_TYPE=replica"
        + "&includedFields=type_and_name&blobsAreStrings=yes";
    VitessConnection conn = new VitessConnection(url, new Properties());

    // Properties from the url should be passed into the connection properties, and override
    // whatever defaults we've defined
    assertEquals(Query.ExecuteOptions.IncludedFields.TYPE_AND_NAME, conn.getIncludedFields());
    assertFalse(conn.isIncludeAllFields());
    assertEquals(Topodata.TabletType.REPLICA, conn.getTabletType());
    assertTrue(conn.getBlobsAreStrings());
  }

  @Test
  public void testClientFoundRows() throws SQLException {
    String url = "jdbc:vitess://locahost:9000/vt_keyspace/keyspace?TABLET_TYPE=replica"
        + "&useAffectedRows=true";
    VitessConnection conn = new VitessConnection(url, new Properties());

    assertTrue(conn.getUseAffectedRows());
    assertFalse(conn.getVtSession().getSession().getOptions().getClientFoundRows());
  }

  @Test
  public void testClientFoundRows2() throws SQLException {
    String url = "jdbc:vitess://locahost:9000/vt_keyspace/keyspace?TABLET_TYPE=replica"
        + "&useAffectedRows=false";
    VitessConnection conn = new VitessConnection(url, new Properties());

    assertFalse(conn.getUseAffectedRows());
    assertTrue(conn.getVtSession().getSession().getOptions().getClientFoundRows());
  }

  @Test
  public void testWorkload() throws SQLException {
    for (Query.ExecuteOptions.Workload workload : Query.ExecuteOptions.Workload.values()) {
      if (workload == Query.ExecuteOptions.Workload.UNRECOGNIZED) {
        continue;
      }
      String url = "jdbc:vitess://locahost:9000/vt_keyspace/keyspace?TABLET_TYPE=replica&workload="
          + workload.toString().toLowerCase();
      VitessConnection conn = new VitessConnection(url, new Properties());

      assertEquals(workload, conn.getWorkload());
      assertEquals(workload, conn.getVtSession().getSession().getOptions().getWorkload());
    }
  }

  @Test
  public void testTransactionIsolation() throws SQLException {
    VitessConnection conn = Mockito.spy(getVitessConnection());
    doReturn(new DBProperties("random", "random", "random", Connection.TRANSACTION_REPEATABLE_READ,
        "random")).when(conn).getDbProperties();
    doReturn(new VitessMySQLDatabaseMetadata(conn)).when(conn).getMetaData();

    assertEquals(TransactionIsolation.DEFAULT,
        conn.getVtSession().getSession().getOptions().getTransactionIsolation());
    assertEquals(Connection.TRANSACTION_REPEATABLE_READ, conn.getTransactionIsolation());

    conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);

    assertEquals(TransactionIsolation.READ_COMMITTED,
        conn.getVtSession().getSession().getOptions().getTransactionIsolation());
    assertEquals(Connection.TRANSACTION_READ_COMMITTED, conn.getTransactionIsolation());

    VitessStatement statement = mock(VitessStatement.class);
    when(conn.createStatement()).thenReturn(statement);
    when(conn.isInTransaction()).thenReturn(true);
    conn.setTransactionIsolation(Connection.TRANSACTION_READ_UNCOMMITTED);

    verify(statement).executeUpdate("rollback");
    assertEquals(TransactionIsolation.READ_UNCOMMITTED,
        conn.getVtSession().getSession().getOptions().getTransactionIsolation());
    assertEquals(Connection.TRANSACTION_READ_UNCOMMITTED, conn.getTransactionIsolation());
  }

  @Test
  public void testRollbackClearsFailedTransaction() throws Exception {
    List<String> queries = new ArrayList<>();
    try (VitessConnection conn = connectToFailedTransaction(queries);
        Statement statement = conn.createStatement()) {
      conn.rollback();

      statement.executeQuery("select 1").close();
      assertEquals(Arrays.asList("begin", "insert", "insert", "rollback", "begin", "select 1"),
          queries);
    }
  }

  @Test
  public void testCommitFailsAfterFailedTransaction() throws Exception {
    try (VitessConnection conn = connectToFailedTransaction(new ArrayList<>())) {
      try {
        conn.commit();
      } catch (SQLException expected) {
        return;
      }
      fail("commit() reported success for a transaction that vtgate had rolled back");
    }
  }

  @Test
  public void testRollbackClearsLatchedSessionWithoutImplicitBegin() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);

    conn.rollback();

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testRollbackSendsNothingWhenSessionIsCleanAndNotInTransaction() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = connectionTo(vtgate, false);

    conn.rollback();

    assertEquals(Collections.emptyList(), vtgate.statements);
  }

  @Test
  public void testSetAutoCommitClearsLatchedSessionWithoutImplicitBegin() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);

    conn.setAutoCommit(true);

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
    assertTrue(conn.getAutoCommit());
  }

  @Test
  public void testSetAutoCommitFalseClearsLatchedSessionWhenAutoCommitWasOn() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);

    conn.setAutoCommit(false);

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testSetAutoCommitFalseKeepsLatchWhenAlreadyInManualCommitMode() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);

    conn.setAutoCommit(false);

    assertEquals(Collections.emptyList(), vtgate.statements);
    assertTrue(conn.getVtSession().isErrorUntilRollback());
    try {
      conn.commit();
      fail("commit() must not report success for a transaction vtgate already aborted");
    } catch (SQLTransactionRollbackException expected) {
    }
  }

  @Test
  public void testSetAutoCommitSendsNothingWhenSessionIsClean() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = connectionTo(vtgate, false);

    conn.setAutoCommit(true);

    assertEquals(Collections.emptyList(), vtgate.statements);
  }

  @Test
  public void testCloseClearsLatchedSessionWithoutImplicitBegin() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);
    VTSession vtSession = conn.getVtSession();

    conn.close();

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(vtSession.isErrorUntilRollback());
    assertTrue(conn.isClosed());
  }

  @Test
  public void testCloseClearsLatchedSessionWhenAutoCommitOn() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);

    conn.close();

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertTrue(conn.isClosed());
  }

  @Test
  public void testCloseSendsNothingWhenSessionIsClean() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = connectionTo(vtgate, true);

    conn.close();

    assertEquals(Collections.emptyList(), vtgate.statements);
    assertTrue(conn.isClosed());
  }

  @Test
  public void testCommitOnLatchedSessionThrowsInsteadOfSilentlySucceeding() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);

    try {
      conn.commit();
      fail("commit() must not report success for a transaction vtgate already aborted");
    } catch (SQLTransactionRollbackException expected) {
    }

    assertEquals(Collections.emptyList(), vtgate.statements);
    assertTrue(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testRollbackAfterFailedCommitClearsLatchedSession() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);
    try {
      conn.commit();
      fail("expected the commit on a latched session to fail");
    } catch (SQLTransactionRollbackException expected) {
    }

    conn.rollback();

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testCommitSendsNothingWhenSessionIsCleanAndNotInTransaction() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = connectionTo(vtgate, false);

    conn.commit();

    assertEquals(Collections.emptyList(), vtgate.statements);
  }

  @Test
  public void testIsValidFalseAndKeepsLatchInManualCommitMode() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, false);

    assertFalse(conn.isValid(0));

    assertEquals(Collections.emptyList(), vtgate.statements);
    assertTrue(conn.getVtSession().isErrorUntilRollback());
    try {
      conn.commit();
      fail("commit() must not report success for a transaction vtgate already aborted");
    } catch (SQLTransactionRollbackException expected) {
    }
  }

  @Test
  public void testIsValidHealsLatchedSessionWhenAutoCommitOn() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);

    assertTrue(conn.isValid(0));

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testIsValidHealsLatchedSessionOnReadOnlyConnection() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);
    conn.setReadOnly(true);

    assertTrue(conn.isValid(0));

    assertEquals(Collections.singletonList("rollback"), vtgate.statements);
    assertFalse(conn.getVtSession().isErrorUntilRollback());
  }

  @Test
  public void testIsValidFalseWhenClearingRollbackFails() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    vtgate.failRollbacks = true;
    VitessConnection conn = latchedConnection(vtgate, true);

    assertFalse(conn.isValid(0));
  }

  @Test
  public void testIsValidBoundsClearingRollbackByTheTimeoutArgument() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);

    assertTrue(conn.isValid(5));

    long remainingMillis = remainingMillis(vtgate.contexts.get(0));
    assertTrue("rollback deadline should follow the 5 s timeout argument but had "
        + remainingMillis + " ms left", remainingMillis <= 5000);
  }

  @Test
  public void testIsValidUsesConnectionTimeoutWhenTimeoutArgumentIsZero() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = latchedConnection(vtgate, true);

    assertTrue(conn.isValid(0));

    long remainingMillis = remainingMillis(vtgate.contexts.get(0));
    assertTrue("rollback deadline should follow the connection timeout of " + conn.getTimeout()
        + " ms but had " + remainingMillis + " ms left",
        remainingMillis <= conn.getTimeout() && remainingMillis > conn.getTimeout() - 5000);
  }

  @Test
  public void testCloseClosesStatementsAndConnectionWhenClearingRollbackFails() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    vtgate.failRollbacks = true;
    VitessConnection conn = latchedConnection(vtgate, false);
    Statement statement = conn.createStatement();

    conn.close();

    assertTrue(statement.isClosed());
    assertTrue(conn.isClosed());
  }

  @Test
  public void testIsValidTrueForHealthyConnection() throws Exception {
    FakeVtgate vtgate = new FakeVtgate();
    VitessConnection conn = connectionTo(vtgate, true);

    assertTrue(conn.isValid(0));
    assertEquals(Collections.emptyList(), vtgate.statements);
  }

  @Test
  public void testIsValidFalseWhenClosed() throws SQLException {
    VitessConnection conn = getVitessConnection();
    conn.close();

    assertFalse(conn.isValid(0));
  }

  /**
   * Returns a connection whose open transaction just failed with VT15001. Its vtgate then follows
   * shouldBlockQueries in go/vt/vtgate/plan_execute.go: it answers every statement but ROLLBACK
   * with VT09032 until it gets a ROLLBACK. Every statement it receives is added to queries.
   */
  private VitessConnection connectToFailedTransaction(List<String> queries) throws Exception {
    RpcClient vtgate = mock(RpcClient.class);
    when(vtgate.execute(Mockito.any(), Mockito.any())).thenAnswer(invocation -> {
      Vtgate.ExecuteRequest request = invocation.getArgument(1);
      queries.add(request.getQuery().getSql().toLowerCase());
      return executeOnVtgate(request);
    });
    VitessVTGateManager.VTGateConnections gates =
        mock(VitessVTGateManager.VTGateConnections.class);
    when(gates.getVtGateConnInstance()).thenReturn(new VTGateConnection(vtgate));

    VitessConnection conn = getVitessConnection();
    Field gatesField = VitessConnection.class.getDeclaredField("vtGateConnections");
    gatesField.setAccessible(true);
    gatesField.set(conn, gates);

    conn.setAutoCommit(false);
    try (Statement statement = conn.createStatement()) {
      statement.executeUpdate("insert");
      assertTrue(conn.isInTransaction());
      try {
        statement.executeUpdate("insert");
        fail("expected VT15001");
      } catch (SQLException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("VT15001"));
      }
    }
    return conn;
  }

  private static ListenableFuture<Vtgate.ExecuteResponse> executeOnVtgate(
      Vtgate.ExecuteRequest request) {
    String sql = request.getQuery().getSql().toLowerCase();
    Vtgate.Session.Builder session = request.getSession().toBuilder();
    Vtgate.ExecuteResponse.Builder response = Vtgate.ExecuteResponse.newBuilder();
    if (session.getErrorUntilRollback() && !sql.equals("rollback")) {
      response.setError(Vtrpc.RPCError.newBuilder().setCode(Vtrpc.Code.FAILED_PRECONDITION)
          .setMessage("VT09032: previous transaction failed. Issue a ROLLBACK to resolve the "
              + "failure."));
    } else if (sql.equals("begin")) {
      session.setInTransaction(true);
    } else if (sql.equals("rollback")) {
      session.setInTransaction(false).clearShardSessions().setErrorUntilRollback(false);
    } else if (sql.equals("insert") && session.getShardSessionsCount() == 0) {
      session.addShardSessions(Vtgate.Session.ShardSession.newBuilder().setTransactionId(1));
    } else if (sql.equals("insert")) {
      session.setInTransaction(false).clearShardSessions().setErrorUntilRollback(true);
      response.setError(Vtrpc.RPCError.newBuilder().setCode(Vtrpc.Code.NOT_FOUND)
          .setMessage("VT15001: transaction error, issue ROLLBACK and retry the transaction"));
    } else {
      response.setResult(Query.QueryResult.newBuilder()
          .addFields(Query.Field.newBuilder().setName("1").setType(Query.Type.INT64)));
    }
    return Futures.immediateFuture(response.setSession(session).build());
  }

  private static long remainingMillis(Context context) {
    return context.getDeadline().getMillis() - System.currentTimeMillis();
  }

  private VitessConnection connectionTo(FakeVtgate vtgate, boolean autoCommit)
      throws SQLException {
    VitessConnection conn = Mockito.spy(getVitessConnection());
    doReturn(vtgate.connection).when(conn).getVtGateConn();
    conn.getVtSession().setAutoCommit(autoCommit);
    return conn;
  }

  private VitessConnection latchedConnection(FakeVtgate vtgate, boolean autoCommit)
      throws SQLException {
    VitessConnection conn = connectionTo(vtgate, autoCommit);
    conn.getVtSession().setSession(
        conn.getVtSession().getSession().toBuilder().setErrorUntilRollback(true).build());
    return conn;
  }

  private static class FakeVtgate {

    private final List<String> statements = new ArrayList<>();
    private final List<Context> contexts = new ArrayList<>();
    private final VTGateConnection connection = mock(VTGateConnection.class);
    private boolean failRollbacks;

    FakeVtgate() throws SQLException {
      when(connection.execute(Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any()))
          .thenAnswer(this::execute);
    }

    private SQLFuture<Cursor> execute(InvocationOnMock invocation) throws SQLException {
      Context context = invocation.getArgument(0);
      String sql = invocation.getArgument(1);
      VTSession vtSession = invocation.getArgument(3);
      contexts.add(context);
      statements.add(sql);

      SQLFuture<Cursor> result = mock(SQLFuture.class);
      boolean isRollback = "rollback".equalsIgnoreCase(sql);
      if (isRollback && failRollbacks) {
        when(result.checkedGet()).thenThrow(new SQLException("vtgate unavailable"));
      } else if (vtSession.isErrorUntilRollback() && !isRollback) {
        when(result.checkedGet()).thenThrow(new SQLException(
            "VT09032: previous transaction failed. Issue a ROLLBACK to resolve the failure."));
      } else {
        if (isRollback) {
          clearErrorUntilRollback(vtSession);
        }
        when(result.checkedGet()).thenReturn(mock(Cursor.class));
      }
      return result;
    }

    private static void clearErrorUntilRollback(VTSession vtSession) {
      vtSession.setSession(vtSession.getSession().toBuilder().setErrorUntilRollback(false).build());
    }
  }

  interface Runthis {

    void run() throws SQLException;
  }

  private void assertFailsOnClosedConnection(VitessConnection connection, Runthis failingRunnable)
      throws SQLException {
    connection.close();
    try {
      failingRunnable.run();
      fail("expected this to fail on a closed connection");
    } catch (SQLException e) {
      assertEquals(e.getMessage(), Constants.SQLExceptionMessages.CONN_CLOSED);
    }
  }

}
