/*
 * Copyright 2020 LinkedIn Corp. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *
 */

package com.github.ambry.named;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
import com.github.ambry.account.Account;
import com.github.ambry.account.Container;
import com.github.ambry.mysql.MySqlUtils.DbEndpoint.SSLMode;
import com.github.ambry.account.InMemAccountService;
import com.github.ambry.clustermap.MockClusterMap;
import com.github.ambry.clustermap.PartitionId;
import com.github.ambry.commons.BlobId;
import com.github.ambry.config.MySqlNamedBlobDbConfig;
import com.github.ambry.config.VerifiableProperties;
import com.github.ambry.mysql.MySqlUtils;
import com.github.ambry.protocol.NamedBlobState;
import com.github.ambry.rest.RestServiceErrorCode;
import com.github.ambry.rest.RestServiceException;
import com.github.ambry.utils.TestUtils;
import com.github.ambry.utils.Utils;
import com.mysql.cj.NativeSession;
import com.mysql.cj.jdbc.ConnectionImpl;
import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.jdbc.JdbcPropertySetImpl;
import com.mysql.cj.protocol.ServerSession;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TimeZone;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.InOrder;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;


/**
 * Tests for {@link MySqlNamedBlobDb} that require a mocked data source.
 */
public class MySqlNamedBlobDbTest {
  private final List<String> datacenters = Arrays.asList("dc3", "dc2", "dc1");
  private static final Set<String> notFoundDatacenters = new HashSet<>();
  private final String localDatacenter = "dc1";
  private final String foundDatacenter = "dc3";
  private final MockDataSourceFactory dataSourceFactory = new MockDataSourceFactory();
  private final InMemAccountService accountService = new InMemAccountService(false, false);
  private final MySqlNamedBlobDb namedBlobDb;
  private final Account account;
  private final Container container;
  private PartitionId partitionId;
  private static String id;

  public MySqlNamedBlobDbTest() throws IOException {
    Properties properties = new Properties();
    JSONArray dbInfo = new JSONArray();
    for (String datacenter : datacenters) {
      dbInfo.put(new JSONObject().put("url", "jdbc:mysql://" + datacenter)
          .put("datacenter", datacenter)
          .put("isWriteable", true)
          .put("username", "test")
          .put("password", "password")
          .put("sslMode", SSLMode.NONE));
    }
    properties.setProperty(MySqlNamedBlobDbConfig.DB_INFO, dbInfo.toString());
    namedBlobDb = new MySqlNamedBlobDb(accountService, new MySqlNamedBlobDbConfig(new VerifiableProperties(properties)),
        dataSourceFactory, localDatacenter, new Metrics(new MetricRegistry(), ""));
    account = accountService.createAndAddRandomAccount();
    container = account.getAllContainers().iterator().next();
    MockClusterMap clusterMap = new MockClusterMap();
    partitionId = clusterMap.getWritablePartitionIds(MockClusterMap.DEFAULT_PARTITION_CLASS).get(0);
    id = getBlobId(account, container);
    notFoundDatacenters.addAll(Arrays.asList("dc1", "dc2"));
  }

  @Test
  public void testRetryGetNamedBlobFromDiffDcs() throws Exception {
    dataSourceFactory.setLocalDatacenter(localDatacenter);
    dataSourceFactory.triggerEmptyResultSetForLocalDataCenter(datacenters);
    NamedBlobRecord namedBlobRecord = namedBlobDb.get(account.getName(), container.getName(), "blobName").get();
    assertEquals("Blob Id is not matched with the record", id, namedBlobRecord.getBlobId());
    NamedBlobRecord namedBlobRecord1 = namedBlobDb.get(account.getName(), container.getName(), "blobName").get();
    assertEquals("Blob Id is not matched with the record", id, namedBlobRecord1.getBlobId());
    dataSourceFactory.triggerEmptyResultSetForAllDataCenters(datacenters);
    checkErrorCode(() -> namedBlobDb.get(account.getName(), container.getName(), "blobName"), RestServiceErrorCode.NotFound);
  }

  @Test
  public void testRetryDeleteNamedBlob() throws Exception {
    dataSourceFactory.setLocalDatacenter(localDatacenter);
    dataSourceFactory.triggerEmptyResultSetForLocalDataCenter(datacenters);
    checkErrorCode(() -> namedBlobDb.delete(account.getName(), container.getName(), "blobName"), RestServiceErrorCode.NotFound);
  }

  @Test
  public void testFenceAwarePutRetriesOnlyConfirmedDeadlocksOnce() throws Exception {
    Properties props = new Properties();
    props.setProperty(MySqlNamedBlobDbConfig.DB_INFO, buildSmallPoolConfig(1, 1, 1).dbInfo);
    props.setProperty(MySqlNamedBlobDbConfig.HONOR_RETIREMENT_FENCE, "true");
    DataSource source = mock(DataSource.class);
    Connection connection = mock(Connection.class);
    PreparedStatement insert = mock(PreparedStatement.class);
    Statement probe = mock(Statement.class);
    ResultSet settings = mock(ResultSet.class);
    ConnectionImpl driver = mock(ConnectionImpl.class);
    NativeSession session = mock(NativeSession.class);
    when(driver.getSession()).thenReturn(session);
    when(session.getServerSession()).thenReturn(mock(ServerSession.class));
    when(connection.unwrap(JdbcConnection.class)).thenReturn(driver);
    when(driver.getPropertySet()).thenReturn(new JdbcPropertySetImpl());
    when(source.getConnection()).thenReturn(connection);
    when(connection.createStatement()).thenReturn(probe);
    when(probe.executeQuery(startsWith("SELECT"))).thenReturn(settings);
    when(settings.next()).thenReturn(true);
    when(settings.getBoolean(1)).thenReturn(true);
    when(settings.getString(2)).thenReturn("REPEATABLE-READ");
    when(connection.prepareStatement(startsWith("INSERT"))).thenReturn(insert);
    SQLException lostReply = new SQLException("Connection lost waiting for INSERT reply", "08S01");
    SQLException timeout = new SQLException("Lock wait timeout", "40001", 1205);
    SQLException deadlock = new SQLException("Deadlock victim", "40001", 1213);
    when(insert.executeUpdate()).thenThrow(lostReply, timeout, deadlock, deadlock, deadlock).thenReturn(0);
    Metrics metrics = new Metrics(new MetricRegistry(), "");
    try (MySqlNamedBlobDb db = new MySqlNamedBlobDb(accountService,
        new MySqlNamedBlobDbConfig(new VerifiableProperties(props)), endpoint -> source, localDatacenter,
        metrics)) {
      NamedBlobRecord record = NamedBlobRecord.forPut(account.getName(), container.getName(), "name", id, -1, 1);
      for (SQLException original : Arrays.asList(lostReply, timeout)) {
        TestUtils.assertException(ExecutionException.class, () -> db.put(record, NamedBlobState.READY, true)
            .get(5, TimeUnit.SECONDS), e -> assertSame(original, e.getCause()));
      }
      verify(insert, times(2)).executeUpdate();
      TestUtils.assertException(ExecutionException.class, () -> db.put(record, NamedBlobState.READY, true)
          .get(5, TimeUnit.SECONDS), e -> {
            RestServiceException unavailable = (RestServiceException) e.getCause();
            assertEquals(RestServiceErrorCode.ServiceUnavailable, unavailable.getErrorCode());
            assertSame(deadlock, unavailable.getCause());
          });
      verify(insert, times(4)).executeUpdate();
      assertEquals(3, metrics.namedBlobDBInsertErrorCount.getCount());
      checkErrorCode(() -> db.put(record, NamedBlobState.READY, true), RestServiceErrorCode.ServiceUnavailable);
      assertEquals(1, metrics.fenceAwarePutVersionRejectedCount.getCount());
      when(settings.getString(2)).thenReturn("READ-COMMITTED");
      SQLException discardFailure = new SQLException("Connection abort failed");
      doThrow(discardFailure).when(connection).abort(any());
      TestUtils.assertException(ExecutionException.class, () -> db.put(record, NamedBlobState.READY, true)
          .get(5, TimeUnit.SECONDS), e -> {
            assertEquals(RestServiceErrorCode.ServiceUnavailable, ((RestServiceException) e.getCause()).getErrorCode());
            assertArrayEquals(new Throwable[]{discardFailure}, e.getCause().getSuppressed());
          });
      verify(connection).abort(any());
      verify(connection, times(4)).close();
      verify(connection, never()).setAutoCommit(true);
      assertEquals(1, metrics.connectionCloseErrorCount.getCount());
      verify(insert, times(6)).executeUpdate();
      verify(source, times(5)).getConnection();
      assertEquals(3, metrics.namedBlobDBInsertErrorCount.getCount());
      assertEquals(3, metrics.fenceAwarePutDeadlockCount.getCount());
      assertEquals(1, metrics.fenceAwarePutSessionRejectedCount.getCount());
    }
  }

  @Test
  public void testHardDeleteReturnsVersionsWhenPoolReturnFails() throws Exception {
    Connection connection = mock(Connection.class);
    DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(connection);
    PreparedStatement mutation = mockHardDelete(connection);
    doThrow(new SQLException("Failed to return connection", "08006")).when(connection).close();
    Metrics metrics = new Metrics(new MetricRegistry(), "");
    try (MySqlNamedBlobDb db = hardDeleteDb(source, metrics)) {
      DeleteResult result = db.delete(account.getName(), container.getName(), "name").get(5, TimeUnit.SECONDS);
      assertEquals(Arrays.asList(new DeleteResult.BlobVersion(id, 2, false), new DeleteResult.BlobVersion(id, 1, false)),
          result.getBlobVersions());
      InOrder order = inOrder(mutation, connection);
      order.verify(mutation).executeUpdate();
      order.verify(connection).commit();
      order.verify(connection).close();
      verify(connection, never()).rollback();
      assertEquals(1, metrics.connectionCloseErrorCount.getCount());
      assertEquals(0, metrics.namedBlobDBDeleteErrorCount.getCount());
      assertEquals(1, localConnectionFailures(metrics));
    }
  }

  @Test
  public void testCommitFailureRemainsPrimaryWhenPoolReturnFails() throws Exception {
    Connection connection = mock(Connection.class);
    DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(connection);
    mockHardDelete(connection);
    SQLException commitFailure = new SQLException("Commit not acknowledged");
    doThrow(commitFailure).when(connection).commit();
    doThrow(new SQLException("Failed to return connection")).when(connection).close();
    Metrics metrics = new Metrics(new MetricRegistry(), "");
    try (MySqlNamedBlobDb db = hardDeleteDb(source, metrics)) {
      TestUtils.assertException(ExecutionException.class,
          () -> db.delete(account.getName(), container.getName(), "name").get(5, TimeUnit.SECONDS),
          e -> assertSame(commitFailure, e.getCause()));
      verify(connection).rollback();
      assertEquals(1, metrics.connectionCloseErrorCount.getCount());
      assertEquals(1, metrics.namedBlobDBDeleteErrorCount.getCount());
    }
  }

  @Test
  public void testResetFailureAfterCommitEvictsHikariConnection() throws Exception {
    Connection broken = mock(Connection.class);
    Connection replacement = mock(Connection.class);
    mockHardDelete(broken);
    // A non-connection SQLState is not fatal to Hikari. The executor must evict before returning this connection.
    doThrow(new SQLException("Autocommit reset failed", "HY000")).doNothing().when(broken).setAutoCommit(true);
    Metrics metrics = new Metrics(new MetricRegistry(), "");
    try (HikariDataSource pool = singleConnectionPool(broken, replacement);
        MySqlNamedBlobDb db = hardDeleteDb(pool, metrics)) {
      DeleteResult result = db.delete(account.getName(), container.getName(), "name").get(5, TimeUnit.SECONDS);
      assertEquals(Arrays.asList(new DeleteResult.BlobVersion(id, 2, false), new DeleteResult.BlobVersion(id, 1, false)),
          result.getBlobVersions());
      InOrder order = inOrder(broken);
      order.verify(broken).commit();
      order.verify(broken).setAutoCommit(true);
      verify(broken, never()).rollback();
      try (Connection next = pool.getConnection()) {
        assertSame(replacement, next.unwrap(Connection.class));
      }
      assertEquals(0, metrics.namedBlobDBDeleteErrorCount.getCount());
      assertEquals(1, metrics.connectionCloseErrorCount.getCount());
      assertEquals(0, localConnectionFailures(metrics));
    }
  }

  @Test
  public void testResetFailureAfterRollbackPreservesCommitFailure() throws Exception {
    Connection connection = mock(Connection.class);
    DataSource source = mock(DataSource.class);
    when(source.getConnection()).thenReturn(connection);
    mockHardDelete(connection);
    SQLException commitFailure = new SQLException("Commit not acknowledged");
    SQLException resetFailure = new SQLException("Connection lost resetting autocommit", "08006");
    doThrow(commitFailure).when(connection).commit();
    doThrow(resetFailure).when(connection).setAutoCommit(true);
    Metrics metrics = new Metrics(new MetricRegistry(), "");
    try (MySqlNamedBlobDb db = hardDeleteDb(source, metrics)) {
      TestUtils.assertException(ExecutionException.class,
          () -> db.delete(account.getName(), container.getName(), "name").get(5, TimeUnit.SECONDS),
          e -> assertSame(commitFailure, e.getCause()));
      assertArrayEquals(new Throwable[]{resetFailure}, commitFailure.getSuppressed());
      InOrder order = inOrder(connection);
      order.verify(connection).rollback();
      order.verify(connection).setAutoCommit(true);
      order.verify(connection).abort(any());
      verify(connection, never()).close();
      assertEquals(1, metrics.namedBlobDBDeleteErrorCount.getCount());
      assertEquals(1, metrics.connectionCloseErrorCount.getCount());
      assertEquals(1, localConnectionFailures(metrics));
    }
  }

  private long localConnectionFailures(Metrics metrics) {
    return metrics.getMetricRegistry().getCounters()
        .get(MetricRegistry.name(MySqlNamedBlobDb.class, "NamedBlobDBConnectionFailureCount." + localDatacenter))
        .getCount();
  }

  private HikariDataSource singleConnectionPool(Connection broken, Connection replacement) throws SQLException {
    DataSource physicalSource = mock(DataSource.class);
    for (Connection physical : Arrays.asList(broken, replacement)) {
      when(physical.getAutoCommit()).thenReturn(true);
      when(physical.isValid(anyInt())).thenReturn(true);
    }
    when(physicalSource.getConnection()).thenReturn(broken, replacement);
    HikariDataSource pool = new HikariDataSource();
    pool.setDataSource(physicalSource);
    pool.setMaximumPoolSize(1);
    pool.setMinimumIdle(0);
    pool.setInitializationFailTimeout(-1);
    pool.setConnectionTimeout(3000);
    return pool;
  }

  @Test
  public void testRollbackFailureEvictsHikariConnection() throws Exception {
    Connection broken = mock(Connection.class);
    Connection replacement = mock(Connection.class);
    AssertionError failure = new AssertionError("Transaction interrupted");
    when(broken.prepareStatement(startsWith("SELECT"))).thenThrow(failure);
    SQLException rollbackFailure = new SQLException("Rollback failed");
    doThrow(rollbackFailure).when(broken).rollback();
    try (HikariDataSource pool = singleConnectionPool(broken, replacement)) {
      try (MySqlNamedBlobDb db = hardDeleteDb(pool, new Metrics(new MetricRegistry(), ""))) {
        TestUtils.assertException(ExecutionException.class,
            () -> db.delete(account.getName(), container.getName(), "name").get(5, TimeUnit.SECONDS),
            e -> assertSame(failure, e.getCause().getCause()));
        assertArrayEquals(new Throwable[]{rollbackFailure}, failure.getSuppressed());
        try (Connection next = pool.getConnection()) {
          assertSame(replacement, next.unwrap(Connection.class));
        }
        verify(broken, never()).setAutoCommit(true);
        verify(broken, never()).commit();
      }
    }
  }

  private MySqlNamedBlobDb hardDeleteDb(DataSource localSource, Metrics metrics) {
    Properties props = new Properties();
    props.setProperty(MySqlNamedBlobDbConfig.DB_INFO, buildSmallPoolConfig(1, 1, 1).dbInfo);
    props.setProperty(MySqlNamedBlobDbConfig.ENABLE_HARD_DELETE, "true");
    return new MySqlNamedBlobDb(accountService, new MySqlNamedBlobDbConfig(new VerifiableProperties(props)),
        endpoint -> localDatacenter.equals(endpoint.getDatacenter()) ? localSource : mock(DataSource.class),
        localDatacenter, metrics);
  }

  private PreparedStatement mockHardDelete(Connection connection) throws SQLException {
    PreparedStatement select = mock(PreparedStatement.class);
    ResultSet versions = mock(ResultSet.class);
    when(connection.prepareStatement(startsWith("SELECT"))).thenReturn(select);
    when(select.executeQuery()).thenReturn(versions);
    when(versions.next()).thenReturn(true, true, false);
    when(versions.getBytes(1)).thenReturn(Utils.base64DecodeUrlSafe(id));
    when(versions.getLong(2)).thenReturn(2L, 1L);
    PreparedStatement mutation = mock(PreparedStatement.class);
    when(connection.prepareStatement(startsWith("DELETE"))).thenReturn(mutation);
    return mutation;
  }

  /**
   * Test connection failure.
   */
  @Test
  public void testConnectionFailure() throws Exception {
    SQLException sqlException = new SQLException("bad");
    dataSourceFactory.triggerConnectionError(localDatacenter, sqlException);
    TestUtils.assertException(ExecutionException.class,
        () -> namedBlobDb.get(account.getName(), container.getName(), "blobName").get(),
        e -> Assert.assertEquals(sqlException, e.getCause()));
  }

  /**
   * Test query execution failure
   */
  @Test
  public void testQueryExecutionFailure() throws Exception {
    SQLException sqlException = new SQLException("bad");
    dataSourceFactory.triggerQueryExecutionError(localDatacenter, sqlException);
    TestUtils.assertException(ExecutionException.class,
        () -> namedBlobDb.get(account.getName(), container.getName(), "blobName").get(),
        e -> Assert.assertEquals(sqlException, e.getCause()));
  }

  @Test
  public void testPullAndCleanStaleNamedBlobs() throws Exception {
    dataSourceFactory.setLocalDatacenter(localDatacenter);
    dataSourceFactory.triggerEmptyResultSetForLocalDataCenter(datacenters);
    List<StaleNamedBlob> staleNamedBlobs = getStaleBlobList();
    namedBlobDb.cleanupStaleData(staleNamedBlobs);
  }

  @Test
  public void testPurgeReturnsLatestAndInProgressWithoutRetention() throws Exception {
    Connection connection = mock(Connection.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet rows = mock(ResultSet.class);
    when(dataSourceFactory.dataSources.get(localDatacenter).getConnection()).thenReturn(connection);
    when(connection.prepareStatement(MySqlNamedBlobDb.GET_BLOBS_FOR_CONTAINER_PURGE)).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(rows);
    when(rows.next()).thenReturn(true, true, false);
    when(rows.getShort(1)).thenReturn(account.getId());
    when(rows.getShort(2)).thenReturn(container.getId());
    when(rows.getString(3)).thenReturn("same-name");
    when(rows.getBytes(4)).thenReturn(Utils.base64DecodeUrlSafe(id));
    when(rows.getLong(5)).thenReturn(1L, 2L);
    when(rows.getInt(6)).thenReturn(NamedBlobState.READY.ordinal(), NamedBlobState.IN_PROGRESS.ordinal());
    when(rows.getTimestamp(7)).thenReturn(new java.sql.Timestamp(System.currentTimeMillis()));

    NamedBlobDb.StaleBlobsWithLatestBlobName page = namedBlobDb.pullStaleBlobs(container, "\0", 2, true).get();

    assertEquals(2, page.getStaleBlobs().size());
    assertEquals(1L, page.getStaleBlobs().get(0).getVersion());
    assertEquals(2L, page.getStaleBlobs().get(1).getVersion());
    assertEquals("same-name", page.getLatestBlob());
    verify(statement).setInt(1, container.getId());
    verify(statement).setInt(2, container.getParentAccountId());
    verify(statement).setString(3, "\0");
    verify(statement).setInt(4, 2);
    assertTrue(MySqlNamedBlobDb.GET_BLOBS_FOR_CONTAINER_PURGE.contains("ORDER BY blob_name ASC, version ASC"));
  }

  @Test
  public void testPurgeEmptyPageAndDefaultLimit() throws Exception {
    Connection connection = mock(Connection.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet rows = mock(ResultSet.class);
    when(dataSourceFactory.dataSources.get(localDatacenter).getConnection()).thenReturn(connection);
    when(connection.prepareStatement(MySqlNamedBlobDb.GET_BLOBS_FOR_CONTAINER_PURGE)).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(rows);

    NamedBlobDb.StaleBlobsWithLatestBlobName page = namedBlobDb.pullStaleBlobs(container, "\0", 0, true).get();

    assertTrue(page.getStaleBlobs().isEmpty());
    assertNull(page.getLatestBlob());
    int defaultPageSize = buildSmallPoolConfig(1, 1, 100).queryStaleDataMaxResults;
    verify(statement).setInt(4, defaultPageSize);
  }

  /**
   * Verify that {@link MySqlNamedBlobDb.TransactionExecutor} registers the per-datacenter queue-size and
   * active-count gauges, the per-datacenter rejected-count counter, and the per-datacenter enqueue-wait histogram
   * on construction.
   */
  @Test
  public void testTransactionExecutorMetricsRegistered() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    Metrics metrics = new Metrics(registry, "");
    MySqlNamedBlobDb db =
        new MySqlNamedBlobDb(accountService, buildSmallPoolConfig(1, 1, 100), dataSourceFactory, localDatacenter,
            metrics);
    try {
      for (String dc : datacenters) {
        assertTrue("queue-size gauge missing for datacenter " + dc, registry.getGauges()
            .containsKey("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorQueueSize." + dc));
        assertTrue("active-count gauge missing for datacenter " + dc, registry.getGauges()
            .containsKey("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorActiveCount." + dc));
        assertTrue("rejected counter missing for datacenter " + dc, registry.getCounters()
            .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobTransactionRejectedCount." + dc));
        assertTrue("enqueue-wait histogram missing for datacenter " + dc, registry.getHistograms()
            .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobEnqueueWaitTimeInMs." + dc));
        assertTrue("connection-failure counter missing for datacenter " + dc, registry.getCounters()
            .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobDBConnectionFailureCount." + dc));
      }
    } finally {
      db.close();
    }
  }

  /**
   * Verify that {@code NamedBlobDBConnectionFailureCount.<dc>} increments when a query fails with a
   * SQLSTATE 08* exception (connection-class failure, e.g. MySQL CommunicationsException) and does
   * NOT increment for other SQLException types or non-connection SQLSTATEs.
   */
  @Test
  public void testConnectionFailureCounterIncrementsOnSqlState08() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    Metrics metrics = new Metrics(registry, "");
    MySqlNamedBlobDb db =
        new MySqlNamedBlobDb(accountService, buildSmallPoolConfig(1, 1, 100), dataSourceFactory, localDatacenter,
            metrics);
    try {
      String metricName =
          "com.github.ambry.named.MySqlNamedBlobDb.NamedBlobDBConnectionFailureCount." + localDatacenter;
      Counter counter = registry.getCounters().get(metricName);
      assertNotNull("connection-failure counter not registered for " + localDatacenter, counter);

      // SQLSTATE 08S01 — MySQL "Communication link failure" (CommunicationsException).
      SQLException communicationLinkFailure = new SQLException("Communications link failure", "08S01", 0);
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, communicationLinkFailure);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(communicationLinkFailure, e.getCause()));
      assertEquals("counter should increment on SQLSTATE 08S01", 1L, counter.getCount());

      // SQLSTATE 42000 — syntax-class error. Must not increment.
      SQLException syntaxError = new SQLException("syntax error", "42000", 1064);
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, syntaxError);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(syntaxError, e.getCause()));
      assertEquals("counter must not increment on non-connection SQLSTATE", 1L, counter.getCount());

      // SQLSTATE 08006 — generic "connection failure", should also count.
      SQLException connectionFailure = new SQLException("connection failure", "08006", 0);
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, connectionFailure);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(connectionFailure, e.getCause()));
      assertEquals("counter should increment on any SQLSTATE 08*", 2L, counter.getCount());

      // SQLException with null SQLSTATE — must not increment (defensive).
      SQLException nullState = new SQLException("no state");
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, nullState);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(nullState, e.getCause()));
      assertEquals("counter must not increment when SQLSTATE is null", 2L, counter.getCount());

      SQLException wrappedTimeout = new SQLException("generic driver error", "S1000", new SocketTimeoutException());
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, wrappedTimeout);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(5, TimeUnit.SECONDS),
          e -> assertEquals(wrappedTimeout, e.getCause()));
      assertEquals("legacy transactions must not count generic socket errors", 2L, counter.getCount());
      assertEquals(0, metrics.retirementConnectionFailureCount.getCount());

      // Direct SQLNonTransientConnectionException (mimics MySQL CommunicationsException) — counts via type.
      SQLException directNonTransient = new SQLNonTransientConnectionException("communications failure");
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, directNonTransient);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(directNonTransient, e.getCause()));
      assertEquals("counter should increment on SQLNonTransientConnectionException", 3L, counter.getCount());

      // Direct SQLTransientConnectionException (mimics HikariCP pool-timeout shape) — counts via type.
      SQLException directTransient = new SQLTransientConnectionException("pool timeout");
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, directTransient);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(directTransient, e.getCause()));
      assertEquals("counter should increment on SQLTransientConnectionException", 4L, counter.getCount());

      // SQLSTATE 40001 (deadlock) — adjacent rollback class, NOT a connection failure.
      SQLException deadlock = new SQLException("deadlock", "40001", 1213);
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, deadlock);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(deadlock, e.getCause()));
      assertEquals("counter must not increment on SQLSTATE 40001 (deadlock)", 4L, counter.getCount());

      // Outer SQLException with no SQLSTATE, cause = SQLException with 08006 — counts via getCause walk.
      SQLException wrappedConnFailure = new SQLException("wrapper, no state");
      wrappedConnFailure.initCause(new SQLException("inner conn failure", "08006"));
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, wrappedConnFailure);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(wrappedConnFailure, e.getCause()));
      assertEquals("counter should increment when 08* is in cause chain", 5L, counter.getCount());

      // Outer 99999 with getNextException() = 08006 — counts via next-exception chain.
      SQLException withNext = new SQLException("outer", "99999");
      withNext.setNextException(new SQLException("next conn failure", "08006"));
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, withNext);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(withNext, e.getCause()));
      assertEquals("counter should increment when 08* reachable via getNextException", 6L, counter.getCount());

      // Outer SQLException with no SQLSTATE, cause = SQLNonTransientConnectionException — counts via cause walk to type.
      SQLException wrappedTyped = new SQLException("wrapper, no state");
      wrappedTyped.initCause(new SQLNonTransientConnectionException("inner typed"));
      dataSourceFactory.triggerQueryExecutionError(localDatacenter, wrappedTyped);
      TestUtils.assertException(ExecutionException.class,
          () -> db.get(account.getName(), container.getName(), "blobName").get(),
          e -> Assert.assertEquals(wrappedTyped, e.getCause()));
      assertEquals("counter should increment when typed connection exception is in cause chain", 7L,
          counter.getCount());
    } finally {
      db.close();
    }
  }

  /**
   * Verify that {@link MySqlNamedBlobDb.TransactionExecutor#close()} deregisters all per-datacenter metrics so
   * subsequent instantiations do not leak metrics or fail with duplicate-registration errors.
   */
  @Test
  public void testTransactionExecutorGaugesRemovedOnClose() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    Metrics metrics = new Metrics(registry, "");
    MySqlNamedBlobDb db =
        new MySqlNamedBlobDb(accountService, buildSmallPoolConfig(1, 1, 100), dataSourceFactory, localDatacenter,
            metrics);
    db.close();
    for (String dc : datacenters) {
      assertFalse("queue-size gauge for " + dc + " should be removed after close", registry.getGauges()
          .containsKey("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorQueueSize." + dc));
      assertFalse("active-count gauge for " + dc + " should be removed after close", registry.getGauges()
          .containsKey("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorActiveCount." + dc));
      assertFalse("rejected counter for " + dc + " should be removed after close", registry.getCounters()
          .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobTransactionRejectedCount." + dc));
      assertFalse("enqueue-wait histogram for " + dc + " should be removed after close", registry.getHistograms()
          .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobEnqueueWaitTimeInMs." + dc));
      assertFalse("connection-failure counter for " + dc + " should be removed after close", registry.getCounters()
          .containsKey("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobDBConnectionFailureCount." + dc));
    }
  }

  /**
   * Verify that {@link MySqlNamedBlobDb.TransactionExecutor} records enqueue-wait time on a successful submission.
   */
  @Test
  public void testEnqueueWaitTimeRecordedOnSuccessfulSubmit() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    Metrics metrics = new Metrics(registry, "");
    dataSourceFactory.setLocalDatacenter(localDatacenter);
    dataSourceFactory.triggerEmptyResultSetForLocalDataCenter(datacenters);
    MySqlNamedBlobDb db =
        new MySqlNamedBlobDb(accountService, buildSmallPoolConfig(1, 1, 100), dataSourceFactory, localDatacenter,
            metrics);
    try {
      // Issue any DB call; the resolution itself does not need to succeed for the histogram update to fire.
      try {
        db.get(account.getName(), container.getName(), "blobName").get(10, TimeUnit.SECONDS);
      } catch (Exception ignored) {
        // We only care that the worker thread ran and recorded the histogram.
      }
      Histogram enqueueWaitTime = registry.getHistograms()
          .get("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobEnqueueWaitTimeInMs." + localDatacenter);
      assertNotNull("per-datacenter enqueue-wait histogram missing", enqueueWaitTime);
      assertTrue("enqueue-wait histogram should have at least one sample", enqueueWaitTime.getCount() >= 1);
    } finally {
      db.close();
    }
  }

  /**
   * Verify that submissions are rejected with {@link RestServiceErrorCode#ServiceUnavailable} when the per-datacenter
   * work queue is full, and that the rejection counter increments. Uses {@code delete} (autoCommit=false) which routes
   * directly to the local datacenter executor without the cross-DC retry policy that {@code get} applies.
   */
  @Test
  public void testTransactionRejectedWhenQueueFull() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    Metrics metrics = new Metrics(registry, "");
    CountDownLatch workerEntered = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);

    MySqlNamedBlobDb.DataSourceFactory blockingFactory = endpoint -> {
      DataSource ds = mock(DataSource.class);
      try {
        when(ds.getConnection()).thenAnswer(inv -> {
          workerEntered.countDown();
          if (!releaseWorker.await(30, TimeUnit.SECONDS)) {
            throw new SQLException("test timeout waiting for release");
          }
          // Build a connection that yields no rows so the lambda completes once released. The
          // delete path uses executeUpdate, which we let return 0 rows affected.
          Connection connection = mock(Connection.class);
          PreparedStatement statement = mock(PreparedStatement.class);
          ResultSet resultSet = mock(ResultSet.class);
          when(resultSet.next()).thenReturn(false);
          when(statement.executeQuery()).thenReturn(resultSet);
          when(statement.executeUpdate()).thenReturn(0);
          when(connection.prepareStatement(any())).thenReturn(statement);
          return connection;
        });
      } catch (SQLException e) {
        throw new RuntimeException(e);
      }
      return ds;
    };

    MySqlNamedBlobDb db =
        new MySqlNamedBlobDb(accountService, buildSmallPoolConfig(1, 1, 1), blockingFactory, localDatacenter, metrics);
    try {
      // Op 1: occupies the single worker (blocks on releaseWorker latch).
      CompletableFuture<?> op1 = db.delete(account.getName(), container.getName(), "blob1");
      assertTrue("worker did not enter dataSource.getConnection()",
          workerEntered.await(10, TimeUnit.SECONDS));
      // Op 2: fills the bounded queue (capacity 1).
      CompletableFuture<?> op2 = db.delete(account.getName(), container.getName(), "blob2");
      // Op 3: queue is full, worker is busy → AbortPolicy rejects.
      CompletableFuture<?> op3 = db.delete(account.getName(), container.getName(), "blob3");

      TestUtils.assertException(ExecutionException.class, () -> op3.get(5, TimeUnit.SECONDS), e -> {
        RestServiceException rse = (RestServiceException) e.getCause();
        assertEquals("rejected transaction should surface as ServiceUnavailable",
            RestServiceErrorCode.ServiceUnavailable, rse.getErrorCode());
      });
      Counter rejected = registry.getCounters()
          .get("com.github.ambry.named.MySqlNamedBlobDb.NamedBlobTransactionRejectedCount." + localDatacenter);
      assertNotNull("per-datacenter rejected counter missing", rejected);
      assertEquals("rejected counter should be 1 after one rejection", 1, rejected.getCount());

      // Confirm gauges reflect the busy/queued state before we drain.
      Gauge<?> queueGauge = registry.getGauges()
          .get("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorQueueSize." + localDatacenter);
      Gauge<?> activeGauge = registry.getGauges()
          .get("com.github.ambry.named.MySqlNamedBlobDb.TransactionExecutorActiveCount." + localDatacenter);
      assertNotNull("queue-size gauge missing", queueGauge);
      assertNotNull("active-count gauge missing", activeGauge);
      assertEquals("queue should hold op2", 1, ((Number) queueGauge.getValue()).intValue());
      assertEquals("worker should be running op1", 1, ((Number) activeGauge.getValue()).intValue());

      // Drain the worker so op1 / op2 can complete cleanly during shutdown.
      releaseWorker.countDown();
      try {
        op1.get(10, TimeUnit.SECONDS);
      } catch (Exception ignored) {
        // delete on an empty result set typically yields NotFound; we don't care about op1's outcome here.
      }
      try {
        op2.get(10, TimeUnit.SECONDS);
      } catch (Exception ignored) {
        // same as above.
      }
    } finally {
      releaseWorker.countDown();
      db.close();
    }
  }

  /**
   * Build a {@link MySqlNamedBlobDbConfig} with the test datacenters and the given pool / queue sizing.
   */
  private MySqlNamedBlobDbConfig buildSmallPoolConfig(int localPoolSize, int remotePoolSize,
      int maxPendingTransactionsPerDatacenter) {
    Properties properties = new Properties();
    JSONArray dbInfo = new JSONArray();
    for (String datacenter : datacenters) {
      dbInfo.put(new JSONObject().put("url", "jdbc:mysql://" + datacenter)
          .put("datacenter", datacenter)
          .put("isWriteable", true)
          .put("username", "test")
          .put("password", "password")
          .put("sslMode", SSLMode.NONE));
    }
    properties.setProperty(MySqlNamedBlobDbConfig.DB_INFO, dbInfo.toString());
    properties.setProperty(MySqlNamedBlobDbConfig.LOCAL_POOL_SIZE, Integer.toString(localPoolSize));
    properties.setProperty(MySqlNamedBlobDbConfig.REMOTE_POOL_SIZE, Integer.toString(remotePoolSize));
    properties.setProperty(MySqlNamedBlobDbConfig.MAX_PENDING_TRANSACTIONS_PER_DATACENTER,
        Integer.toString(maxPendingTransactionsPerDatacenter));
    return new MySqlNamedBlobDbConfig(new VerifiableProperties(properties));
  }


  /**
   * Helper method to obtain stale blobs
   */
  private List<StaleNamedBlob> getStaleBlobList() throws ExecutionException, InterruptedException {
    List<StaleNamedBlob> staleNamedBlobsList = new ArrayList<>();
    NamedBlobDb.StaleBlobsWithLatestBlobName staleBlobsWithLatestBlobName;

    Set<Container> containers = accountService.getContainersByStatus(Container.ContainerStatus.ACTIVE);
    for (Container container : containers) {

      staleBlobsWithLatestBlobName = namedBlobDb.pullStaleBlobs(container, "\0").get();
      staleNamedBlobsList.addAll(staleBlobsWithLatestBlobName.getStaleBlobs());
    }
    return staleNamedBlobsList;
  }

  private StaleNamedBlob readyVersion(String blobName, long version, long ageMillis) {
    long now = System.currentTimeMillis();
    return new StaleNamedBlob((short) 1, (short) 1, blobName, "blobId-" + version, version, null, NamedBlobState.READY,
        new java.sql.Timestamp(now - ageMillis));
  }

  private StaleNamedBlob inProgressVersion(String blobName, long version, long ageMillis) {
    long now = System.currentTimeMillis();
    return new StaleNamedBlob((short) 1, (short) 1, blobName, "blobId-" + version, version, null,
        NamedBlobState.IN_PROGRESS, new java.sql.Timestamp(now - ageMillis));
  }

  private Set<Long> staleVersionSet(List<StaleNamedBlob> stale) {
    Set<Long> versions = new HashSet<>();
    for (StaleNamedBlob b : stale) {
      versions.add(b.getVersion());
    }
    return versions;
  }

  @Test
  public void testStaleRetentionKeepsNewestNVersions() {
    long day = TimeUnit.DAYS.toMillis(1);
    // 6 READY versions of one blob (version-DESC): v6 (newest, 1d old) .. v1 (oldest, 6d old), all within 180 days.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    for (long v = 6; v >= 1; v--) {
      blobs.add(readyVersion("a", v, (7 - v) * day));
    }
    // Keep newest 3 (v6, v5, v4); clean up v3, v2, v1 (beyond the version limit). Age-based cleanup disabled.
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 3, 0).getStaleBlobs());
    assertEquals(new HashSet<>(Arrays.asList(3L, 2L, 1L)), stale);
  }

  @Test
  public void testStaleRetentionCleansVersionsOlderThanRetentionDays() {
    long day = TimeUnit.DAYS.toMillis(1);
    // v3 latest (10d old), v2 (100d old), v1 (200d old); high version limit so only the age rule applies.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    blobs.add(readyVersion("a", 3, 10 * day));
    blobs.add(readyVersion("a", 2, 100 * day));
    blobs.add(readyVersion("a", 1, 200 * day));
    // 180-day rule: v1 (200d) is cleaned; v2 (100d) kept; latest v3 always kept.
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 5, 180).getStaleBlobs());
    assertEquals(new HashSet<>(Arrays.asList(1L)), stale);
  }

  @Test
  public void testStaleRetentionAlwaysKeepsLatestEvenIfOld() {
    long day = TimeUnit.DAYS.toMillis(1);
    // A single READY version 300 days old is the current version; it must never be cleaned up.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    blobs.add(readyVersion("a", 1, 300 * day));
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 5, 180).getStaleBlobs());
    assertEquals(new HashSet<Long>(), stale);
  }

  @Test
  public void testStaleRetentionKeepsOnlyLatestWhenVersionsIsOne() {
    long day = TimeUnit.DAYS.toMillis(1);
    // Legacy behavior: retentionVersions=1 with age disabled keeps only the latest READY version.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    blobs.add(readyVersion("a", 3, day));
    blobs.add(readyVersion("a", 2, 2 * day));
    blobs.add(readyVersion("a", 1, 3 * day));
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 1, 0).getStaleBlobs());
    assertEquals(new HashSet<>(Arrays.asList(2L, 1L)), stale);
  }

  @Test
  public void testStaleRetentionCountResetsAcrossBlobNames() {
    long day = TimeUnit.DAYS.toMillis(1);
    // Two blob names, each with 3 READY versions (version-DESC within a name; the list is name-ASC then version-DESC).
    // Distinct version numbers so the assertion can tell them apart.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    blobs.add(readyVersion("a", 30, day));
    blobs.add(readyVersion("a", 20, 2 * day));
    blobs.add(readyVersion("a", 10, 3 * day));
    blobs.add(readyVersion("b", 3, day));
    blobs.add(readyVersion("b", 2, 2 * day));
    blobs.add(readyVersion("b", 1, 3 * day));
    // Keep newest 2 per name; the 3rd of each name is stale. If the rank did not reset at the name boundary, b's
    // versions would be ranked beyond 2 and wrongly cleaned.
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 2, 0).getStaleBlobs());
    assertEquals(new HashSet<>(Arrays.asList(10L, 1L)), stale);
  }

  @Test
  public void testStaleRetentionCounterOnlyAdvancesOnReadyVersions() {
    long day = TimeUnit.DAYS.toMillis(1);
    // One blob name with READY and IN_PROGRESS versions interleaved (version-DESC): v5 READY (latest), v4 IN_PROGRESS,
    // v3 READY, v2 IN_PROGRESS, v1 READY. With retentionVersions=2 the READY rank must count only READY versions, so
    // v3 is rank 2 (kept) and v1 is rank 3 (cleaned); the IN_PROGRESS versions (superseded by the latest READY) are
    // cleaned and must not advance the READY rank.
    List<StaleNamedBlob> blobs = new ArrayList<>();
    blobs.add(readyVersion("a", 5, day));
    blobs.add(inProgressVersion("a", 4, day));
    blobs.add(readyVersion("a", 3, day));
    blobs.add(inProgressVersion("a", 2, day));
    blobs.add(readyVersion("a", 1, day));
    Set<Long> stale = staleVersionSet(namedBlobDb.getStaleBlobsForActiveContainer(blobs, 5, 2, 0).getStaleBlobs());
    assertEquals(new HashSet<>(Arrays.asList(4L, 2L, 1L)), stale);
  }

  @Test
  public void testUpdateBlobTtlAndStateToReady() throws Exception {
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    calendar.add(Calendar.DATE, 10);

    dataSourceFactory.setLocalDatacenter(foundDatacenter);
    dataSourceFactory.triggerDataResultSet(datacenters);

    long expirationTimeMs = calendar.getTimeInMillis() + 5000;
    final NamedBlobRecord record = new NamedBlobRecord(account.getName(), container.getName(), "blobName", id, expirationTimeMs);
    PutResult putResult = namedBlobDb.put(record, NamedBlobState.IN_PROGRESS, true).get();

    NamedBlobRecord updatedRecord =
        new NamedBlobRecord(record.getAccountName(), record.getContainerName(), record.getBlobName(),
            record.getBlobId(), record.getExpirationTimeMs(), putResult.getInsertedRecord().getVersion());
    namedBlobDb.updateBlobTtlAndStateToReady(updatedRecord).get();

    NamedBlobRecord namedBlobRecord = namedBlobDb.get(account.getName(), container.getName(), "blobName").get();
    assertEquals("Blob Id is not matched with the record", id, namedBlobRecord.getBlobId());
  }

  /**
   * @param callable an async call, where the {@link Future} is expected to be completed with an exception.
   * @param errorCode the expected {@link RestServiceErrorCode}.
   */
  private void checkErrorCode(Callable<Future<?>> callable, RestServiceErrorCode errorCode) throws Exception {
    TestUtils.assertException(ExecutionException.class, () -> callable.call().get(), e -> {
      RestServiceException rse = (RestServiceException) e.getCause();
      assertEquals("Unexpected error code for get after delete", errorCode, rse.getErrorCode());
    });
  }

  private static class MockDataSourceFactory implements MySqlNamedBlobDb.DataSourceFactory {
    private final Map<String, DataSource> dataSources = new HashMap<>();
    private String localDatacenter;

    @Override
    public DataSource getDataSource(MySqlUtils.DbEndpoint dbEndpoint) {
      return dataSources.computeIfAbsent(dbEndpoint.getDatacenter(), k -> mock(DataSource.class));
    }

    private void setLocalDatacenter(String localDatacenter) {
      this.localDatacenter = localDatacenter;
    }

    private void triggerConnectionError(String datacenter, SQLException connectionError) {
      try {
        DataSource dataSource = dataSources.get(datacenter);
        reset(dataSource);
        when(dataSource.getConnection()).thenThrow(connectionError);
      } catch (SQLException e) {
        throw new RuntimeException(e);
      }
    }

    private void triggerQueryExecutionError(String datacenter, SQLException executionError) {
      try {
        DataSource dataSource = dataSources.get(datacenter);
        reset(dataSource);
        PreparedStatement statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenThrow(executionError);
        when(statement.executeUpdate()).thenThrow(executionError);
        when(statement.execute()).thenThrow(executionError);
        Connection connection = mock(Connection.class);
        when(connection.prepareStatement(any())).thenReturn(statement);
        when(dataSource.getConnection()).thenReturn(connection);
      } catch (SQLException e) {
        throw new RuntimeException(e);
      }
    }

    private void triggerEmptyResultSetForLocalDataCenter(List<String> datacenters) {
      for (String datacenter : datacenters) {
        try {
          DataSource dataSource = dataSources.get(datacenter);
          reset(dataSource);
          PreparedStatement statement = mock(PreparedStatement.class);
          ResultSet resultSet = mock(ResultSet.class);
          if (notFoundDatacenters.contains(datacenter)) {
            when(resultSet.next()).thenReturn(false);
            when(statement.executeQuery()).thenReturn(resultSet);
            Connection connection = mock(Connection.class);
            when(connection.prepareStatement(any())).thenReturn(statement);
            when(dataSource.getConnection()).thenReturn(connection);
          } else {
            when(resultSet.next()).thenReturn(true);
            when(resultSet.getBytes(1)).thenReturn(Utils.base64DecodeUrlSafe(id));
            when(statement.executeQuery()).thenReturn(resultSet);
            Connection connection = mock(Connection.class);
            when(connection.prepareStatement(any())).thenReturn(statement);
            when(dataSource.getConnection()).thenReturn(connection);
          }
        } catch (SQLException e) {
          throw new RuntimeException(e);
        }
      }
    }

    private void triggerDataResultSet(List<String> datacenters) {
      for (String datacenter : datacenters) {
        try {
          DataSource dataSource = dataSources.get(datacenter);
          reset(dataSource);
          PreparedStatement statement = mock(PreparedStatement.class);
          ResultSet resultSet = mock(ResultSet.class);
          when(resultSet.next()).thenReturn(true);
          when(resultSet.getBytes(1)).thenReturn(Utils.base64DecodeUrlSafe(id));
          when(statement.executeQuery()).thenReturn(resultSet);
          Connection connection = mock(Connection.class);
          when(connection.prepareStatement(any())).thenReturn(statement);
          when(dataSource.getConnection()).thenReturn(connection);
          when(statement.executeUpdate()).thenReturn(1);
        } catch (SQLException e) {
          throw new RuntimeException(e);
        }
      }
    }

    private void triggerEmptyResultSetForAllDataCenters(List<String> datacenters) {
      for (String datacenter : datacenters) {
        try {
          DataSource dataSource = dataSources.get(datacenter);
          reset(dataSource);
          PreparedStatement statement = mock(PreparedStatement.class);
          ResultSet resultSet = mock(ResultSet.class);
          when(resultSet.next()).thenReturn(false);
          when(statement.executeQuery()).thenReturn(resultSet);
          Connection connection = mock(Connection.class);
          when(connection.prepareStatement(any())).thenReturn(statement);
          when(dataSource.getConnection()).thenReturn(connection);
        } catch (SQLException e) {
          throw new RuntimeException(e);
        }
      }
    }
  }

  /**
   * Get a sample blob ID.
   * @param account the account of the blob.
   * @param container the container of the blob.
   * @return the base64 blob ID.
   */
  private String getBlobId(Account account, Container container) {
    return new BlobId(BlobId.BLOB_ID_V6, BlobId.BlobIdType.NATIVE, (byte) 0, account.getId(), container.getId(),
        partitionId, false, BlobId.BlobDataType.SIMPLE).getID();
  }
}
