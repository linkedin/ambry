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
import com.github.ambry.account.AccountService;
import com.github.ambry.account.Container;
import com.github.ambry.commons.BlobId;
import com.github.ambry.commons.Callback;
import com.github.ambry.commons.RetryExecutor;
import com.github.ambry.commons.RetryPolicies;
import com.github.ambry.config.MySqlNamedBlobDbConfig;
import com.github.ambry.frontend.Page;
import com.github.ambry.mysql.MySqlUtils;
import com.github.ambry.mysql.MySqlUtils.DbEndpoint;
import com.github.ambry.protocol.GetOption;
import com.github.ambry.protocol.NamedBlobState;
import com.github.ambry.rest.RestServiceErrorCode;
import com.github.ambry.rest.RestServiceException;
import com.github.ambry.store.StoreKey;
import com.github.ambry.store.StoreKeyFactory;
import com.github.ambry.utils.SystemTime;
import com.github.ambry.utils.Time;
import com.github.ambry.utils.Utils;
import com.mysql.cj.conf.PropertyKey;
import com.mysql.cj.jdbc.ConnectionImpl;
import com.mysql.cj.jdbc.JdbcConnection;
import com.zaxxer.hikari.HikariDataSource;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * An implementation of {@link NamedBlobDb} that uses an active-active MySQL deployment as the source of truth for
 * named blob mappings.
 *
 * It uses the Hikari library for connection pooling, which is a widely used and performant JDBC connection pool
 * implementation.
 */
public class MySqlNamedBlobDb implements NamedBlobDb {
  private static final Logger logger = LoggerFactory.getLogger(MySqlNamedBlobDb.class);
  private static final int MAX_NUMBER_OF_VERSIONS_IN_DELETE = 1000;
  private static final int VERSION_BASE = 100000;
  private static final int RETIREMENT_READ_TIMEOUT_MS = 5_000;

  private final Time time;
  private static final String MULTI_VERSION_PLACE_HOLDER = "MULTI_VERSION_PLACE_HOLDER";
  // table name
  private static final String NAMED_BLOBS_V2 = "named_blobs_v2";
  // column names
  private static final String ACCOUNT_ID = "account_id";
  private static final String CONTAINER_ID = "container_id";
  private static final String BLOB_NAME = "blob_name";
  private static final String BLOB_ID = "blob_id";
  private static final String BLOB_STATE = "blob_state";
  private static final String VERSION = "version";
  private static final String DELETED_TS = "deleted_ts";
  private static final String MODIFIED_TS = "modified_ts";
  private static final String BLOB_SIZE = "blob_size";
  private static final String DIGEST = "digest";

  // query building blocks
  private static final String CURRENT_TIME = "UTC_TIMESTAMP(6)";
  private static final String STATE_MATCH = String.format("%s = %s", BLOB_STATE, NamedBlobState.READY.ordinal());
  private static final String PK_MATCH = String.format("(%s, %s, %s) = (?, ?, ?)", ACCOUNT_ID, CONTAINER_ID, BLOB_NAME);
  private static final String PK_MATCH_VERSION =
      String.format("(%s, %s, %s, %s) = (?, ?, ?, ?)", ACCOUNT_ID, CONTAINER_ID, BLOB_NAME, VERSION);

  private static final Set<GetOption> includeDeletedOrExpiredOptions = new HashSet<>(
      Arrays.asList(GetOption.Include_All, GetOption.Include_Deleted_Blobs, GetOption.Include_Expired_Blobs));

  /**
   * Select a record that matches a blob name (lookup by primary key).
   */
  private final String getQuery;

  private final String LIST_WITH_PREFIX_SQL;
  private final String LIST_ALL_SQL;

  /**
   * Attempt to insert a new mapping into the database. The 'modified_ts' column in the DB will be auto-populated on
   * the server side
   */
  private static final String INSERT_COLUMNS =
      String.format("INSERT INTO %s (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
          NAMED_BLOBS_V2, ACCOUNT_ID, CONTAINER_ID, BLOB_NAME, BLOB_ID, DELETED_TS, VERSION, BLOB_STATE, BLOB_SIZE, DIGEST);
  private static final String INSERT_QUERY = INSERT_COLUMNS + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
  // Check the database fence in the INSERT itself, including for upserts that skip GET.
  private static final String FENCE_AWARE_INSERT_QUERY = INSERT_COLUMNS + " SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?"
      + " FROM DUAL WHERE NOT EXISTS (SELECT 1 FROM " + NAMED_BLOBS_V2 + " WHERE " + PK_MATCH
      + " AND retirement_fenced = TRUE AND version >= ?)";

  /**
   * Find if there is currently a record present for a blob and acquire an exclusive lock in preparation for a delete.
   * This select call also allows the current blob ID to be retrieved prior to a delete. Notice that the lock will not
   * prevent other transactions from inserting new records for the same blob name. So when deleting the rows, we need to
   * be specific about the version to delete.
   */
  private static final String SELECT_FOR_DELETE_QUERY =
      String.format("SELECT %s, %s, %s, %s, %s FROM %s WHERE %s ORDER BY %s DESC FOR UPDATE", BLOB_ID, VERSION,
          DELETED_TS, CURRENT_TIME, BLOB_STATE, NAMED_BLOBS_V2, PK_MATCH, VERSION);

  /**
   * Soft delete a blob by setting the delete timestamp to the current time for a specific version.
   */
  private static final String SOFT_DELETE_WITH_VERSION_QUERY =
      String.format("UPDATE %s SET %s = ? WHERE %s", NAMED_BLOBS_V2, DELETED_TS, PK_MATCH_VERSION);

  /**
   * A sql template to soft delete multiple versions of a blob name. Multiple versions will be passed in as a
   * comma separated string and replace the MULTI_VERSION_PLACE_HOLDER.
   */
  private static final String SOFT_DELETE_MULTIPLE_VERSIONS_QUERY_TEMPLATE =
      String.format("UPDATE %s SET %s = ? WHERE %s AND %s IN ( " + MULTI_VERSION_PLACE_HOLDER + ")", NAMED_BLOBS_V2,
          DELETED_TS, PK_MATCH, VERSION);
  /**
   * A sql template to hard delete multiple versions of a blob name.Multiple versions will be passed in as a
   * comma separated string and replace the MULTI_VERSION_PLACE_HOLDER.
   */
  private static final String HARD_DELETE_MULTIPLE_VERSIONS_QUERY_TEMPLATE =
      String.format("DELETE FROM %s WHERE %s AND %s IN ( " + MULTI_VERSION_PLACE_HOLDER + ")", NAMED_BLOBS_V2, PK_MATCH,
          VERSION);

  /**
   * Set named blob state to be READY and delete timestamp to null for TtlUpdate case
   */
  private static final String TTL_UPDATE_QUERY =
      String.format("UPDATE %s SET %s, %s = NULL WHERE %s", NAMED_BLOBS_V2, STATE_MATCH, DELETED_TS, PK_MATCH_VERSION);

  private static final String GET_BLOBS_FOR_CONTAINER_TEMPLATE = String.format(
      "SELECT %s, %s, %s, %s, %s, %s, %s, %s " + "FROM %s "
          + "WHERE container_id = ? AND account_id = ? AND blob_name >= ? AND ( deleted_ts IS NULL or deleted_ts > %%s) "
          + "ORDER BY %s ASC, %s %%s " + "LIMIT ?", ACCOUNT_ID, CONTAINER_ID, BLOB_NAME, BLOB_ID, VERSION, BLOB_STATE,
      MODIFIED_TS, DELETED_TS, NAMED_BLOBS_V2, BLOB_NAME, VERSION);
  private static final String GET_BLOBS_FOR_CONTAINER =
      String.format(GET_BLOBS_FOR_CONTAINER_TEMPLATE, "UTC_TIMESTAMP()", "DESC");
  static final String GET_BLOBS_FOR_CONTAINER_PURGE =
      String.format(GET_BLOBS_FOR_CONTAINER_TEMPLATE, "UTC_TIMESTAMP(6)", "ASC");

  private static final String GET_FIRST_BLOB_NAME = String.format(
      "SELECT %s FROM %s WHERE %s = ? AND %s = ? AND %s >= ? ORDER BY %s ASC, %s ASC LIMIT 1", BLOB_NAME,
      NAMED_BLOBS_V2, ACCOUNT_ID, CONTAINER_ID, BLOB_NAME, BLOB_NAME, VERSION);
  private final AccountService accountService;
  private final String localDatacenter;
  private final List<String> remoteDatacenters;
  private final RetryExecutor retryExecutor;
  private final Map<String, TransactionExecutor> transactionExecutors;
  private final MySqlNamedBlobDbConfig config;
  private final Metrics metricsRecoder;
  // Reserve one worst-case encoded request (32 MiB), including while its caller decides whether to retry.
  private final Semaphore retirementSlot = new Semaphore(1);

  MySqlNamedBlobDb(AccountService accountService, MySqlNamedBlobDbConfig config, DataSourceFactory dataSourceFactory,
      String localDatacenter, Metrics metricRecorder, Time time) {
    this.accountService = accountService;
    this.config = config;
    this.getQuery = String.format("SELECT %s, %s, %s, %s%s FROM %s WHERE %s AND %s ORDER BY %s DESC LIMIT 1",
        BLOB_ID, VERSION, DELETED_TS, DIGEST, config.honorRetirementFence ? ", retirement_fenced" : "",
        NAMED_BLOBS_V2, PK_MATCH, STATE_MATCH, VERSION);
    this.LIST_WITH_PREFIX_SQL = getListWithPrefixSQLStatement(config);
    this.LIST_ALL_SQL = getListAllSQLStatement(config);
    this.localDatacenter = localDatacenter;
    this.retryExecutor = new RetryExecutor(null);
    this.metricsRecoder = metricRecorder;
    this.transactionExecutors = MySqlUtils.getDbEndpointsPerDC(config.dbInfo)
        .values()
        .stream()
        .flatMap(List::stream)
        .filter(DbEndpoint::isWriteable)
        .collect(Collectors.toMap(DbEndpoint::getDatacenter,
            dbEndpoint -> new TransactionExecutor(dbEndpoint.getDatacenter(),
                dataSourceFactory.getDataSource(dbEndpoint),
                localDatacenter.equals(dbEndpoint.getDatacenter()) ? config.localPoolSize : config.remotePoolSize,
                config.maxPendingTransactionsPerDatacenter, metricRecorder)));
    this.remoteDatacenters = MySqlUtils.getRemoteDcFromDbInfo(config.dbInfo, localDatacenter);
    this.time = time;
  }

  MySqlNamedBlobDb(AccountService accountService, MySqlNamedBlobDbConfig config, DataSourceFactory dataSourceFactory,
      String localDatacenter, Metrics metricRecorder) {
    this(accountService, config, dataSourceFactory, localDatacenter, metricRecorder, SystemTime.getInstance());
  }

  private String getListWithPrefixSQLStatement(MySqlNamedBlobDbConfig config) {
    switch (config.listNamedBlobsSQLOption) {
      case 2:
        /**
         * List named-blobs query, given a prefix.
         * The first query selects all versions of blobs with a given prefix that are not deleted, from a given account and container.
         * The second query selects the most recent version of blobs with a given prefix, from a given account and container.
         * Finally, we join and select a version for each blob, that is ready to serve.
         * This can be the most recent version if it is not deleted, or nothing.
         */
        // @formatter:off
        return String.format(""
            + " WITH "
            + "  BlobsAllVersion AS ( "
            + "   SELECT blob_name, blob_id, version, deleted_ts, blob_size, modified_ts "
            + "   FROM named_blobs_v2 "
            + "   WHERE account_id = ? " // 1
            + "     AND container_id = ? " // 2
            + "     AND %1$s " // blob_state = x
            + "     AND blob_name LIKE ? " // 3
            + "     AND blob_name >= ? " // 4
            + "     AND (deleted_ts IS NULL OR deleted_ts > %2$s) "
            + (config.honorRetirementFence ? " AND retirement_fenced = FALSE " : "")
            + " ), "
            + " BlobsMaxVersion AS ( "
            + "   SELECT blob_name, MAX(version) as version "
            + "   FROM named_blobs_v2 "
            + "   WHERE account_id = ? " // 5
            + "     AND container_id = ? " // 6
            + "     AND %1$s " // blob_state = x
            + "     AND blob_name LIKE ? " // 7
            + "     AND blob_name >= ? " // 8
            + "   GROUP BY blob_name "
            + " ) "
            + " SELECT BlobsAllVersion.* "
            + " FROM BlobsAllVersion "
            + " INNER JOIN BlobsMaxVersion "
            + " ON (BlobsAllVersion.blob_name = BlobsMaxVersion.blob_name "
            + "   AND BlobsAllVersion.version = BlobsMaxVersion.version) "
            + " ORDER BY BlobsAllVersion.blob_name "
            + " LIMIT ?", STATE_MATCH, CURRENT_TIME); // 9
        // @formatter:on
      case 3:
      case 4:
        // MAX includes every READY version; only the winning row is tested for expiry or retirement.
        // The correlated lookup allows LIMIT to stop the PK scan without materializing the entire prefix range.
        // @formatter:off
        return String.format(""
            + "SELECT candidate.blob_name, candidate.blob_id, candidate.version, candidate.deleted_ts, candidate.blob_size, candidate.modified_ts "
            + "FROM named_blobs_v2 candidate "
            + "WHERE candidate.account_id = ? "
            + "    AND candidate.container_id = ? "
            + "    AND candidate.%1$s"
            + "    AND candidate.blob_name LIKE ? "
            + "    AND candidate.blob_name >= ? "
            + "    AND (candidate.deleted_ts IS NULL OR candidate.deleted_ts > %2$s) "
            + (config.honorRetirementFence ? " AND candidate.retirement_fenced = FALSE " : "")
            + "    AND candidate.version = ( "
            + "        SELECT MAX(latest.version) "
            + "        FROM named_blobs_v2 latest "
            + "        WHERE latest.account_id = ? "
            + "            AND latest.container_id = ? "
            + "            AND latest.blob_name = candidate.blob_name "
            + "            AND latest.%1$s"
            + "    ) "
            + (config.listNamedBlobsSQLOption == 4 || config.honorRetirementFence ? "ORDER BY candidate.blob_name " : "")
            + "LIMIT ?", STATE_MATCH, CURRENT_TIME);
        // @formatter:on
      default:
        throw new IllegalArgumentException("Invalid listNamedBlobsSQLOption: " + config.listNamedBlobsSQLOption);
    }
  }

  /**
   * Build the no-prefix LIST SQL. Selected by the same {@link MySqlNamedBlobDbConfig#listNamedBlobsSQLOption}
   * knob as {@link #getListWithPrefixSQLStatement}. Options 2 and 3 share the legacy INNER-JOIN + MAX-grouped
   * subquery shape; option 4 uses a correlated-subquery shape that early-terminates at LIMIT (it mirrors
   * LIST_WITH_PREFIX_SQL option 3's shape, minus the prefix predicate, while keeping option-4's
   * hide-latest-deleted semantic).
   *
   * S3-handler change in linkedin/ambry#3260's follow-up normalizes empty-string prefix to null at the API
   * layer, so any empty-prefix S3 LIST now arrives here. Two shapes were rejected for this no-prefix path:
   * option 4's LIST_WITH_PREFIX_SQL with {@code blob_name LIKE '%'} (full-container scan), and the
   * window-function variant ({@code MAX(version) OVER (PARTITION BY blob_name)}) which materializes the whole
   * container's derived table before LIMIT and timed out on large containers (HTTP 500).
   */
  private String getListAllSQLStatement(MySqlNamedBlobDbConfig config) {
    switch (config.listNamedBlobsSQLOption) {
      case 2:
      case 3:
        /**
         * Legacy no-prefix LIST.
         * INNER JOIN against a MAX(version) GROUP BY subquery. Preserves the pre-option-4 behavior:
         * the deleted_ts filter lives in the inner subquery, so a soft-deleted latest version is
         * filtered out before MAX is computed — meaning the second-latest non-deleted version surfaces
         * as the apparent "latest" for that blob. This semantic differs from LIST_WITH_PREFIX_SQL
         * options 2/3/4 (which hide the blob entirely when its latest version is deleted), but is
         * preserved here to avoid changing default behavior for fabrics still on option 2 or 3.
         */
        // @formatter:off
        return String.format(""
            + "SELECT t1.blob_name, t1.blob_id, t1.version, t1.deleted_ts, t1.blob_size, t1.modified_ts "
            + "FROM named_blobs_v2 t1 "
            + "INNER JOIN "
            + "(SELECT account_id, container_id, blob_name, max(version) as version "
            + "FROM named_blobs_v2 "
            + "WHERE (account_id, container_id) = (?, ?) AND %1$s "
            // A fenced version must participate in MAX even after its timestamp elapses, or an older row can win.
            + "  AND (deleted_ts IS NULL OR deleted_ts>%2$S"
            + (config.honorRetirementFence ? " OR retirement_fenced = TRUE" : "")
            + ") "
            + "        GROUP BY account_id, container_id, blob_name) t2 "
            + "ON (t1.account_id,t1.container_id,t1.blob_name,t1.version) = (t2.account_id,t2.container_id,t2.blob_name,t2.version) "
            + "WHERE "
            + (config.honorRetirementFence ? "t1.retirement_fenced = FALSE AND " : "")
            + "  CASE "
            + "     WHEN ? IS NOT NULL THEN t1.blob_name >= ? "
            + "     ELSE 1 "
            + "   END "
            + "ORDER BY t1.blob_name ASC LIMIT ?", STATE_MATCH, CURRENT_TIME);
        // @formatter:on
      case 4:
        /**
         * No-prefix LIST, correlated-subquery variant (mirrors LIST_WITH_PREFIX_SQL option 3's shape,
         * minus the prefix predicate). The outer scans candidate rows in PRIMARY KEY (blob_name) order and
         * keeps only the row whose version equals the per-name MAX(version). The deleted_ts predicate sits
         * on the OUTER candidate, so a soft-deleted latest version hides the blob entirely — no older
         * non-deleted version can substitute (its version != MAX) — matching LIST_WITH_PREFIX_SQL option 4
         * semantics. Operators flipping from option 3 to option 4 inherit the consistent hide-latest-deleted
         * semantic for the no-prefix path too.
         *
         * Unlike the window-function shape, this plan does NOT materialize the whole container. With the PK
         * already ordered by blob_name, "ORDER BY blob_name LIMIT N" early-terminates after N matches instead
         * of computing MAX(version) OVER the entire partition. That is what keeps an empty-prefix LIST on a
         * large container bounded (first-page cost ~ O(N + skipped deleted-latest names)) rather than
         * O(container) — the prior window variant materialized the full derived table before LIMIT and timed
         * out on large containers (Communications link failure -> HTTP 500).
         */
        // @formatter:off
        return String.format(""
            + "SELECT candidate.blob_name, candidate.blob_id, candidate.version, candidate.deleted_ts, candidate.blob_size, candidate.modified_ts "
            + "FROM named_blobs_v2 candidate "
            + "WHERE candidate.account_id = ? " // 1
            + "    AND candidate.container_id = ? " // 2
            + "    AND candidate.%1$s " // blob_state = x
            + "    AND ( ? IS NULL OR candidate.blob_name >= ? ) " // 3, 4 (pageToken twice)
            + "    AND (candidate.deleted_ts IS NULL OR candidate.deleted_ts > %2$s) "
            + (config.honorRetirementFence ? " AND candidate.retirement_fenced = FALSE " : "")
            + "    AND candidate.version = ( "
            + "        SELECT MAX(latest.version) "
            + "        FROM named_blobs_v2 latest "
            + "        WHERE latest.account_id = ? " // 5
            + "            AND latest.container_id = ? " // 6
            + "            AND latest.blob_name = candidate.blob_name "
            + "            AND latest.%1$s ) "
            + "ORDER BY candidate.blob_name "
            + "LIMIT ?", STATE_MATCH, CURRENT_TIME); // 7
        // @formatter:on
      default:
        throw new IllegalArgumentException("Invalid listNamedBlobsSQLOption: " + config.listNamedBlobsSQLOption);
    }
  }

  @Override
  public void close() throws IOException {
    this.transactionExecutors.values().forEach(TransactionExecutor::close);
  }

  @Override
  public CompletableFuture<NamedBlobRecord> get(String accountName, String containerName, String blobName,
      GetOption option, boolean localGet) {
    TransactionStateTracker transactionStateTracker = null;
    if (!localGet) {
      transactionStateTracker = new GetTransactionStateTracker(remoteDatacenters, localDatacenter);
    }
    return executeTransactionAsync(accountName, containerName, true, (accountId, containerId, connection) -> {
      long startTime = this.time.milliseconds();
      NamedBlobRecord record =
          run_get_v2(accountName, containerName, blobName, option, accountId, containerId, connection);
      metricsRecoder.namedBlobGetTimeInMs.update(this.time.milliseconds() - startTime);
      return record;
    }, transactionStateTracker, this.metricsRecoder.namedBlobDBGetErrorCount);
  }

  @Override
  public CompletableFuture<Page<NamedBlobRecord>> list(String accountName, String containerName, String blobNamePrefix,
      String pageToken, Integer maxKeys) {
    return executeTransactionAsync(accountName, containerName, true, (accountId, containerId, connection) -> {
      long startTime = this.time.milliseconds();
      Page<NamedBlobRecord> recordPage =
          run_list_v2(accountName, containerName, blobNamePrefix, pageToken, accountId, containerId, connection,
              maxKeys);
      metricsRecoder.namedBlobListTimeInMs.update(this.time.milliseconds() - startTime);
      return recordPage;
    }, null, this.metricsRecoder.namedBlobDBListErrorCount);
  }

  @Override
  public CompletableFuture<PutResult> put(NamedBlobRecord record, NamedBlobState state, Boolean isUpsert) {
    return executeTransactionAsync(record.getAccountName(), record.getContainerName(), true,
        (accountId, containerId, connection) -> {
          long startTime = this.time.milliseconds();
          // Do upsert when it's using new table and 'x-ambry-named-upsert' header is not set to false (default is true)
          logger.trace("NamedBlobPutInfo: accountId='{}', containerId='{}', blobName='{}', isUpsert='{}'", accountId,
              containerId, record.getBlobName(), isUpsert);
          if (config.honorRetirementFence) {
            requireFenceAwarePutSession(connection);
          }
          if (!isUpsert) {
            NamedBlobRecord recordCurrent = null;
            try {
              recordCurrent =
                  run_get_v2(record.getAccountName(), record.getContainerName(), record.getBlobName(), GetOption.None,
                      accountId, containerId, connection);
            } catch (RestServiceException e) {
              logger.trace(
                  "Skip exception in pulling data from db: accountId='{}', containerId='{}', blobName='{}': {}",
                  accountId, containerId, record.getBlobName(), e);
            }
            if (recordCurrent != null) {
              logger.error(
                  "PUT conflict: Named blob {} already exist, the existing blob id is {}, the new blob id is {}",
                  record.getBlobName(), recordCurrent.getBlobId(), record.getBlobId());
              throw buildException("PUT: Blob still alive", RestServiceErrorCode.Conflict, record.getAccountName(),
                  record.getContainerName(), record.getBlobName());
            }
          }
          PutResult putResult = run_put_v2(record, state, accountId, containerId, connection, isUpsert);
          metricsRecoder.namedBlobPutTimeInMs.update(this.time.milliseconds() - startTime);
          return putResult;
        }, null, this.metricsRecoder.namedBlobDBInsertErrorCount);
  }

  @Override
  public CompletableFuture<PutResult> updateBlobTtlAndStateToReady(NamedBlobRecord record) {
    return executeTransactionAsync(record.getAccountName(), record.getContainerName(), true,
        (accountId, containerId, connection) -> {
          long startTime = this.time.milliseconds();
          logger.trace("Updating ttl and status to READY for Named Blob: {}", record);
          PutResult result = apply_ttl_update(record, accountId, containerId, connection);
          metricsRecoder.namedTtlupdateTimeInMs.update(this.time.milliseconds() - startTime);
          return result;
        }, null, this.metricsRecoder.namedBlobDBUpdateErrorCount);
  }

  /**
   * Admit and prepare one exact intent. The supplier must defer fetching descriptors until invoked. This blocks,
   * as do the returned handle's methods; callers must run it off the event loop and close the handle on all paths.
   */
  Retirement prepareRetirement(String accountName, String containerName, String blobName,
      Supplier<Map<Long, NamedBlobManifestStore.PendingVersion>> pendingVersions) throws RestServiceException,
      SQLException {
    if (config.enableHardDelete) {
      throw new UnsupportedOperationException("Manifest retirement requires named soft delete");
    }
    Account account = accountService.getAccountByName(accountName);
    if (account == null) {
      throw new RestServiceException("Account not found: " + accountName, RestServiceErrorCode.NotFound);
    }
    Container container = account.getContainerByName(containerName);
    if (container == null) {
      throw new RestServiceException("Container not found: " + containerName, RestServiceErrorCode.NotFound);
    }
    return prepareRetirement(container, blobName, writer -> pendingVersions.get());
  }

  @FunctionalInterface
  private interface RetirementInput<E extends Exception> {
    Map<Long, NamedBlobManifestStore.PendingVersion> load(TransactionExecutor writer) throws E;
  }

  private <E extends Exception> Retirement prepareRetirement(Container container, String blobName,
      RetirementInput<E> input) throws RestServiceException, SQLException, E {
    TransactionExecutor writer = transactionExecutors.get(localDatacenter);
    if (writer == null || writer.executor.isShutdown()) {
      throw new RestServiceException("Named retirement writer is unavailable", RestServiceErrorCode.ServiceUnavailable);
    }
    if (!retirementSlot.tryAcquire()) {
      metricsRecoder.retirementWriterBusyCount.inc();
      throw new RestServiceException("Named retirement already in progress", RestServiceErrorCode.ServiceUnavailable);
    }
    boolean prepared = false;
    try {
      Map<Long, NamedBlobManifestStore.PendingVersion> pending = input.load(writer);
      Retirement retirement;
      try {
        retirement = new Retirement(writer,
            NamedBlobManifestStore.prepare(container.getParentAccountId(), container.getId(), blobName, pending));
      } catch (SQLDataException invalidDescriptors) {
        // Only preparation's own validation failures are conflicts; loader and JDBC failures are not.
        throw new RestServiceException("Named blob descriptors cannot be retired", invalidDescriptors,
            RestServiceErrorCode.Conflict);
      }
      prepared = true;
      return retirement;
    } finally {
      if (!prepared) {
        retirementSlot.release();
      }
    }
  }

  private void requireRetirementEnabled() throws RestServiceException {
    if (!config.honorRetirementFence || config.enableHardDelete) {
      throw new RestServiceException("Named retirement requires fence-aware soft delete",
          RestServiceErrorCode.ServiceUnavailable);
    }
  }

  @Override
  public void validateRetirementWriter() throws Exception {
    requireRetirementEnabled();
    TransactionExecutor writer = transactionExecutors.get(localDatacenter);
    if (writer == null || writer.executor.isShutdown()) {
      throw new IllegalStateException("Named retirement writer is unavailable");
    }
    writer.runRetirementTransaction(connection -> null);
  }

  @Override
  public void retire(Container container, String blobName, StoreKeyFactory keyFactory, RetirementLoader loader)
      throws Exception {
    requireRetirementEnabled();
    short accountId = container.getParentAccountId();
    short containerId = container.getId();
    try (Retirement retirement = prepareRetirement(container, blobName, writer -> {
      Map<Long, BlobId> roots = writer.runRetirementTransaction(
          connection -> NamedBlobManifestStore.selectRoots(connection, accountId, containerId, blobName, keyFactory));
      if (roots.isEmpty()) {
        throw new RestServiceException("Named blob does not have a live version", RestServiceErrorCode.NotFound);
      }
      Map<Long, NamedBlobManifestStore.PendingVersion> pending = new LinkedHashMap<>();
      int remaining = NamedBlobManifestStore.MAX_CHILDREN;
      for (Map.Entry<Long, BlobId> entry : roots.entrySet()) {
        if (remaining == 0) {
          metricsRecoder.retirementChildBudgetExhaustedCount.inc();
          throw new RestServiceException("Named retirement exceeds its child limit", RestServiceErrorCode.Conflict);
        }
        List<? extends StoreKey> children = loader.load(entry.getValue(), remaining);
        if (children == null || children.isEmpty() || children.size() > remaining) {
          throw new RestServiceException("Invalid child list for named retirement", RestServiceErrorCode.Conflict);
        }
        remaining -= children.size();
        pending.put(entry.getKey(),
            new NamedBlobManifestStore.PendingVersion(entry.getValue(), children.size(), children.iterator()));
      }
      return pending;
    })) {
      try {
        retirement.publish();
      } catch (RolledBackRetirementConflict refusal) {
        throw new RestServiceException("Named blob history changed before retirement", refusal,
            RestServiceErrorCode.Conflict);
      } catch (Exception publishFailure) {
        // Never rediscover the name after a failed publish: it could already point to a replacement.
        try {
          if (retirement.isPublished()) {
            metricsRecoder.retirementReceiptRecoveredCount.inc();
            return;
          }
        } catch (Exception confirmationFailure) {
          if (publishFailure != confirmationFailure) {
            publishFailure.addSuppressed(confirmationFailure);
          }
        }
        metricsRecoder.retirementUnconfirmedCount.inc();
        throw new RestServiceException("Named retirement was not confirmed", publishFailure,
            RestServiceErrorCode.ServiceUnavailable);
      }
    } catch (RolledBackRetirementConflict unsupported) {
      throw new RestServiceException("Named blob history cannot be retired", unsupported, RestServiceErrorCode.Conflict);
    }
  }

  private static final class RolledBackRetirementConflict extends SQLDataException {
    RolledBackRetirementConflict(NamedBlobManifestStore.RetirementConflict cause) {
      super(cause.getMessage(), cause);
    }
  }

  /** Owns the admission slot and the encoded bytes until close. Never queues a payload. */
  final class Retirement implements AutoCloseable {
    private final TransactionExecutor writer;
    private NamedBlobManifestStore.PreparedRetirement prepared;

    private Retirement(TransactionExecutor writer, NamedBlobManifestStore.PreparedRetirement prepared) {
      this.writer = writer;
      this.prepared = prepared;
    }

    synchronized void publish() throws Exception {
      run(connection -> {
        NamedBlobManifestStore.retire(connection, prepared);
        return null;
      });
    }

    /** A negative result means "not observed"; only a positive exact receipt confirms publication. */
    synchronized boolean isPublished() throws Exception {
      return run(connection -> NamedBlobManifestStore.matchesReceipt(connection, prepared));
    }

    private <T> T run(TransactionGeneric<T> transaction) throws Exception {
      if (prepared == null) {
        throw new IllegalStateException("Named retirement is closed");
      }
      if (writer.executor.isShutdown()) {
        throw new RestServiceException("Named retirement writer is unavailable", RestServiceErrorCode.ServiceUnavailable);
      }
      try {
        return writer.runRetirementTransaction(transaction);
      } catch (Exception | Error e) {
        writer.recordConnectionFailure(e, true);
        if (e instanceof SQLException) {
          metricsRecoder.namedBlobDBDeleteErrorCount.inc();
        }
        throw e;
      }
    }

    @Override
    public synchronized void close() {
      if (prepared != null) {
        prepared = null;
        retirementSlot.release();
      }
    }
  }

  @Override
  public CompletableFuture<DeleteResult> delete(String accountName, String containerName, String blobName) {
    return executeTransactionAsync(accountName, containerName, false, (accountId, containerId, connection) -> {
      long startTime = this.time.milliseconds();
      DeleteResult deleteResult =
          run_delete_v2(accountName, containerName, blobName, accountId, containerId, connection);
      metricsRecoder.namedBlobDeleteTimeInMs.update(this.time.milliseconds() - startTime);
      return deleteResult;
    }, null, this.metricsRecoder.namedBlobDBDeleteErrorCount);
  }

  @Override
  public CompletableFuture<StaleBlobsWithLatestBlobName> pullStaleBlobs(Container container, String blobName) {
    return pullStaleBlobs(container, blobName, config.queryStaleDataMaxResults);
  }

  @Override
  public CompletableFuture<StaleBlobsWithLatestBlobName> pullStaleBlobs(Container container, String blobName,
      int maxResults) {
    return pullStaleBlobs(container, blobName, maxResults, false);
  }

  @Override
  public CompletableFuture<StaleBlobsWithLatestBlobName> pullStaleBlobs(Container container, String blobName,
      int maxResults, boolean purgeAllVersions) {
    if (maxResults < 0) {
      throw new IllegalArgumentException("maxResults must not be negative");
    }
    int pageSize = maxResults == 0 ? config.queryStaleDataMaxResults : maxResults;
    TransactionStateTracker transactionStateTracker =
        new GetTransactionStateTracker(remoteDatacenters, localDatacenter);
    return executeGenericTransactionAsync(true, (connection) -> {
      long startTime = this.time.milliseconds();
      StaleBlobsWithLatestBlobName staleBlobsWithLatestBlobName = null;
      List<StaleNamedBlob> potentialStaleNamedBlobResults =
          getAllBlobsForContainer(connection, container, blobName, pageSize, purgeAllVersions);
      int resultSize = potentialStaleNamedBlobResults.size();
      if (resultSize == 0) {
        return new StaleBlobsWithLatestBlobName(potentialStaleNamedBlobResults, null);
      }

      Container.ContainerStatus status = container.getStatus();
      if (!purgeAllVersions && status == Container.ContainerStatus.ACTIVE) {
        staleBlobsWithLatestBlobName =
            getStaleBlobsForActiveContainer(potentialStaleNamedBlobResults, config.staleDataRetentionDays,
                config.staleDataRetentionVersions, config.staleReadyDataRetentionDays);
      } else {
        staleBlobsWithLatestBlobName = new StaleBlobsWithLatestBlobName(potentialStaleNamedBlobResults,
            potentialStaleNamedBlobResults.get(potentialStaleNamedBlobResults.size() - 1).getBlobName());
      }
      if (resultSize < pageSize) {
        staleBlobsWithLatestBlobName  = new StaleBlobsWithLatestBlobName(staleBlobsWithLatestBlobName.getStaleBlobs(), null);
      }

      metricsRecoder.namedBlobPullStaleTimeInMs.update(this.time.milliseconds() - startTime);
      return staleBlobsWithLatestBlobName;
    }, transactionStateTracker);
  }

  @Override
  public CompletableFuture<String> getFirstBlobName(Container container, String blobNameFrom) {
    TransactionStateTracker transactionStateTracker =
        new GetTransactionStateTracker(remoteDatacenters, localDatacenter);
    return executeGenericTransactionAsync(true, (connection) -> {
      try (PreparedStatement statement = connection.prepareStatement(GET_FIRST_BLOB_NAME)) {
        statement.setInt(1, container.getParentAccountId());
        statement.setInt(2, container.getId());
        statement.setString(3, blobNameFrom);
        try (ResultSet resultSet = statement.executeQuery()) {
          if (resultSet.next()) {
            return resultSet.getString(1);
          }
          return null;
        }
      }
    }, transactionStateTracker);
  }

  @Override
  public CompletableFuture<Integer> cleanupStaleData(List<StaleNamedBlob> staleRecords) {
    return executeGenericTransactionAsync(true, (connection) -> {
      long startTime = this.time.milliseconds();
      batchSoftDelete(staleRecords, connection);
      //TODO IN LATER PR: local hard delete
      metricsRecoder.namedBlobCleanupTimeInMs.update(this.time.milliseconds() - startTime);
      return staleRecords.size();
    }, null);
  }

  /**
   * Run a transaction on a thread pool and handle common logic surrounding looking up account metadata and error
   * handling. Eventually this will handle retries.
   * @param <T> the return type of the {@link Transaction}.
   * @param accountName the account name for the transaction.
   * @param containerName the container name for the transaction.
   * @param autoCommit true if each statement execution should be its own transaction. If set to false, this helper will
   *                   handle calling commit/rollback.
   * @param transaction the {@link Transaction} to run. This can either be a read only query or include DML.
   * @param transactionStateTracker the {@link TransactionStateTracker} to describe the retry strategy.
   * @return a {@link CompletableFuture} that will eventually contain the result of the transaction or an exception.
   */
  private <T> CompletableFuture<T> executeTransactionAsync(String accountName, String containerName, boolean autoCommit,
      Transaction<T> transaction, TransactionStateTracker transactionStateTracker, Counter dbErrorCounter) {
    CompletableFuture<T> future = new CompletableFuture<>();
    // Look up account and container IDs. This is common logic needed for all types of transactions.
    Account account = accountService.getAccountByName(accountName);
    if (account == null) {
      future.completeExceptionally(
          new RestServiceException("Account not found: " + accountName, RestServiceErrorCode.NotFound));
      return future;
    }
    Container container = account.getContainerByName(containerName);
    if (container == null) {
      future.completeExceptionally(
          new RestServiceException("Container not found: " + containerName, RestServiceErrorCode.NotFound));
      return future;
    }

    Callback<T> finalCallback = (result, exception) -> {
      if (exception != null) {
        if (exception instanceof SQLException) {
          dbErrorCounter.inc();
        }
        future.completeExceptionally(exception);
      } else {
        future.complete(result);
      }
    };
    // TODO consider introducing CompletableFuture support in RetryExecutor so that we can use only futures, no callback
    if (transactionStateTracker != null) {
      retryExecutor.runWithRetries(RetryPolicies.fixedBackoffPolicy(transactionExecutors.size(), 0), callback -> {
        String datacenter = transactionStateTracker.getNextDatacenter();
        transactionExecutors.get(datacenter).executeTransaction(container, autoCommit, transaction, callback);
      }, transactionStateTracker::processFailure, finalCallback);
    } else {
      transactionExecutors.get(localDatacenter).executeTransaction(container, autoCommit, transaction, finalCallback);
    }
    return future;
  }

  private <T> CompletableFuture<T> executeGenericTransactionAsync(boolean autoCommit, TransactionGeneric<T> transaction,
      TransactionStateTracker transactionStateTracker) {
    CompletableFuture<T> future = new CompletableFuture<>();

    Callback<T> finalCallback = (result, exception) -> {
      if (exception != null) {
        future.completeExceptionally(exception);
      } else {
        future.complete(result);
      }
    };

    if (transactionStateTracker != null) {
      retryExecutor.runWithRetries(RetryPolicies.fixedBackoffPolicy(transactionExecutors.size(), 0), callback -> {
        String datacenter = transactionStateTracker.getNextDatacenter();
        transactionExecutors.get(datacenter).executeTransactionGeneric(autoCommit, transaction, callback);
      }, transactionStateTracker::processFailure, finalCallback);
    } else {
      transactionExecutors.get(localDatacenter).executeTransactionGeneric(autoCommit, transaction, finalCallback);
    }
    return future;
  }

  /**
   * Execute transactions for a single datacenter on a bounded thread pool.
   *
   * <p>The pool uses a fixed number of worker threads (sized by {@code MySqlNamedBlobDbConfig.localPoolSize} /
   * {@code remotePoolSize}) and a bounded {@link LinkedBlockingQueue} sized by
   * {@code MySqlNamedBlobDbConfig.maxPendingTransactionsPerDatacenter}. When the queue is full, additional
   * submissions are rejected via {@link ThreadPoolExecutor.AbortPolicy} and the rejection is reported back to
   * the caller as a {@link RestServiceErrorCode#ServiceUnavailable} so the request fails fast instead of pinning
   * Netty channel and request context in an unbounded queue.
   */
  private static class TransactionExecutor implements Closeable {
    private final String datacenter;
    private final DataSource dataSource;
    private final ThreadPoolExecutor executor;
    private final Metrics metrics;
    private final String queueSizeMetricName;
    private final String activeCountMetricName;
    private final String rejectedCountMetricName;
    private final String enqueueWaitTimeMetricName;
    private final String connectionFailureCountMetricName;
    private final Counter rejectedCount;
    private final Counter connectionFailureCount;
    private final Histogram enqueueWaitTimeInMs;
    private final int maxPendingTransactions;

    TransactionExecutor(String datacenter, DataSource dataSource, int numThreads, int maxPendingTransactions,
        Metrics metrics) {
      this.datacenter = datacenter;
      this.dataSource = dataSource;
      this.metrics = metrics;
      this.maxPendingTransactions = maxPendingTransactions;
      this.executor = new ThreadPoolExecutor(numThreads, numThreads, 0L, TimeUnit.MILLISECONDS,
          new LinkedBlockingQueue<>(maxPendingTransactions),
          new Utils.SchedulerThreadFactory("Thread-" + datacenter, false), new ThreadPoolExecutor.AbortPolicy());

      MetricRegistry registry = metrics.getMetricRegistry();
      String prefix = metrics.getPrefix();
      this.queueSizeMetricName =
          MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "TransactionExecutorQueueSize." + datacenter);
      this.activeCountMetricName =
          MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "TransactionExecutorActiveCount." + datacenter);
      this.rejectedCountMetricName =
          MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobTransactionRejectedCount." + datacenter);
      this.enqueueWaitTimeMetricName =
          MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobEnqueueWaitTimeInMs." + datacenter);
      this.connectionFailureCountMetricName =
          MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBConnectionFailureCount." + datacenter);
      // remove() before register() guards against duplicate-key errors when a previous instance
      // (e.g. a test) registered the same metric name and was not closed.
      registry.remove(queueSizeMetricName);
      registry.remove(activeCountMetricName);
      registry.remove(rejectedCountMetricName);
      registry.remove(enqueueWaitTimeMetricName);
      registry.remove(connectionFailureCountMetricName);
      registry.register(queueSizeMetricName, (Gauge<Integer>) () -> executor.getQueue().size());
      registry.register(activeCountMetricName, (Gauge<Integer>) () -> executor.getActiveCount());
      this.rejectedCount = registry.counter(rejectedCountMetricName);
      this.enqueueWaitTimeInMs = registry.histogram(enqueueWaitTimeMetricName);
      this.connectionFailureCount = registry.counter(connectionFailureCountMetricName);
    }

    /**
     * Whether the given throwable represents a JDBC connection failure (vs. any other SQL error).
     *
     * <p>Positive signals include:
     * <ol>
     *   <li>{@link SQLNonTransientConnectionException} — JDBC's non-transient connection-failure
     *       subclass; MySQL {@code CommunicationsException} extends this.</li>
     *   <li>{@link SQLTransientConnectionException} — JDBC's transient connection-failure subclass;
     *       HikariCP wraps pool-acquisition timeouts as this.</li>
     *   <li>{@link SQLException#getSQLState()} starting with {@code "08"} — ISO/SQL "Connection
     *       exception" class (08001/08003/08004/08006/08007/08S01).</li>
     * </ol>
     *
     * <p>The walk includes causes, chained SQL exceptions and suppressed cleanup failures.
     * For retirement only, also recognize socket failures wrapped in a generic SQLException.
     * SQLSTATE "40*" (transaction rollback), "57*" (operator intervention), and other
     * adjacent classes are intentionally NOT counted — those are not connection failures.
     */
    private static boolean isConnectionFailure(Throwable t, boolean retirement) {
      if (t == null) {
        return false;
      }
      Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
      Deque<Throwable> stack = new ArrayDeque<>();
      stack.push(t);
      while (!stack.isEmpty()) {
        Throwable cur = stack.pop();
        if (!seen.add(cur)) {
          continue;
        }
        if (cur instanceof SQLNonTransientConnectionException || cur instanceof SQLTransientConnectionException
            || (retirement && (cur instanceof SocketTimeoutException || cur instanceof SocketException
            || cur instanceof EOFException))) {
          return true;
        }
        if (cur instanceof SQLException) {
          String state = ((SQLException) cur).getSQLState();
          if (state != null && state.startsWith("08")) {
            return true;
          }
          SQLException next = ((SQLException) cur).getNextException();
          if (next != null) {
            stack.push(next);
          }
        }
        Throwable cause = cur.getCause();
        if (cause != null) {
          stack.push(cause);
        }
        Collections.addAll(stack, cur.getSuppressed());
      }
      return false;
    }

    <T> void executeTransaction(Container container, boolean autoCommit, Transaction<T> transaction,
        Callback<T> callback) {
      executeTransactionGeneric(autoCommit,
          connection -> transaction.run(container.getParentAccountId(), container.getId(), connection), callback);
    }

    private void recordConnectionFailure(Throwable failure, boolean retirement) {
      if (isConnectionFailure(failure, retirement)) {
        (retirement ? metrics.retirementConnectionFailureCount : connectionFailureCount).inc();
      }
    }

    <T> void executeTransactionGeneric(boolean autoCommit, TransactionGeneric<T> transaction, Callback<T> callback) {
      final long enqueueTimeMs = System.currentTimeMillis();
      try {
        executor.submit(() -> {
          enqueueWaitTimeInMs.update(System.currentTimeMillis() - enqueueTimeMs);
          T result;
          try {
            result = runTransaction(autoCommit ? TransactionMode.AUTOCOMMIT : TransactionMode.EXPLICIT, transaction);
          } catch (Exception | Error e) {
            recordConnectionFailure(e, false);
            callback.onCompletion(null, e instanceof Exception ? (Exception) e : new IllegalStateException(e));
            return;
          }
          callback.onCompletion(result, null);
        });
      } catch (RejectedExecutionException e) {
        rejectTransaction(callback, e);
      }
    }

    private enum TransactionMode {
      AUTOCOMMIT, EXPLICIT, RETIREMENT
    }

    private <T> T runRetirementTransaction(TransactionGeneric<T> transaction) throws Exception {
      return runTransaction(TransactionMode.RETIREMENT, transaction);
    }

    private <T> T runTransaction(TransactionMode mode, TransactionGeneric<T> transaction) throws Exception {
      boolean autoCommit = mode == TransactionMode.AUTOCOMMIT;
      boolean retirement = mode == TransactionMode.RETIREMENT;
      Connection connection = dataSource.getConnection();
      int timeoutToRestore = -1;
      if (retirement) {
        try {
          JdbcConnection driver = requireFixedRetirementSession(connection);
          int originalTimeout = connection.getNetworkTimeout();
          if (originalTimeout == 0 || originalTimeout > RETIREMENT_READ_TIMEOUT_MS) {
            connection.setNetworkTimeout(Runnable::run, RETIREMENT_READ_TIMEOUT_MS);
            timeoutToRestore = originalTimeout;
          }
          requireIdleRetirementSession(connection, driver);
        } catch (Exception | Error failure) {
          // This connection may contain someone else's transaction. Do not reset autocommit.
          discardConnection(connection, failure);
          throw failure;
        }
      }
      final T result;
      try {
        if (!autoCommit) {
          connection.setAutoCommit(false);
        }
        if (retirement) {
          try (Statement check = connection.createStatement();
              ResultSet settings = check.executeQuery("SELECT @@session.autocommit")) {
            if (!settings.next() || settings.getBoolean(1)) {
              throw new SQLException("Named retirement could not disable autocommit");
            }
          }
          // A per-transaction override is not visible in @@session.transaction_isolation.
          try (Statement statement = connection.createStatement()) {
            statement.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
          }
        }
        result = transaction.run(connection);
        if (!autoCommit) {
          connection.commit();
        }
      } catch (RejectedPutSession failure) {
        // Never reset or recycle an unknown transaction. Closing normally may return its snapshot to a reader.
        discardConnection(connection, failure);
        throw failure;
      } catch (Exception | Error failure) {
        if (retirement && isConnectionFailure(failure, true)) {
          discardConnection(connection, failure);
          throw failure;
        }
        if (!autoCommit) {
          try {
            connection.rollback();
          } catch (Exception | Error rollbackFailure) {
            // Returning an unresolved transaction to the pool could commit it when autocommit is restored.
            discardConnection(connection, rollbackFailure);
            if (failure != rollbackFailure) {
              failure.addSuppressed(rollbackFailure);
            }
            throw failure;
          }
        }
        returnConnection(connection, mode, timeoutToRestore, failure);
        if (retirement && failure instanceof NamedBlobManifestStore.RetirementConflict) {
          // A domain refusal can only be reported after rollback succeeds.
          throw new RolledBackRetirementConflict((NamedBlobManifestStore.RetirementConflict) failure);
        }
        throw failure;
      }
      returnConnection(connection, mode, timeoutToRestore, null);
      return result;
    }

    private static JdbcConnection requireFixedRetirementSession(Connection connection) throws SQLException {
      JdbcConnection driver = connection.unwrap(JdbcConnection.class);
      if (!(driver instanceof ConnectionImpl) || driver.isProxySet()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.autoReconnect).getValue()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.autoReconnectForPools).getValue()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.reconnectAtTxEnd).getValue()) {
        throw new SQLException("Named retirement requires a fixed physical MySQL session");
      }
      return driver;
    }

    private static void requireIdleRetirementSession(Connection connection, JdbcConnection driver) throws SQLException {
      try (Statement check = connection.createStatement()) {
        check.setFetchSize(0);
        try (ResultSet settings = check.executeQuery("SELECT @@session.autocommit, @@session.transaction_isolation")) {
          if (!settings.next() || !settings.getBoolean(1) || !"REPEATABLE-READ".equals(settings.getString(2))
              || driver.getSession().getServerSession().inTransactionOnServer()) {
            throw new SQLException("Named retirement requires an idle autocommit REPEATABLE READ session");
          }
        }
      }
    }

    private void returnConnection(Connection connection, TransactionMode mode, int timeoutToRestore,
        Throwable operationFailure) {
      try {
        try {
          if (mode != TransactionMode.AUTOCOMMIT) {
            connection.setAutoCommit(true);
          }
          if (timeoutToRestore >= 0) {
            connection.setNetworkTimeout(Runnable::run, timeoutToRestore);
          }
        } catch (Exception | Error resetFailure) {
          // Hikari can recycle a connection even when a reset inside close() fails.
          discardConnection(connection, resetFailure);
          throw resetFailure;
        }
        connection.close();
      } catch (Exception | Error cleanupFailure) {
        metrics.connectionCloseErrorCount.inc();
        if (operationFailure == null) {
          recordConnectionFailure(cleanupFailure, mode == TransactionMode.RETIREMENT);
        } else if (operationFailure != cleanupFailure) {
          operationFailure.addSuppressed(cleanupFailure);
        }
        logger.error("Failed to return a named blob DB connection in {}", datacenter, cleanupFailure);
      }
    }

    private void discardConnection(Connection connection, Throwable failure) {
      try {
        if (dataSource instanceof HikariDataSource) {
          ((HikariDataSource) dataSource).evictConnection(connection);
        } else {
          connection.abort(Runnable::run);
        }
      } catch (Exception | Error discardFailure) {
        metrics.connectionCloseErrorCount.inc();
        logger.error("Failed to discard a named blob DB connection in {}", datacenter, discardFailure);
        if (failure != discardFailure) {
          failure.addSuppressed(discardFailure);
        }
      }
    }

    private <T> void rejectTransaction(Callback<T> callback, RejectedExecutionException cause) {
      // The per-datacenter rejected counter and TransactionExecutorQueueSize.<dc> /
      // TransactionExecutorActiveCount.<dc> gauges are the operational signal here. Logging at warn
      // would amplify log volume on the saturated path the bounded queue is designed to shed.
      rejectedCount.inc();
      logger.debug("Named blob DB transaction rejected for datacenter {}: queue full (size={}, capacity={})",
          datacenter, executor.getQueue().size(), maxPendingTransactions);
      callback.onCompletion(null,
          new RestServiceException("Named blob DB transaction queue full for datacenter " + datacenter, cause,
              RestServiceErrorCode.ServiceUnavailable));
    }

    public DataSource getDataSource() {
      return dataSource;
    }

    @Override
    public void close() {
      // Close datasource and shut down the executor first; only then deregister metrics, so the
      // per-datacenter gauges and counter remain observable while the executor is still draining
      // in-flight transactions. A scrape that races with close() should see the drain progress
      // rather than a hole.
      if (dataSource instanceof Closeable) {
        try {
          ((Closeable) dataSource).close();
        } catch (IOException e) {
          logger.error("Failed to close datasource", e);
        }
      }
      Utils.shutDownExecutorService(executor, 1, TimeUnit.MINUTES);
      MetricRegistry registry = metrics.getMetricRegistry();
      registry.remove(queueSizeMetricName);
      registry.remove(activeCountMetricName);
      registry.remove(rejectedCountMetricName);
      registry.remove(enqueueWaitTimeMetricName);
      registry.remove(connectionFailureCountMetricName);
    }
  }

  /**
   * Exposed for integration test usage.
   * @return a map from datacenter name to {@link DataSource}.
   */
  Map<String, DataSource> getDataSources() {
    return transactionExecutors.entrySet()
        .stream()
        .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().getDataSource()));
  }

  private NamedBlobRecord run_get_v2(String accountName, String containerName, String blobName, GetOption option,
      short accountId, short containerId, Connection connection) throws Exception {
    String query = "";
    try (PreparedStatement statement = connection.prepareStatement(getQuery)) {
      statement.setInt(1, accountId);
      statement.setInt(2, containerId);
      statement.setString(3, blobName);
      query = statement.toString();
      logger.debug("Getting blob name from MySql. Query {}", query);
      metricsRecoder.namedBlobGetRate.mark();
      try (ResultSet resultSet = statement.executeQuery()) {
        if (!resultSet.next()) {
          throw buildException("GET: Blob not found", RestServiceErrorCode.NotFound, accountName, containerName,
              blobName);
        }
        String blobId = Utils.base64EncodeUrlSafeWithoutPadding(resultSet.getBytes(1));
        long version = resultSet.getLong(2);
        Timestamp deletionTime = resultSet.getTimestamp(3);
        String digest = resultSet.getString(4);
        if (config.honorRetirementFence && resultSet.getBoolean(5)
            && option != GetOption.Include_Deleted_Blobs && option != GetOption.Include_All) {
          throw buildException("GET: Named version is retired", RestServiceErrorCode.Deleted, accountName,
              containerName, blobName);
        }
        long currentTime = this.time.milliseconds();
        if (compareTimestamp(deletionTime, currentTime) <= 0 && !includeDeletedOrExpiredOptions.contains(option)) {
          throw buildException("GET: Blob is not available due to it is deleted or expired",
              RestServiceErrorCode.Deleted, accountName, containerName, blobName);
        } else {
          return new NamedBlobRecord(accountName, containerName, blobName, blobId, timestampToMs(deletionTime), version, digest);
        }
      }
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
  }

  private Page<NamedBlobRecord> run_list_v2(String accountName, String containerName, String blobNamePrefix,
      String pageToken, short accountId, short containerId, Connection connection, Integer maxKeys) throws Exception {
    String query = "";
    String queryStatement = blobNamePrefix == null ? LIST_ALL_SQL : LIST_WITH_PREFIX_SQL;
    int maxKeysValue = maxKeys == null ? config.listMaxResults : maxKeys;
    try (PreparedStatement statement = connection.prepareStatement(queryStatement)) {
      if (blobNamePrefix == null) {
        // The no-prefix LIST_ALL_SQL placeholder count differs by option: options 2/3 bind 5 params,
        // option 4 (correlated subquery) binds 7. Keep the binder in lockstep with getListAllSQLStatement.
        switch (config.listNamedBlobsSQLOption) {
          case 2:
          case 3:
            constructListAllQuery(statement, accountId, containerId, pageToken, maxKeysValue);
            break;
          case 4:
            constructListAllQueryV4(statement, accountId, containerId, pageToken, maxKeysValue);
            break;
          default:
            throw new IllegalStateException(
                "Invalid listNamedBlobsSQLOption: " + config.listNamedBlobsSQLOption);
        }
      } else {
        switch (config.listNamedBlobsSQLOption) {
          case 2:
            constructListQueryWithPrefixV2(statement, accountId, containerId, blobNamePrefix, pageToken, maxKeysValue);
            break;
          case 3:
          case 4:
            constructCorrelatedPrefixQuery(statement, accountId, containerId, blobNamePrefix, pageToken, maxKeysValue);
            break;
          default:
            throw new IllegalStateException(
                "Invalid listNamedBlobsSQLOption: " + config.listNamedBlobsSQLOption);
        }
      }
      // Bound the LIST against an unexpectedly large container. With a positive timeout the driver cancels the
      // statement and the server throws a SQLException (cleanly), instead of the query running past a shorter
      // network/socket timeout and tearing the connection ("Communications link failure" -> HTTP 500).
      if (config.listQueryTimeoutSeconds > 0) {
        statement.setQueryTimeout(config.listQueryTimeoutSeconds);
      }
      query = statement.toString();
      logger.debug("Getting list of blobs matching prefix {} from MySql. Query {}", blobNamePrefix, query);
      metricsRecoder.namedBlobListRate.mark();
      try (ResultSet resultSet = statement.executeQuery()) {
        String nextContinuationToken = null;
        List<NamedBlobRecord> entries = new ArrayList<>();
        int resultIndex = 0;
        while (resultSet.next()) {
          String blobName = resultSet.getString(1);
          if (resultIndex++ == maxKeysValue) {
            nextContinuationToken = blobName;
            break;
          }
          String blobId = Utils.base64EncodeUrlSafeWithoutPadding(resultSet.getBytes(2));
          long version = resultSet.getLong(3);
          Timestamp deletionTime = resultSet.getTimestamp(4);
          long blobSize = resultSet.getLong(5);
          Timestamp modifiedTime = resultSet.getTimestamp(6);
          entries.add(
              new NamedBlobRecord(accountName, containerName, blobName, blobId, timestampToMs(deletionTime), version,
                  blobSize, timestampToMs(modifiedTime), false));
        }
        return new Page<>(entries, nextContinuationToken);
      }
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
  }

  /**
   * Construct a list all query statement
   * @param statement The {@link PreparedStatement} to set the parameters on.
   * @param accountId The account id
   * @param containerId The container id
   * @param pageToken The page token
   * @param maxKeysValue The max key to return
   * @throws SQLException
   */
  private void constructListAllQuery(PreparedStatement statement, short accountId, short containerId, String pageToken,
      int maxKeysValue) throws SQLException {
    // list-all no prefix (options 2/3 legacy INNER JOIN form, 5 params)
    statement.setInt(1, accountId);
    statement.setInt(2, containerId);
    statement.setString(3, pageToken);
    statement.setString(4, pageToken);
    statement.setInt(5, maxKeysValue + 1);
  }

  /**
   * Construct the no-prefix LIST_ALL query when {@link MySqlNamedBlobDbConfig#listNamedBlobsSQLOption} is 4.
   * Option 4's no-prefix form is a correlated subquery (see {@link #getListAllSQLStatement}) and binds seven
   * parameters: (account_id, container_id, pageToken for the NULL guard, pageToken for blob_name >= cursor,
   * subquery account_id, subquery container_id, LIMIT). A null pageToken (first page) short-circuits the
   * {@code ? IS NULL} guard so the scan lists from the start of the container.
   * @param statement The {@link PreparedStatement} to set the parameters on.
   * @param accountId The account id
   * @param containerId The container id
   * @param pageToken The page token (null on the first page)
   * @param maxKeysValue The max key to return
   * @throws SQLException
   */
  private void constructListAllQueryV4(PreparedStatement statement, short accountId, short containerId,
      String pageToken, int maxKeysValue) throws SQLException {
    statement.setInt(1, accountId);
    statement.setInt(2, containerId);
    statement.setString(3, pageToken);
    statement.setString(4, pageToken);
    statement.setInt(5, accountId);
    statement.setInt(6, containerId);
    statement.setInt(7, maxKeysValue + 1);
  }

  /**
   * Construct a list query statement with prefix when {@link MySqlNamedBlobDbConfig#listNamedBlobsSQLOption} is 2
   * @param statement The {@link PreparedStatement} to set the parameters on.
   * @param accountId The account id
   * @param containerId The container id
   * @param blobNamePrefix The blobname prefix
   * @param pageToken The page token
   * @param maxKeysValue The max key to return
   * @throws SQLException
   */
  private void constructListQueryWithPrefixV2(PreparedStatement statement, short accountId, short containerId,
      String blobNamePrefix, String pageToken, int maxKeysValue) throws SQLException {
    statement.setInt(1, accountId);
    statement.setInt(2, containerId);
    statement.setString(3, blobNamePrefix + "%");
    statement.setString(4, pageToken != null ? pageToken : blobNamePrefix);
    statement.setInt(5, accountId);
    statement.setInt(6, containerId);
    statement.setString(7, blobNamePrefix + "%");
    statement.setString(8, pageToken != null ? pageToken : blobNamePrefix);
    statement.setInt(9, maxKeysValue + 1);
  }

  /**
   * Construct the correlated prefix LIST for SQL options 3 and 4.
   * @param statement The {@link PreparedStatement} to set the parameters on.
   * @param accountId The account id
   * @param containerId The container id
   * @param blobNamePrefix The blobname prefix
   * @param pageToken The page token
   * @param maxKeysValue The max key to return
   * @throws SQLException
   */
  private void constructCorrelatedPrefixQuery(PreparedStatement statement, short accountId, short containerId,
      String blobNamePrefix, String pageToken, int maxKeysValue) throws SQLException {
    statement.setInt(1, accountId);
    statement.setInt(2, containerId);
    statement.setString(3, blobNamePrefix + "%");
    statement.setString(4, pageToken != null ? pageToken : blobNamePrefix);
    statement.setInt(5, accountId);
    statement.setInt(6, containerId);
    statement.setInt(7, maxKeysValue + 1);
  }

  private static final class RejectedPutSession extends RestServiceException {
    RejectedPutSession(String message, Throwable cause) {
      super(message, cause, RestServiceErrorCode.ServiceUnavailable);
    }
  }

  private void requireFenceAwarePutSession(Connection connection) throws RejectedPutSession {
    try {
      // Inspect the actual Connector/J delegate, not the URL or a multi-host proxy's currently selected host.
      JdbcConnection driver = connection.unwrap(JdbcConnection.class);
      if (!(driver instanceof ConnectionImpl) || driver.isProxySet()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.autoReconnect).getValue()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.autoReconnectForPools).getValue()
          || driver.getPropertySet().getBooleanProperty(PropertyKey.reconnectAtTxEnd).getValue()) {
        throw rejectPutSession("PUT: Fence-aware insert requires a fixed physical MySQL session", null);
      }
      // JDBC getters can be cached; read the state that governs the insert's locks.
      try (Statement check = connection.createStatement()) {
        check.setFetchSize(0);
        try (ResultSet settings = check.executeQuery("SELECT @@session.autocommit, @@session.transaction_isolation")) {
          if (!settings.next()) {
            throw new SQLException("MySQL did not return the writer session settings");
          }
          if (!settings.getBoolean(1) || !"REPEATABLE-READ".equals(settings.getString(2))) {
            throw rejectPutSession("PUT: Fence-aware insert requires autocommit and REPEATABLE READ", null);
          }
          // START TRANSACTION leaves autocommit on. Read this response's status before cleanup can clear it.
          if (driver.getSession().getServerSession().inTransactionOnServer()) {
            throw rejectPutSession("PUT: Fence-aware insert cannot use an active transaction", null);
          }
        }
      }
    } catch (SQLException e) {
      metricsRecoder.namedBlobDBInsertErrorCount.inc();
      throw rejectPutSession("PUT: Could not verify the writer session", e);
    }
  }

  private RejectedPutSession rejectPutSession(String reason, Throwable cause) {
    metricsRecoder.fenceAwarePutSessionRejectedCount.inc();
    logger.warn(reason, cause);
    return new RejectedPutSession(reason, cause);
  }

  private PutResult run_put_v2(NamedBlobRecord record, NamedBlobState state, short accountId, short containerId,
      Connection connection, boolean isUpsert) throws Exception {
    String query = "";
    NamedBlobRecord updatedRecord;
    try (PreparedStatement statement =
        connection.prepareStatement(config.honorRetirementFence ? FENCE_AWARE_INSERT_QUERY : INSERT_QUERY)) {
      statement.setInt(1, accountId);
      statement.setInt(2, containerId);
      statement.setString(3, record.getBlobName());
      statement.setBytes(4, Utils.base64DecodeUrlSafe(record.getBlobId()));
      if (record.getExpirationTimeMs() != Utils.Infinite_Time) {
        statement.setTimestamp(5, new Timestamp(record.getExpirationTimeMs()));
      } else {
        statement.setTimestamp(5, null);
      }
      final long newVersion =
          record.getVersion() == NamedBlobRecord.UNINITIALIZED_VERSION ? buildVersion(this.time) : record.getVersion();
      statement.setLong(6, newVersion);
      statement.setInt(7, state.ordinal());
      statement.setLong(8, record.getBlobSize());
      statement.setString(9, record.getDigest());
      if (config.honorRetirementFence) {
        statement.setInt(10, accountId);
        statement.setInt(11, containerId);
        statement.setString(12, record.getBlobName());
        statement.setLong(13, newVersion);
      }
      updatedRecord = new NamedBlobRecord(record.getAccountName(), record.getContainerName(), record.getBlobName(),
          record.getBlobId(), record.getExpirationTimeMs(), newVersion);
      query = statement.toString();
      logger.debug("Putting blob name in MySql. Query {}", query);
      metricsRecoder.namedBlobInsertRate.mark();
      int inserted;
      for (int attempt = 0; ; attempt++) {
        try {
          inserted = statement.executeUpdate();
          break;
        } catch (SQLException e) {
          if (!config.honorRetirementFence || e.getErrorCode() != 1213 || !"40001".equals(e.getSQLState())) {
            throw e;
          }
          metricsRecoder.fenceAwarePutDeadlockCount.inc();
          // Reuse the bound version and fence predicate only after a confirmed rollback. A create-only PUT
          // must not replay its INSERT on the strength of a now-stale existence check.
          if (isUpsert && attempt == 0) {
            continue;
          }
          metricsRecoder.namedBlobDBInsertErrorCount.inc();
          logger.warn("MySQL rolled back a fence-aware PUT (1213/40001)", e);
          throw new RestServiceException("PUT: InnoDB rolled back a deadlocked insert", e,
              RestServiceErrorCode.ServiceUnavailable);
        }
      }
      if (inserted == 0 && config.honorRetirementFence) {
        metricsRecoder.fenceAwarePutVersionRejectedCount.inc();
        throw buildException("PUT: Version must be newer than the retirement fence",
            RestServiceErrorCode.ServiceUnavailable, record.getAccountName(), record.getContainerName(),
            record.getBlobName());
      }
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
    return new PutResult(updatedRecord);
  }

  private PutResult apply_ttl_update(NamedBlobRecord record, short accountId, short containerId, Connection connection)
      throws Exception {
    String query = "";
    try (PreparedStatement statement = connection.prepareStatement(TTL_UPDATE_QUERY)) {
      statement.setInt(1, accountId);
      statement.setInt(2, containerId);
      statement.setString(3, record.getBlobName());
      statement.setLong(4, record.getVersion());
      query = statement.toString();
      logger.debug("Updating TTL in MySql. Query {}", query);
      metricsRecoder.namedBlobUpdateRate.mark();
      int rowCount = statement.executeUpdate();
      if (rowCount == 0) {
        metricsRecoder.namedTtlupdateErrorCount.inc();
        throw buildException("TTL Update: Blob not found", RestServiceErrorCode.NotFound, record.getAccountName(),
            record.getContainerName(), record.getBlobName());
      }
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
    return new PutResult(record);
  }

  private DeleteResult run_delete_v2(String accountName, String containerName, String blobName, short accountId,
      short containerId, Connection connection) throws Exception {
    String blobId;
    long version;
    Timestamp currentDeleteTime = null;
    boolean alreadyDeleted;
    List<DeleteResult.BlobVersion> blobVersions = new ArrayList<>();
    List<Long> versionsToDelete = new ArrayList<>();
    String query = "";
    try (PreparedStatement statement = connection.prepareStatement(SELECT_FOR_DELETE_QUERY)) {
      statement.setInt(1, accountId);
      statement.setInt(2, containerId);
      statement.setString(3, blobName);
      query = statement.toString();
      logger.debug("Deleting blob name in MySql. Query {}", query);
      metricsRecoder.namedBlobDeleteRate.mark();
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          blobId = Utils.base64EncodeUrlSafeWithoutPadding(resultSet.getBytes(1));
          version = resultSet.getLong(2);
          Timestamp originalDeletionTime = resultSet.getTimestamp(3);
          currentDeleteTime = resultSet.getTimestamp(4);
          alreadyDeleted = (originalDeletionTime != null && currentDeleteTime.after(originalDeletionTime));
          blobVersions.add(new DeleteResult.BlobVersion(blobId, version, alreadyDeleted));
          if (!alreadyDeleted) {
            versionsToDelete.add(version);
          }
        }
        if (blobVersions.isEmpty()) {
          throw buildException("DELETE: Blob not found", RestServiceErrorCode.NotFound, accountName, containerName,
              blobName);
        }
      }
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
    // only need to issue an update statement if the row was not already marked as deleted.
    if (!versionsToDelete.isEmpty()) {
      applyDelete(accountId, containerId, blobName, currentDeleteTime, versionsToDelete, connection);
    }
    return new DeleteResult(blobVersions);
  }

  /**
   * Identifies stale blobs from a list of blobs belonging to an active container,
   * based on their state and last modified timestamp relative to a cutoff period.
   *
   * The method iterates through the sorted list of blobs, comparing adjacent blobs
   * with the same name and marking blobs as stale according to these rules:
   * - If a blob is IN_PROGRESS and an equivalent READY blob exists,
   *   the IN_PROGRESS blob is stale if last modified before the cutoff.
   * - If two READY blobs exist with the same name, the later one is stale.
   * - If two IN_PROGRESS blobs exist, the older one is stale if last modified before cutoff.
   * - If a READY blob is followed by an IN_PROGRESS blob, the IN_PROGRESS blob is stale.
   *
   * At the end, if the last considered blob is IN_PROGRESS and older than the cutoff, it is also marked stale.
   *
   * @param blobList      The list of StaleNamedBlob objects to process. Should be sorted by blob name and timestamp.
   * @param cutoffDays    The number of days used to calculate the cutoff timestamp for IN_PROGRESS staleness.
   * @param retentionVersions The number of most-recent versions to keep per blob name; stale versions ranked beyond
   *                      this are cleaned up. Always at least 1 (the current version is retained).
   * @param readyRetentionDays The maximum age (days) of a stale READY version to keep; older stale versions are
   *                      cleaned up regardless of the version count. 0 disables age-based cleanup.
   * @return A StaleBlobsWithLatestBlobName object containing the list of stale blobs
   *                      and the name of the latest blob considered.
   */
  public StaleBlobsWithLatestBlobName getStaleBlobsForActiveContainer(List<StaleNamedBlob> blobList, int cutoffDays,
      int retentionVersions, int readyRetentionDays) {
    List<StaleNamedBlob> staleBlobs = new ArrayList<>();
    if (blobList.isEmpty()) {
      return new StaleBlobsWithLatestBlobName(staleBlobs, null);
    }

    long now = System.currentTimeMillis();
    // cutoffTimestamp (from cutoffDays / staleDataRetentionDays) governs IN_PROGRESS (incomplete-upload) staleness.
    Timestamp cutoffTimestamp = new Timestamp(now - TimeUnit.DAYS.toMillis(cutoffDays));
    // readyRetentionCutoff (from readyRetentionDays / staleReadyDataRetentionDays) governs superseded READY versions:
    // a stale READY version is cleaned up when it is ranked beyond the newest retentionVersions, or (when
    // readyRetentionDays > 0) when it is older than that many days. The current (latest) version is always kept.
    int versionsToKeep = Math.max(retentionVersions, 1);
    Timestamp readyRetentionCutoff =
        readyRetentionDays > 0 ? new Timestamp(now - TimeUnit.DAYS.toMillis(readyRetentionDays)) : null;

    StaleNamedBlob keepBlob = blobList.get(0);
    // Number of READY versions seen so far in the current blob-name group (the latest READY is rank 1). Note this rank
    // is per invocation, i.e. per page: the caller pages the container via getAllBlobsForContainer (LIMIT
    // queryStaleDataMaxResults), so a blob name with more READY versions than one page is ranked within each page, not
    // across the whole blob name. This is safe: the page cursor is "blob_name >= ..." and already-cleaned rows are
    // filtered out by deleted_ts, so each subsequent page re-ranks from the newest surviving version and converges.
    // The worst case is extra passes / temporary over-retention, never over-deletion (the newest N are always rank
    // 1..N and are never marked stale).
    int readyVersionsSeen = keepBlob.getBlobState() == NamedBlobState.READY ? 1 : 0;
    for (int i = 1; i < blobList.size(); i++) {
      StaleNamedBlob currentBlob = blobList.get(i);

      if (!keepBlob.getBlobName().equals(currentBlob.getBlobName())) {
        if (keepBlob.getBlobState() == NamedBlobState.IN_PROGRESS && keepBlob.getModifiedTS().before(cutoffTimestamp)) {
          staleBlobs.add(keepBlob);
        }
        keepBlob = currentBlob;
        readyVersionsSeen = currentBlob.getBlobState() == NamedBlobState.READY ? 1 : 0;
        continue;
      }

      NamedBlobState keepBlobState = keepBlob.getBlobState();
      NamedBlobState currentBlobState = currentBlob.getBlobState();
      Timestamp keepBlobModifiedTS = keepBlob.getModifiedTS();
      Timestamp currentBlobModifiedTS = currentBlob.getModifiedTS();

      if (keepBlobState == NamedBlobState.IN_PROGRESS && currentBlobState == NamedBlobState.READY) {
        if (keepBlobModifiedTS.before(cutoffTimestamp)) {
          staleBlobs.add(keepBlob);
        }
        keepBlob = currentBlob;
        readyVersionsSeen = 1;
      } else if (keepBlobState == NamedBlobState.READY && currentBlobState == NamedBlobState.READY) {
        readyVersionsSeen++;
        boolean beyondVersionLimit = readyVersionsSeen > versionsToKeep;
        boolean olderThanRetention =
            readyRetentionCutoff != null && currentBlobModifiedTS.before(readyRetentionCutoff);
        if (beyondVersionLimit || olderThanRetention) {
          staleBlobs.add(currentBlob);
        }
      } else if (keepBlobState == NamedBlobState.IN_PROGRESS && currentBlobState == NamedBlobState.IN_PROGRESS) {
        if (keepBlobModifiedTS.after(cutoffTimestamp) && currentBlobModifiedTS.before(cutoffTimestamp)) {
          staleBlobs.add(currentBlob);
        } else if (keepBlobModifiedTS.before(cutoffTimestamp) && currentBlobModifiedTS.before(cutoffTimestamp)) {
          staleBlobs.add(keepBlob);
          keepBlob = currentBlob;
        }
      } else if (keepBlobState == NamedBlobState.READY && currentBlobState == NamedBlobState.IN_PROGRESS) {
        staleBlobs.add(currentBlob);
      }
    }

    if (keepBlob.getBlobState() == NamedBlobState.IN_PROGRESS && keepBlob.getModifiedTS().before(cutoffTimestamp)) {
      staleBlobs.add(keepBlob);
    }

    if (!staleBlobs.isEmpty()) {
      logger.info("These are the number of stale blobs that will be marked for deletion:  ", staleBlobs.size());
      logger.info("Deleted blobs: {}", staleBlobs);
    }

    StaleBlobsWithLatestBlobName staleBlobsWithLatestBlobName =
        new StaleBlobsWithLatestBlobName(staleBlobs, keepBlob.getBlobName());
    return staleBlobsWithLatestBlobName;
  }

  /**
   * Retrieves a batch of blobs for the given container from the database.
   *
   * This method fetches a paginated list of blobs that may be considered for staleness
   * evaluation based on the container's status (ACTIVE or INACTIVE). The appropriate SQL
   * query is chosen depending on the container's state. Each row in the result set is
   * mapped to a StaleNamedBlob object.
   *
   * Parameters used in the query:
   * - Container ID
   * - Parent Account ID
   * - Limit: Maximum number of rows to retrieve (config.queryStaleDataMaxResults)
   * - Offset: Used for pagination, calculated as idx * batch size
   *
   * @param connection The active JDBC connection to the database.
   * @param container  The container for which blobs are to be fetched.
   * @return A list of StaleNamedBlob objects representing the result set.
   * @throws SQLException If a database access error occurs or the query fails.
   */
  private List<StaleNamedBlob> getAllBlobsForContainer(Connection connection, Container container,
      String latestBlobName, int maxResults, boolean purgeAllVersions) throws SQLException {
    List<StaleNamedBlob> resultList = new ArrayList<>();

    try (PreparedStatement statement = connection.prepareStatement(
        purgeAllVersions ? GET_BLOBS_FOR_CONTAINER_PURGE : GET_BLOBS_FOR_CONTAINER)) {
      statement.setInt(1, container.getId());
      statement.setInt(2, container.getParentAccountId());
      statement.setString(3, latestBlobName);
      statement.setInt(4, maxResults);

      logger.info("Pulling potential stale blobs from MySql. Query {}", statement.toString());

      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          short accountId = resultSet.getShort(1);
          short containerId = resultSet.getShort(2);
          String blobName = resultSet.getString(3);
          String blobId = Utils.base64EncodeUrlSafeWithoutPadding(resultSet.getBytes(4));
          long version = resultSet.getLong(5);
          NamedBlobState blobState = NamedBlobState.values()[resultSet.getInt(6)];
          Timestamp modifiedTime = resultSet.getTimestamp(7);
          Timestamp deletedTime = resultSet.getTimestamp(8);

          StaleNamedBlob result =
              new StaleNamedBlob(accountId, containerId, blobName, blobId, version, deletedTime, blobState,
                  modifiedTime);
          resultList.add(result);
        }
      }
    } catch (SQLException e) {
      logger.error("Error executing query: {}", e.getMessage());
      throw e;
    }

    return resultList;
  }

  /**
   * Performs a batch soft delete on the provided list of stale blobs.
   *
   * Each blob is marked as deleted by setting its delete timestamp in the database.
   * The delete operation uses a parameterized SQL query that identifies blobs
   * by account ID, container ID, blob name, and version.
   *
   * This method uses JDBC batch processing for efficiency.
   *
   * @param staleNamedBlobs A list of stale blobs to be soft deleted.
   * @param connection       The database connection used to execute the update.
   * @throws Exception If any error occurs during the batch execution.
   */
  private void batchSoftDelete(List<StaleNamedBlob> staleNamedBlobs, Connection connection) throws Exception {
    String query = SOFT_DELETE_WITH_VERSION_QUERY;

    try (PreparedStatement statement = connection.prepareStatement(query)) {
      for (StaleNamedBlob blob : staleNamedBlobs) {
        statement.setTimestamp(1,
            new Timestamp(System.currentTimeMillis()));  // Or use new Timestamp(System.currentTimeMillis()) if needed
        statement.setInt(2, blob.getAccountId());
        statement.setInt(3, blob.getContainerId());
        statement.setString(4, blob.getBlobName());
        statement.setLong(5, blob.getVersion());
        statement.addBatch();
      }
      int[] results = statement.executeBatch();
      logger.info("Batch soft delete completed. Number of blobs deleted: {}", results.length);
    } catch (SQLException e) {
      logger.error("Failed to execute batch soft delete. Error: {}", e.getMessage());
      throw e;
    }
  }

  /**
   * Render a sql template with the number of versions to delete. The template should contain MULTI_VERSION_PLACE_HOLDER.
   * The number of versions provided in the argument would determine how many "?" to put int the sql command.
   * @param template The template string.
   * @param numberOfVersions
   * @return
   */
  private String renderMultiVersionTemplate(String template, int numberOfVersions) {
    if (numberOfVersions > MAX_NUMBER_OF_VERSIONS_IN_DELETE) {
      throw new IllegalArgumentException("Too many versions requested: " + numberOfVersions);
    }
    String placeholder = IntStream.range(0, numberOfVersions).mapToObj(i -> "? ").collect(Collectors.joining(", "));
    return template.replace(MULTI_VERSION_PLACE_HOLDER, placeholder);
  }

  /**
   * Delete multiple versions of a a blob name.
   * @param accountId The account id.
   * @param containerId The container id.
   * @param blobName The blob name to delete
   * @param deletedTs The deleted ts timstamp.
   * @param versions The list of versions to delete
   * @param connection The mysql connection.
   * @throws Exception
   */
  private void applyDelete(short accountId, short containerId, String blobName, Timestamp deletedTs,
      List<Long> versions, Connection connection) throws Exception {
    String query = "";
    String deleteTemplate = config.enableHardDelete ? HARD_DELETE_MULTIPLE_VERSIONS_QUERY_TEMPLATE
        : SOFT_DELETE_MULTIPLE_VERSIONS_QUERY_TEMPLATE;
    String deleteStatement = renderMultiVersionTemplate(deleteTemplate, versions.size());
    try (PreparedStatement statement = connection.prepareStatement(deleteStatement)) {
      // use the current time
      int paramInd = 1;
      if (!config.enableHardDelete) {
        // Update statement requires a delete timestamp as first parameter
        statement.setTimestamp(paramInd++, deletedTs);
      }
      statement.setInt(paramInd++, accountId);
      statement.setInt(paramInd++, containerId);
      statement.setString(paramInd++, blobName);
      for (long version : versions) {
        statement.setLong(paramInd++, version);
      }
      query = statement.toString();
      logger.debug("Deleting blob in MySql. Query {}", query);
      statement.executeUpdate();
    } catch (SQLException e) {
      logger.error("Failed to execute query {}, {}", query, e.getMessage());
      throw e;
    }
  }

  /**
   * Build the version for Named Blob row based on timestamp and uuid postfix.
   * @return a long number whose rightmost 5 digits are uuid postfix, and the remaining digits are current timestamp
   */
  public static long buildVersion(Time time) {
    long currentTime = time.milliseconds();
    UUID uuid = UUID.randomUUID();
    return currentTime * VERSION_BASE + Long.parseLong(uuid.toString().split("-")[0], 16) % VERSION_BASE;
  }

  /**
   * Compare a nullable timestamp against {@code otherTimeMs}.
   * @param timestamp the nullable {@link Timestamp} to compare.
   * @param otherTimeMs the time value to compare against.
   * @return -1 if the timestamp is earlier than {@code otherTimeMs}, 0 if the times are equal, and 1 if
   *         the timestamp is later than {@code otherTimeMs}. {@code null} is considered greater than any other time.
   */
  private static int compareTimestamp(Timestamp timestamp, long otherTimeMs) {
    return Utils.compareTimes(timestampToMs(timestamp), otherTimeMs);
  }

  /**
   * @param timestamp a {@link Timestamp}, can be null.
   * @return the milliseconds since the epoch if {@code timestamp} is non-null, or {@link Utils#Infinite_Time} if null.
   */
  private static long timestampToMs(Timestamp timestamp) {
    return timestamp == null ? Utils.Infinite_Time : timestamp.getTime();
  }

  private static RestServiceException buildException(String message, RestServiceErrorCode errorCode, String accountName,
      String containerName, String blobName) {
    return new RestServiceException(
        message + "; account='" + accountName + "', container='" + containerName + "', name='" + blobName + "'",
        errorCode);
  }

  /**
   * An interface that represents an action performed on an open database connection.
   * @param <T> the return type of the action.
   */
  private interface Transaction<T> {
    /**
     * @param accountId the account ID for this transaction.
     * @param containerId the container ID for this transaction.
     * @param connection the database connection to use.
     * @return the result of this transaction.
     * @throws Exception if there is an error.
     */
    T run(short accountId, short containerId, Connection connection) throws Exception;
  }

  private interface TransactionGeneric<T> {
    T run(Connection connection) throws Exception;
  }

  /**
   * A factory that produces a configured {@link DataSource} based on supplied configs.
   */
  interface DataSourceFactory {
    /**
     * @param dbEndpoint {@link DbEndpoint} object containing the database connection settings to use.
     * @return an instance of {@link DataSource} for the provided {@link DbEndpoint}.
     */
    DataSource getDataSource(DbEndpoint dbEndpoint);
  }
}
