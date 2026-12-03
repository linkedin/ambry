/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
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
 */
package com.github.ambry.frontend;

import com.github.ambry.account.Account;
import com.github.ambry.account.Container;
import com.github.ambry.clustermap.ClusterMap;
import com.github.ambry.commons.BlobIdFactory;
import com.github.ambry.commons.Callback;
import com.github.ambry.named.NamedBlobDb;
import com.github.ambry.protocol.GetOption;
import com.github.ambry.quota.QuotaChargeCallback;
import com.github.ambry.quota.QuotaManager;
import com.github.ambry.quota.QuotaUtils;
import com.github.ambry.rest.RestMethod;
import com.github.ambry.rest.RestRequest;
import com.github.ambry.rest.RestResponseChannel;
import com.github.ambry.rest.RestServiceErrorCode;
import com.github.ambry.rest.RestServiceException;
import com.github.ambry.rest.RestUtils;
import com.github.ambry.router.GetBlobOptions;
import com.github.ambry.router.GetBlobOptionsBuilder;
import com.github.ambry.router.GetBlobResult;
import com.github.ambry.router.Router;
import com.github.ambry.router.RouterErrorCode;
import com.github.ambry.router.RouterException;
import com.github.ambry.store.StoreKey;
import com.github.ambry.utils.Utils;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.github.ambry.rest.RestUtils.InternalKeys.*;

/** Performs metadata-only DELETE retirement after request authorization. */
final class NamedBlobRetirementHandler implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(NamedBlobRetirementHandler.class);
  private static final long PREPARATION_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(30);
  private final String namespace;
  private final long preparationTimeoutNanos;
  private final NamedBlobDb namedBlobDb;
  private final Router router;
  private final BlobIdFactory keyFactory;
  private final QuotaManager quotaManager;
  private final ThreadPoolExecutor worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
      new SynchronousQueue<>(), new Utils.SchedulerThreadFactory("NamedBlobRetirement", true));
  private final CountDownLatch drained = new CountDownLatch(1);
  private boolean paused;
  private int inFlight;

  NamedBlobRetirementHandler(String namespace, boolean paused, NamedBlobDb namedBlobDb, Router router,
      ClusterMap clusterMap, QuotaManager quotaManager) {
    this(namespace, paused, namedBlobDb, router, clusterMap, quotaManager, PREPARATION_TIMEOUT_NANOS);
  }

  NamedBlobRetirementHandler(String namespace, boolean paused, NamedBlobDb namedBlobDb, Router router,
      ClusterMap clusterMap, QuotaManager quotaManager, long preparationTimeoutNanos) {
    this.namespace = namespace;
    this.paused = paused;
    this.preparationTimeoutNanos = preparationTimeoutNanos;
    this.namedBlobDb = namedBlobDb;
    this.router = router;
    this.keyFactory = new BlobIdFactory(clusterMap);
    this.quotaManager = quotaManager;
  }

  boolean matches(String account, String container) {
    return namespace.equals(account + "/" + container);
  }

  boolean matchesAuthorizedNamespace(RestRequest request) {
    Account account = (Account) request.getArgs().get(TARGET_ACCOUNT_KEY);
    Container container = (Container) request.getArgs().get(TARGET_CONTAINER_KEY);
    return account != null && container != null && matches(account.getName(), container.getName());
  }

  synchronized void handle(RestRequest request, NamedBlobPath path, RestResponseChannel response,
      Callback<Void> callback) throws RestServiceException {
    if (!matches(path.getAccountName(), path.getContainerName()) || !matchesAuthorizedNamespace(request)
        || request.getArgs().containsKey(RestUtils.Headers.BLOB_ID)) {
      throw new RestServiceException("Named DELETE path does not match the authorized retirement target",
          RestServiceErrorCode.BadRequest);
    }
    if (request.getRestMethod() != RestMethod.DELETE || request.getArgs().containsKey(S3_BATCH_DELETE_SUBREQUEST)
        || request.getArgs().containsKey(DATASET_DELETE_ENABLED) || RestUtils.isDatasetVersionQueryEnabled(request.getArgs())
        || (RestUtils.isS3Request(request) && request.getArgs().containsKey("versionId"))) {
      throw new RestServiceException("Only single-object named DELETE is supported in the retirement namespace",
          RestServiceErrorCode.NotAllowed);
    }
    if (paused) {
      throw new RestServiceException("Named DELETE is paused for this namespace", RestServiceErrorCode.NotAllowed);
    }
    if (namedBlobDb == null) {
      throw new RestServiceException("Named retirement is unavailable", RestServiceErrorCode.ServiceUnavailable);
    }
    CompletionStage<Void> responseWrite = response.trackResponseWriteCompletion();
    if (responseWrite == null) {
      throw new RestServiceException("Named retirement requires response write tracking",
          RestServiceErrorCode.ServiceUnavailable);
    }
    CompletableFuture<Void> writeFinished = responseWrite.toCompletableFuture();
    Container container = (Container) request.getArgs().get(TARGET_CONTAINER_KEY);
    long deadline = System.nanoTime() + preparationTimeoutNanos;
    CompletableFuture<Void> workFinished = new CompletableFuture<>();
    try {
      worker.execute(() -> {
        try {
          Exception failure = null;
          try {
            retire(request, container, path.getBlobName(), deadline);
          } catch (Exception e) {
            failure = e;
          }
          callback.onCompletion(null, failure);
        } finally {
          workFinished.complete(null);
        }
      });
    } catch (RejectedExecutionException e) {
      throw new RestServiceException("Named retirement worker is busy or stopped", e,
          RestServiceErrorCode.ServiceUnavailable);
    }
    inFlight++;
    // A disconnected client may finish the transport before the worker finishes receipt recovery.
    CompletableFuture.allOf(workFinished, writeFinished).whenComplete((ignored, failure) -> finish(failure));
  }

  private void retire(RestRequest request, Container container, String blobName, long deadline) throws Exception {
    QuotaChargeCallback charge = QuotaUtils.buildQuotaChargeCallback(request, quotaManager, false);
    namedBlobDb.retire(container, blobName, keyFactory, new NamedBlobDb.RetirementLoader() {
      @Override
      public List<StoreKey> load(StoreKey root, int limit) throws Exception {
        return loadChildren(root, limit, request, charge, deadline);
      }

      @Override
      public void checkPreparationDeadline() throws RestServiceException {
        remainingPreparationNanos(deadline);
      }
    });
  }

  private void finish(Throwable failure) {
    if (failure != null) {
      LOGGER.warn("Named retirement response write failed", failure);
    }
    synchronized (this) {
      if (--inFlight == 0 && paused) {
        drained.countDown();
      }
    }
  }

  boolean drain(long timeout, TimeUnit unit) throws InterruptedException {
    synchronized (this) {
      paused = true;
      if (inFlight == 0) {
        drained.countDown();
      }
    }
    return drained.await(timeout, unit);
  }

  private static long remainingPreparationNanos(long deadline) throws RestServiceException {
    long remaining = deadline - System.nanoTime();
    if (remaining <= 0) {
      throw new RestServiceException("Named retirement preparation timed out", RestServiceErrorCode.ServiceUnavailable);
    }
    return remaining;
  }

  private List<StoreKey> loadChildren(StoreKey root, int limit, RestRequest request, QuotaChargeCallback charge,
      long deadline) throws Exception {
    remainingPreparationNanos(deadline);
    GetBlobOptions options = new GetBlobOptionsBuilder().operationType(GetBlobOptions.OperationType.BlobChunkIds)
        .maxChunkIds(limit).bypassNotFoundCache(true).getOption(GetOption.Include_Expired_Blobs).restRequest(request)
        .build();
    // The raw-ID overload cannot resolve the name again or invoke named DELETE conversion.
    Future<GetBlobResult> read = router.getBlob(root.getID(), options, null, charge);
    try {
      GetBlobResult result = read.get(remainingPreparationNanos(deadline), TimeUnit.NANOSECONDS);
      if (result != null && result.getBlobDataChannel() != null) {
        result.getBlobDataChannel().close();
        throw new RestServiceException("Named retirement requires metadata only", RestServiceErrorCode.Conflict);
      }
      return result == null ? null : result.getBlobChunkIds();
    } catch (TimeoutException e) {
      throw new RestServiceException("Named retirement preparation timed out", e,
          RestServiceErrorCode.ServiceUnavailable);
    } catch (ExecutionException e) {
      Throwable failure = e.getCause();
      if (failure instanceof RouterException) {
        RouterErrorCode code = ((RouterException) failure).getErrorCode();
        if (code == RouterErrorCode.BlobTooLarge) {
          throw new RestServiceException("Named retirement exceeds its child limit", failure,
              RestServiceErrorCode.Conflict);
        }
        if (code == RouterErrorCode.TooManyRequests) {
          throw new RestServiceException("Named retirement metadata read exceeded quota", failure,
              RestServiceErrorCode.TooManyRequests);
        }
      }
      // Storage absence does not prove that the name is absent (S3 maps NotFound to success).
      throw new RestServiceException("Cannot read named retirement root", failure,
          RestServiceErrorCode.ServiceUnavailable);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  @Override
  public void close() {
    worker.shutdown();
  }
}
