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

import com.codahale.metrics.Counter;
import com.codahale.metrics.Histogram;
import com.codahale.metrics.MetricRegistry;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static com.github.ambry.rest.RestUtils.InternalKeys.*;

/** Performs metadata-only DELETE retirement after request authorization. */
final class NamedBlobRetirementHandler implements AutoCloseable {
  private final String namespace;
  private final NamedBlobDb namedBlobDb;
  private final Router router;
  private final BlobIdFactory keyFactory;
  private final QuotaManager quotaManager;
  private final Counter successCount;
  private final Counter busyCount;
  private final Counter unsupportedCount;
  private final Counter conflictCount;
  private final Counter unreadableRootCount;
  private final Counter childLimitCount;
  private final Histogram processingTimeInMs;
  private final ThreadPoolExecutor worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
      new SynchronousQueue<>(), new Utils.SchedulerThreadFactory("NamedBlobRetirement", true));

  NamedBlobRetirementHandler(String namespace, NamedBlobDb namedBlobDb, Router router, ClusterMap clusterMap,
      QuotaManager quotaManager, MetricRegistry registry) {
    this.namespace = namespace;
    this.namedBlobDb = namedBlobDb;
    this.router = router;
    this.keyFactory = new BlobIdFactory(clusterMap);
    this.quotaManager = quotaManager;
    successCount = registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "SuccessCount"));
    busyCount = registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "BusyCount"));
    unsupportedCount = registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "UnsupportedCount"));
    conflictCount = registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "ConflictCount"));
    unreadableRootCount =
        registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "UnreadableRootCount"));
    childLimitCount = registry.counter(MetricRegistry.name(NamedBlobRetirementHandler.class, "ChildLimitCount"));
    processingTimeInMs =
        registry.histogram(MetricRegistry.name(NamedBlobRetirementHandler.class, "ProcessingTimeInMs"));
  }

  boolean matches(String account, String container) {
    return namespace.equals(account + "/" + container);
  }

  boolean matchesAuthorizedNamespace(RestRequest request) {
    Account account = (Account) request.getArgs().get(TARGET_ACCOUNT_KEY);
    Container container = (Container) request.getArgs().get(TARGET_CONTAINER_KEY);
    return account != null && container != null && matches(account.getName(), container.getName());
  }

  void handle(RestRequest request, NamedBlobPath path, Callback<Void> callback) throws RestServiceException {
    if (!matches(path.getAccountName(), path.getContainerName()) || !matchesAuthorizedNamespace(request)
        || request.getArgs().containsKey(RestUtils.Headers.BLOB_ID)) {
      throw new RestServiceException("Named DELETE path does not match the authorized retirement target",
          RestServiceErrorCode.BadRequest);
    }
    if (request.getRestMethod() != RestMethod.DELETE || request.getArgs().containsKey(S3_BATCH_DELETE_SUBREQUEST)
        || request.getArgs().containsKey(DATASET_DELETE_ENABLED) || RestUtils.isDatasetVersionQueryEnabled(request.getArgs())
        || (RestUtils.isS3Request(request) && request.getArgs().containsKey("versionId"))) {
      unsupportedCount.inc();
      throw new RestServiceException("Only single-object named DELETE is supported in the retirement namespace",
          RestServiceErrorCode.NotAllowed);
    }
    if (namedBlobDb == null) {
      throw new RestServiceException("Named retirement is unavailable", RestServiceErrorCode.ServiceUnavailable);
    }
    Container container = (Container) request.getArgs().get(TARGET_CONTAINER_KEY);
    try {
      worker.execute(() -> {
        long startTime = System.nanoTime();
        Exception failure = null;
        try {
          QuotaChargeCallback charge = QuotaUtils.buildQuotaChargeCallback(request, quotaManager, false);
          namedBlobDb.retire(container, path.getBlobName(), keyFactory,
              (root, limit) -> loadChildren(root, limit, request, charge));
          successCount.inc();
        } catch (Exception e) {
          failure = e;
          if (e instanceof RestServiceException
              && ((RestServiceException) e).getErrorCode() == RestServiceErrorCode.Conflict) {
            conflictCount.inc();
          }
        } finally {
          processingTimeInMs.update(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTime));
        }
        callback.onCompletion(null, failure);
      });
    } catch (RejectedExecutionException e) {
      if (worker.isShutdown()) {
        throw new RestServiceException("Named retirement worker is stopped", e, RestServiceErrorCode.ServiceUnavailable);
      }
      busyCount.inc();
      throw new RestServiceException("Named retirement worker is busy", e, RestServiceErrorCode.NamedBlobRetirementBusy);
    }
  }

  private List<StoreKey> loadChildren(StoreKey root, int limit, RestRequest request, QuotaChargeCallback charge)
      throws Exception {
    GetBlobOptions options = new GetBlobOptionsBuilder().operationType(GetBlobOptions.OperationType.BlobChunkIds)
        .maxChunkIds(limit).bypassNotFoundCache(true).getOption(GetOption.Include_Expired_Blobs).restRequest(request)
        .build();
    // The raw-ID overload cannot resolve the name again or invoke named DELETE conversion.
    Future<GetBlobResult> read = router.getBlob(root.getID(), options, null, charge);
    try {
      GetBlobResult result = read.get();
      if (result != null && result.getBlobDataChannel() != null) {
        result.getBlobDataChannel().close();
        throw new RestServiceException("Named retirement requires metadata only", RestServiceErrorCode.Conflict);
      }
      return result == null ? null : result.getBlobChunkIds();
    } catch (ExecutionException e) {
      Throwable failure = e.getCause();
      if (failure instanceof RouterException) {
        RouterErrorCode code = ((RouterException) failure).getErrorCode();
        if (code == RouterErrorCode.BlobTooLarge) {
          childLimitCount.inc();
          throw new RestServiceException("Named retirement exceeds its child limit", failure,
              RestServiceErrorCode.Conflict);
        }
        if (code == RouterErrorCode.TooManyRequests) {
          throw new RestServiceException("Named retirement metadata read exceeded quota", failure,
              RestServiceErrorCode.TooManyRequests);
        }
      }
      // Storage absence does not prove that the name is absent (S3 maps NotFound to success).
      unreadableRootCount.inc();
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
