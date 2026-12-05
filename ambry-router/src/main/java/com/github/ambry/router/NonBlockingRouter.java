/*
 * Copyright 2016 LinkedIn Corp. All rights reserved.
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
package com.github.ambry.router;

import com.github.ambry.account.AccountService;
import com.github.ambry.clustermap.ClusterMap;
import com.github.ambry.clustermap.DataNodeId;
import com.github.ambry.commons.AmbryCache;
import com.github.ambry.commons.BlobId;
import com.github.ambry.commons.Callback;
import com.github.ambry.commons.CallbackUtils;
import com.github.ambry.commons.ResponseHandler;
import com.github.ambry.config.RouterConfig;
import com.github.ambry.frontend.IdConverter;
import com.github.ambry.frontend.IdConverterFactory;
import com.github.ambry.frontend.NamedBlobPath;
import com.github.ambry.frontend.Operations;
import com.github.ambry.messageformat.BlobInfo;
import com.github.ambry.messageformat.BlobProperties;
import com.github.ambry.network.NetworkClient;
import com.github.ambry.network.NetworkClientFactory;
import com.github.ambry.notification.NotificationSystem;
import com.github.ambry.protocol.GetOption;
import com.github.ambry.quota.QuotaChargeCallback;
import com.github.ambry.repair.RepairRequestsDb;
import com.github.ambry.repair.RepairRequestsDbFactory;
import com.github.ambry.rest.RequestPath;
import com.github.ambry.rest.RestRequest;
import com.github.ambry.rest.RestServiceException;
import com.github.ambry.rest.RestUtils;
import com.github.ambry.store.StoreKey;
import com.github.ambry.utils.Time;
import com.github.ambry.utils.Utils;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntConsumer;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.github.ambry.rest.RestUtils.*;


/**
 * Streaming, non-blocking router implementation for Ambry.
 */
public class NonBlockingRouter implements Router {
  static final int SHUTDOWN_WAIT_MS = 10 * Time.MsPerSec;
  static final AtomicInteger correlationIdGenerator = new AtomicInteger(0);
  private static final Logger logger = LoggerFactory.getLogger(NonBlockingRouter.class);
  static final int UNKNOWN_DELETE_CHUNK_COUNT = -1;
  private static final int NOT_FOUND_DELETE_CHUNK_COUNT = -2;
  final AtomicBoolean isOpen = new AtomicBoolean(true);
  private final ArrayList<OperationController> ocList;
  private final BackgroundDeleter backgroundDeleter;
  private final int ocCount;
  // Shared with the operation managers.
  private final RouterConfig routerConfig;
  private final NonBlockingRouterMetrics routerMetrics;
  private final KeyManagementService kms;
  private final CryptoJobHandler cryptoJobHandler;
  // Resources that need to be shut down when the router does.
  private final List<Closeable> resourcesToClose;
  private final AtomicInteger currentBackgroundOperationsCount = new AtomicInteger(0);
  private static final int cacheMaxLimit = 1000;
  // Cache to store blob IDs which were not found in servers recently.
  private final Cache<String, Boolean> notFoundCache;
  private final AmbryCache blobMetadataCache;

  public final AtomicInteger currentOperationsCount = new AtomicInteger(0);

  private RepairRequestsDb repairRequestsDb = null;
  private IdConverter idConverter = null;
  private final ClusterMap clusterMap;

  /**
   * Constructs a NonBlockingRouter.
   *
   * @param routerConfig          the configs for the router.
   * @param routerMetrics         the metrics for the router.
   * @param networkClientFactory  the {@link NetworkClientFactory} used by the {@link OperationController} to create
   *                              instances of {@link NetworkClient}.
   * @param notificationSystem    the notification system to use to notify about blob creations and deletions.
   * @param clusterMap            the cluster map for the cluster.
   * @param kms                   {@link KeyManagementService} to assist in fetching container keys for encryption or
   *                              decryption
   * @param cryptoService         {@link CryptoService} to assist in encryption or decryption
   * @param cryptoJobHandler      {@link CryptoJobHandler} to assist in the execution of crypto jobs
   * @param accountService        the {@link AccountService} to use.
   * @param time                  the time instance.
   * @param defaultPartitionClass the default partition class to choose partitions from (if none is found in the
   *                              container config). Can be {@code null} if no affinity is required for the puts for
   *                              which the container contains no partition class hints.
   * @param idConverterFactory    the {@link IdConverterFactory} used to create the {@link IdConverter}
   * @throws IOException                  if the OperationController could not be successfully created.
   * @throws ReflectiveOperationException if the OperationController could not be successfully created.
   * @oaran repairRequestsDbFactory the {@link RepairRequestsDbFactory} use to create the {@link RepairRequestsDb}
   */
  public NonBlockingRouter(RouterConfig routerConfig, RepairRequestsDbFactory repairRequestsDbFactory,
      NonBlockingRouterMetrics routerMetrics, NetworkClientFactory networkClientFactory,
      NotificationSystem notificationSystem, ClusterMap clusterMap, KeyManagementService kms,
      CryptoService cryptoService, CryptoJobHandler cryptoJobHandler, AccountService accountService, Time time,
      String defaultPartitionClass, AmbryCache blobMetadataCache, IdConverterFactory idConverterFactory)
      throws IOException, ReflectiveOperationException {
    this.routerConfig = routerConfig;
    this.routerMetrics = routerMetrics;
    this.clusterMap = clusterMap;
    ResponseHandler responseHandler = new ResponseHandler(clusterMap);
    this.kms = kms;
    this.cryptoJobHandler = cryptoJobHandler;
    /*
     * Initialize blobMetadata cache before the operation controllers
     * as it will be passed further down.
     */
    this.blobMetadataCache = blobMetadataCache;
    ocCount = routerConfig.routerScalingUnitCount;
    ocList = new ArrayList<>();
    for (int i = 0; i < ocCount; i++) {
      ocList.add(
          Utils.getObj(routerConfig.operationController, Integer.toString(i), defaultPartitionClass, accountService,
              networkClientFactory, clusterMap, routerConfig, responseHandler, notificationSystem, routerMetrics, kms,
              cryptoService, cryptoJobHandler, time, this));
    }
    backgroundDeleter =
        new BackgroundDeleter(accountService, networkClientFactory, clusterMap, routerConfig, responseHandler,
            notificationSystem, routerMetrics, kms, cryptoService, cryptoJobHandler, time, this);
    ocList.add(backgroundDeleter);
    ocList.forEach(OperationController::start);
    routerMetrics.initializeNumActiveOperationsMetrics(currentOperationsCount, currentBackgroundOperationsCount,
        backgroundDeleter.getConcurrentBackgroundDeleteOperationCount());
    resourcesToClose = new ArrayList<>();
    // Store the blob IDs which were not found in server nodes. This would avoid querying servers again and help in reducing the load.
    // Set the expiration time (routerConfig.routerNotFoundCacheTtlInMs) to 0 to disable the notFoundCache.
    notFoundCache = CacheBuilder.newBuilder()
        .maximumSize(cacheMaxLimit)
        .expireAfterWrite(routerConfig.routerNotFoundCacheTtlInMs, TimeUnit.MILLISECONDS)
        .recordStats()
        .build();
    routerMetrics.initializeNotFoundCacheMetrics(notFoundCache);
    routerMetrics.initializeQuotaOCMetrics(ocList);

    // create the RepairRequestsDb if repairRequestsDbFactory is not null.
    if (repairRequestsDbFactory != null) {
      try {
        repairRequestsDb = repairRequestsDbFactory.getRepairRequestsDb();
        logger.info("RepairRequests: open the db data source {}.", repairRequestsDb);
      } catch (Exception e) {
        logger.error("RepairRequests: Cannot connect to the RepairRequestsDB. ", e);
      }
    }
    if (idConverterFactory != null) {
      idConverter = idConverterFactory.getIdConverter();
    }
  }

  /**
   * Constructs a NonBlockingRouter.
   * @param routerConfig the configs for the router.
   * @param routerMetrics the metrics for the router.
   * @param networkClientFactory the {@link NetworkClientFactory} used by the {@link OperationController} to create
   *                             instances of {@link NetworkClient}.
   * @param notificationSystem the notification system to use to notify about blob creations and deletions.
   * @param clusterMap the cluster map for the cluster.
   * @param kms {@link KeyManagementService} to assist in fetching container keys for encryption or decryption
   * @param cryptoService {@link CryptoService} to assist in encryption or decryption
   * @param cryptoJobHandler {@link CryptoJobHandler} to assist in the execution of crypto jobs
   * @param accountService the {@link AccountService} to use.
   * @param time the time instance.
   * @param defaultPartitionClass the default partition class to choose partitions from (if none is found in the
   *                              container config). Can be {@code null} if no affinity is required for the puts for
   *                              which the container contains no partition class hints.
   * @throws IOException if the OperationController could not be successfully created.
   * @throws ReflectiveOperationException if the OperationController could not be successfully created.
   */
  public NonBlockingRouter(RouterConfig routerConfig, NonBlockingRouterMetrics routerMetrics,
      NetworkClientFactory networkClientFactory, NotificationSystem notificationSystem, ClusterMap clusterMap,
      KeyManagementService kms, CryptoService cryptoService, CryptoJobHandler cryptoJobHandler,
      AccountService accountService, Time time, String defaultPartitionClass, AmbryCache blobMetadataCache)
      throws IOException, ReflectiveOperationException {
    this(routerConfig, null, routerMetrics, networkClientFactory, notificationSystem, clusterMap, kms, cryptoService,
        cryptoJobHandler, accountService, time, defaultPartitionClass, blobMetadataCache, null);
  }

  /**
   * @return cache used to store IDs of blobs recently not found in server. Used only in tests.
   */
  Cache<String, Boolean> getNotFoundCache() {
    return notFoundCache;
  }

  /**
   * Returns an instance of blob metadata cache.
   * @return Returns an instance of blobMetadata cache
   */
  public AmbryCache getBlobMetadataCache() {
    return blobMetadataCache;
  }

  /**
   * Returns the {@link RepairRequestsDb}
   * @return Returns the repair requests db.
   */
  public RepairRequestsDb getRepairRequestsDb() {
    return repairRequestsDb;
  }

  /**
   * Completes a router operation by invoking the {@code callback} and setting the {@code futureResult} with
   * {@code operationResult} (if any) and {@code exception} (if any).
   * @param <T> the type of the operation result, which depends on the kind of operation.
   * @param futureResult the {@link FutureResult} that needs to be set.
   * @param callback that {@link Callback} that needs to be invoked. Can be null.
   * @param operationResult the result of the operation (if any).
   * @param exception {@link Exception} encountered while performing the operation (if any).
   */
  <T> void completeOperation(FutureResult<T> futureResult, Callback<T> callback, T operationResult,
      Exception exception) {
    completeOperation(futureResult, callback, operationResult, exception, true);
  }

  /**
   * Completes a router operation by invoking the {@code callback} and setting the {@code futureResult} with
   * {@code operationResult} (if any) and {@code exception} (if any).
   * @param <T> the type of the operation result, which depends on the kind of operation.
   * @param futureResult the {@link FutureResult} that needs to be set. Can be null.
   * @param callback that {@link Callback} that needs to be invoked. Can be null.
   * @param operationResult the result of the operation (if any).
   * @param exception {@link Exception} encountered while performing the operation (if any).
   * @param decrementOperationsCount if {@code true}, decrements current outstanding operations count.
   */
  <T> void completeOperation(FutureResult<T> futureResult, Callback<T> callback, T operationResult, Exception exception,
      boolean decrementOperationsCount) {
    if (decrementOperationsCount) {
      currentOperationsCount.decrementAndGet();
    }
    try {
      if (futureResult != null) {
        futureResult.done(operationResult, exception);
      }
      if (callback != null) {
        callback.onCompletion(operationResult, exception);
      }
    } catch (Exception e) {
      logger.error("Exception caught during future and callback completion", e);
    }
  }

  /**
   * Returns {@code true} if the input blobId may refer to a metadata blob, otherwise {@code false}.
   * The method will return {@code false} only for V5 and later blobs where the BlobDataType is available.
   * @param blobId the blobId to check.
   * @return boolean indicating whether the blob may be metadata.
   */
  static boolean isMaybeMetadataBlob(String blobId) {
    try {
      BlobId.BlobDataType dataType = BlobId.getBlobDataType(blobId);
      return (dataType == null || dataType == BlobId.BlobDataType.METADATA);
    } catch (Exception ex) {
      logger.error("Unexpected error getting blob data type for blobId {}", blobId, ex);
      return true;
    }
  }

  /**
   * Add a resource to close when the router shuts down.
   * @param resource the resource that needs closing.
   */
  void addResourceToClose(Closeable resource) {
    resourcesToClose.add(resource);
  }

  /**
   * Returns an {@link OperationController}
   * @return a randomly picked {@link OperationController} from the list of OperationControllers.
   */
  private OperationController getOperationController() {
    return ocList.get(ThreadLocalRandom.current().nextInt(ocCount));
  }

  /**
   * Requests for the blob data asynchronously with user-set {@link GetBlobOptions} and invokes the {@link Callback}
   * when the request completes.
   *
   * @param blobIdStr           The ID of the blob for which blob data is requested.
   * @param options             The options associated with the request. This cannot be null.
   * @param callback            The callback which will be invoked on the completion of the request.
   * @param quotaChargeCallback {@link QuotaChargeCallback} object.
   * @return A future that would eventually contain a {@link GetBlobResult} that can contain either the
   * {@link BlobInfo}, the {@link ReadableStreamChannel} containing the blob data, or both.
   */
  @Override
  public Future<GetBlobResult> getBlob(String blobIdStr, GetBlobOptions options, final Callback<GetBlobResult> callback,
      QuotaChargeCallback quotaChargeCallback) {
    final FutureResult<GetBlobResult> futureResult = new FutureResult<>();
    getBlobHelper(blobIdStr, options, callback, quotaChargeCallback, futureResult);
    return futureResult;
  }

  @Override
  public Future<GetBlobResult> getBlob(RestRequest restRequest, String blobIdStr, GetBlobOptions options,
      final Callback<GetBlobResult> callback, QuotaChargeCallback quotaChargeCallback) {
    // If blobIdStr is missing, resolve it first via idConverter
    final FutureResult<GetBlobResult> futureResult = new FutureResult<>();
    if (restRequest != null) {
      idConverter.convert(restRequest, blobIdStr).whenComplete((convertedId, exception) -> {
        if (exception != null) {
          // Skip decrement: only getBlobHelper increments, and we never reached it.
          completeOperation(futureResult, callback, null, (Exception) exception, false);
        } else {
          // Metadata says the blob exists. Translate storage BlobDoesNotExist to
          // AmbryUnavailable so clients retry (503) instead of getting 404.
          FutureResult<GetBlobResult> innerFuture = new FutureResult<>();
          Callback<GetBlobResult> wrappedCallback = (result, e) -> {
            Exception translated = translateNamedBlobMissingInStorage(convertedId, e);
            futureResult.done(result, translated);
            if (callback != null) {
              callback.onCompletion(result, translated);
            }
          };
          getBlobHelper(convertedId, options, wrappedCallback, quotaChargeCallback, innerFuture);
        }
      });
    }
    // Direct path when blobIdStr is already provided
    return futureResult;
  }

  /**
   * Translate {@link RouterErrorCode#BlobDoesNotExist} to {@link RouterErrorCode#AmbryUnavailable}
   * (retryable 503, not authoritative 404). Other exceptions pass through.
   */
  private Exception translateNamedBlobMissingInStorage(String resolvedBlobId, Exception e) {
    if (e instanceof RouterException
        && ((RouterException) e).getErrorCode() == RouterErrorCode.BlobDoesNotExist) {
      routerMetrics.namedBlobMetadataExistsButStorageNotFoundCount.inc();
      if (!routerConfig.routerNamedBlobTranslateNotFoundToUnavailableEnabled) {
        return e;
      }
      logger.warn("Named blob metadata exists but storage returned BlobNotFound for blob {}; "
          + "translating to AmbryUnavailable (retryable 503)", resolvedBlobId);
      return new RouterException(
          "Named blob metadata exists but storage returned BlobNotFound for the resolved blob ID.",
          RouterErrorCode.AmbryUnavailable);
    }
    return e;
  }

  private void getBlobHelper(String blobIdStr, GetBlobOptions options, Callback<GetBlobResult> callback,
      QuotaChargeCallback quotaChargeCallback, FutureResult<GetBlobResult> futureResult) {
    if (blobIdStr == null || options == null) {
      throw new IllegalArgumentException("blobId or options must not be null");
    }
    currentOperationsCount.incrementAndGet();
    GetBlobOptionsInternal internalOptions =
        new GetBlobOptionsInternal(options, options.getOperationType() == GetBlobOptions.OperationType.BlobChunkIds,
            routerMetrics.ageAtGet);
    routerMetrics.operationQueuingRate.mark();

    try {
      if (isOpen.get()) {
        if (notFoundCache.getIfPresent(blobIdStr) != null) {
          logger.info("Blob {} is known to be missing in servers", blobIdStr);
          RouterException routerException;
          if (options.getOperationType() == GetBlobOptions.OperationType.BlobInfo) {
            routerException = new RouterException("GetBlobInfoOperation failed because of BlobNotFound",
                RouterErrorCode.BlobDoesNotExist);
          } else {
            routerException = new RouterException("GetBlobOperation failed because of BlobNotFound",
                RouterErrorCode.BlobDoesNotExist);
          }
          completeOperation(futureResult, callback, null, routerException);
        } else {
          getOperationController().getBlob(blobIdStr, internalOptions,
              new BlobOperationCallbackWrapper<>(blobIdStr, (getBlobResult, exception) -> {
                futureResult.done(getBlobResult, exception);
                if (callback != null) {
                  callback.onCompletion(getBlobResult, exception);
                }
              }), quotaChargeCallback);
        }
      } else {
        boolean isEncrypted = false;
        try {
          isEncrypted = BlobId.isEncrypted(blobIdStr);
        } catch (IOException e) {
          logger.warn("Blob ID string is not valid", e);
        }
        RouterException routerException =
            new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
        completeGetBlobOperation(routerException, internalOptions, futureResult, callback, isEncrypted);
      }
    } catch (RouterException e) {
      completeGetBlobOperation(e, internalOptions, futureResult, callback, false);
    }
  }

  /**
   * Requests for a new blob to be put asynchronously and invokes the {@link Callback} when the request completes.
   *
   * @param restRequest    The {@link RestRequest} to put the blob.
   * @param blobProperties The properties of the blob. Note that the size specified in the properties is ignored. The
   *                       channel is consumed fully, and the size of the blob is the number of bytes read from it.
   * @param userMetadata   Optional user metadata about the blob. This can be null.
   * @param channel        The {@link ReadableStreamChannel} that contains the content of the blob.
   * @param options        The {@link PutBlobOptions} associated with the request. This cannot be null.
   * @param callback       The {@link Callback} which will be invoked on the completion of the request .
   * @return A future that would contain the BlobId eventually.
   */
  @Override
  public Future<String> putBlob(RestRequest restRequest, BlobProperties blobProperties, byte[] userMetadata,
      ReadableStreamChannel channel, PutBlobOptions options, Callback<String> callback,
      QuotaChargeCallback quotaChargeCallback) {
    if (blobProperties == null || channel == null || options == null) {
      throw new IllegalArgumentException("blobProperties, channel, or options must not be null");
    }
    if (userMetadata == null) {
      userMetadata = new byte[0];
    }
    currentOperationsCount.incrementAndGet();
    if (blobProperties.isEncrypted()) {
      routerMetrics.putEncryptedBlobOperationRate.mark();
    } else {
      routerMetrics.putBlobOperationRate.mark();
    }
    routerMetrics.operationQueuingRate.mark();
    FutureResult<String> futureResult = new FutureResult<>();

    Callback<String> wrappedCallback =
        restRequest != null ? createIdConverterCallbackForPutAndStitch(restRequest, blobProperties, futureResult, callback)
            : callback;
    if (isOpen.get()) {
      getOperationController().putBlob(blobProperties, userMetadata, channel, options, futureResult, wrappedCallback,
          quotaChargeCallback);
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      routerMetrics.operationDequeuingRate.mark();
      routerMetrics.onPutBlobError(routerException, blobProperties.isEncrypted(), false);
      completeOperation(futureResult, wrappedCallback, null, routerException);
    }
    // TODO: The futureResult is for getOperationController().putBlob.
    // However, if wrappedCallback fails, it returns something different.
    // It's acceptable to leave the current implementation as-is since futureResult is not used.
    // There are plans to refactor this later and move the ID converter logic out.
    return futureResult;
  }

  /**
   * Requests for a blob to be replicated asynchronously and returns a future that will eventually contain information
   * about whether the request succeeded or not.
   * @param blobId The ID of the blob to be replicated.
   * @param serviceId The service ID of the service replicating the blob. This can be null if unknown.
   * @param sourceDataNode The source {@link DataNodeId} to get the blob from.
   * @return A future that would contain information about whether the replicateBlob succeeded or not, eventually.
   */
  public CompletableFuture<Void> replicateBlob(String blobId, String serviceId, DataNodeId sourceDataNode) {
    CompletableFuture<Void> future = new CompletableFuture<>();
    replicateBlob(blobId, serviceId, sourceDataNode, CallbackUtils.fromCompletableFuture(future));
    return future;
  }

  /**
   * Requests for a new blob to be replicated on-demand asynchronously and invokes the {@link Callback} when the request completes.
   * @param blobId The ID of the blob to be replicated.
   * @param serviceId The service ID of the service replicating the blob. This can be null if unknown.
   * @param sourceDataNode The source {@link DataNodeId} to get the blob from.
   * @param callback The {@link Callback} which will be invoked on the completion of the request.
   * @return A future that would contain information about whether the replicateBlob succeeded or not, eventually.
   */
  public Future<Void> replicateBlob(String blobId, String serviceId, DataNodeId sourceDataNode,
      Callback<Void> callback) {
    if (blobId == null || sourceDataNode == null) {
      throw new IllegalArgumentException("blobId or sourceHost must not be null");
    }

    currentOperationsCount.incrementAndGet();
    routerMetrics.replicateBlobOperationRate.mark();
    routerMetrics.operationQueuingRate.mark();
    if (serviceId.equals(DeleteOperation.class.getSimpleName())) {
      routerMetrics.replicateBlobOperationOnDeleteRate.mark();
    } else if (serviceId.equals(TtlUpdateOperation.class.getSimpleName())) {
      routerMetrics.replicateBlobOperationOnTtlUpdateRate.mark();
    }

    FutureResult<Void> futureResult = new FutureResult<>();
    if (isOpen.get()) {
      getOperationController().replicateBlob(blobId, serviceId, sourceDataNode, futureResult, callback);
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      routerMetrics.operationDequeuingRate.mark();
      completeOperation(futureResult, callback, null, routerException);
    }
    return futureResult;
  }

  @Override
  public Future<String> stitchBlob(RestRequest restRequest, BlobProperties blobProperties, byte[] userMetadata, List<ChunkInfo> chunksToStitch,
      PutBlobOptions options, Callback<String> callback, QuotaChargeCallback quotaChargeCallback) {
    if (blobProperties == null || chunksToStitch == null) {
      throw new IllegalArgumentException("blobProperties or chunksToStitch must not be null");
    }
    if (userMetadata == null) {
      userMetadata = new byte[0];
    }
    currentOperationsCount.incrementAndGet();
    if (blobProperties.isEncrypted()) {
      routerMetrics.stitchEncryptedBlobOperationRate.mark();
    } else {
      routerMetrics.stitchBlobOperationRate.mark();
    }
    routerMetrics.operationQueuingRate.mark();
    FutureResult<String> futureResult = new FutureResult<>();
    Callback<String> wrappedCallback =
        restRequest != null && idConverter != null ? createIdConverterCallbackForPutAndStitch(restRequest,
            blobProperties, futureResult, callback) : callback;
    if (isOpen.get()) {
      getOperationController().stitchBlob(blobProperties, userMetadata, chunksToStitch, options, futureResult, wrappedCallback,
          quotaChargeCallback);
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      routerMetrics.operationDequeuingRate.mark();
      routerMetrics.onPutBlobError(routerException, blobProperties.isEncrypted(), true);
      completeOperation(futureResult, wrappedCallback, null, routerException);
    }
    // TODO: The futureResult is for getOperationController().stitchBlob.
    // However, if wrappedCallback fails, it returns something different.
    // It's acceptable to leave the current implementation as-is since futureResult is not used.
    // There are plans to refactor this later and move the ID converter logic out.
    return futureResult;
  }

  /**
   * Requests for a blob to be deleted asynchronously and invokes the {@link Callback} when the request completes.
   *
   * @param restRequest The {@link RestRequest} to delete the blob.
   * @param blobId      The ID of the blob that needs to be deleted.
   * @param serviceId   The service ID of the service deleting the blob. This can be null if unknown.
   * @param callback    The {@link Callback} which will be invoked on the completion of a request.
   * @return A future that would contain information about whether the deletion succeeded or not, eventually.
   */
  @Override
  public Future<Void> deleteBlob(RestRequest restRequest, String blobId, String serviceId, Callback<Void> callback,
      QuotaChargeCallback quotaChargeCallback) {
    FutureResult<Void> futureResult = new FutureResult<>();
    if (restRequest == null) {
      if (blobId == null) {
        throw new IllegalArgumentException("blobId must not be null");
      }
      proceedWithDelete(blobId, serviceId, callback, futureResult, quotaChargeCallback, null);
    } else {
      try {
        String blobIdStr = getRequestPath(restRequest).getOperationOrBlobId(true);

        // Convert asynchronously and proceed once blobId is available
        idConverter.convert(restRequest, blobIdStr, null, new Callback<String>() {
          @Override
          public void onCompletion(String convertedBlobId, Exception exception) {
            if (exception != null) {
              callback.onCompletion(null, exception);
            } else {
              List<String> blobIds = Arrays.stream(convertedBlobId.split(",")).collect(Collectors.toList());
              boolean observeChunks = observesNamedDelete(blobIdStr);
              if (blobIds.size() == 1) {
                proceedWithDelete(blobIds.get(0), serviceId, callback, futureResult, quotaChargeCallback,
                    observeChunks ? new NamedDeleteChunkShadow(1) : null);
              } else {
                Function<Exception, Exception> allowNotFound = ex -> ex != null && ex instanceof RouterException
                    && ((RouterException) ex).getErrorCode() == RouterErrorCode.BlobDoesNotExist ? null : ex;

                BatchOperationCallbackTracker tracker =
                    new BatchOperationCallbackTracker(blobIds, futureResult, callback, quotaChargeCallback,
                        allowNotFound, NonBlockingRouter.this);
                NamedDeleteChunkShadow shadow = observeChunks ? new NamedDeleteChunkShadow(blobIds.size()) : null;
                for (String blobId : blobIds) {
                  proceedWithDelete(blobId, serviceId, tracker.getCallback(blobId),
                      BatchOperationCallbackTracker.DUMMY_FUTURE, quotaChargeCallback, shadow);
                }
              }
            }
          }
        });
        return futureResult; // Return early since we're waiting for the async operation
      } catch (Exception e) {
        callback.onCompletion(null, e);
        return futureResult;
      }
    }
    return futureResult;
  }

  private boolean observesNamedDelete(String path) {
    String namespace = routerConfig.routerNamedDeleteChunkShadowNamespace;
    if (namespace.isEmpty() || !RequestPath.matchesOperation(path, Operations.NAMED_BLOB)) {
      return false;
    }
    try {
      NamedBlobPath namedPath = NamedBlobPath.parse(path, Collections.emptyMap());
      return namespace.equals(namedPath.getAccountName() + "/" + namedPath.getContainerName());
    } catch (RestServiceException e) {
      return false;
    }
  }

  private String removeLeadingSlashIfNeeded(String blobId) {
    return blobId.startsWith("/") ? blobId.substring(1) : blobId;
  }

  /**
   * Helper method to perform delete once the blob Id is available.
   */
  private void proceedWithDelete(String blobId, String serviceId, Callback<Void> callback,
      FutureResult<Void> futureResult, QuotaChargeCallback quotaChargeCallback, NamedDeleteChunkShadow shadow) {
    currentOperationsCount.incrementAndGet();
    routerMetrics.deleteBlobOperationRate.mark();
    routerMetrics.operationQueuingRate.mark();

    if (blobId == null) {
      throw new IllegalArgumentException("blobId must not be null");
    }

    if (isOpen.get()) {
      if (notFoundCache.getIfPresent(blobId) != null) {
        // If we know that blob doesn't exist, complete the operation
        logger.info("Blob {} is known to be missing in servers", blobId);
        RouterException routerException =
            new RouterException("DeleteOperation failed because of BlobNotFound", RouterErrorCode.BlobDoesNotExist);
        if (shadow != null) {
          shadow.record(NOT_FOUND_DELETE_CHUNK_COUNT);
        }
        completeOperation(futureResult, callback, null, routerException);
      } else {
        // Can skip attemptChunkDeletes if we can determine this is not a metadata blob
        boolean attemptChunkDeletes = isMaybeMetadataBlob(blobId);
        Callback<Void> deleteCallback = shadow == null ? new BlobOperationCallbackWrapper<>(blobId, callback)
            : new NamedDeleteChunkCallback(blobId, callback, shadow);
        getOperationController().deleteBlob(blobId, serviceId, futureResult, deleteCallback, attemptChunkDeletes,
            quotaChargeCallback);
        if (!attemptChunkDeletes) {
          routerMetrics.skippedGetBlobCount.inc();
        }
      }
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      routerMetrics.operationDequeuingRate.mark();
      routerMetrics.onDeleteBlobError(routerException);
      if (shadow != null) {
        shadow.record(UNKNOWN_DELETE_CHUNK_COUNT);
      }
      completeOperation(futureResult, callback, null, routerException);
    }
  }

  /**
   * Requests for a blob to be undeleted asynchronously and invokes the {@link Callback} when the request completes.
   * @param blobId The ID of the blob that needs to be undeleted.
   * @param serviceId The service ID of the service undeleting the blob. This can be null if unknown.
   * @param callback The {@link Callback} which will be invoked on the completion of a request.
   * @return A future that would contain information about whether the undelete succeeded or not, eventually.
   */
  @Override
  public Future<Void> undeleteBlob(String blobId, String serviceId, Callback<Void> callback,
      QuotaChargeCallback quotaChargeCallback) {
    if (blobId == null) {
      throw new IllegalArgumentException("blobId must not be null");
    }
    currentOperationsCount.incrementAndGet();
    routerMetrics.undeleteBlobOperationRate.mark();
    routerMetrics.operationQueuingRate.mark();
    FutureResult<Void> futureResult = new FutureResult<>();
    if (isOpen.get()) {
      if (notFoundCache.getIfPresent(blobId) != null) {
        // If we know that blob doesn't exist, complete the operation.
        logger.info("Blob {} is known to be missing in servers", blobId);
        RouterException routerException =
            new RouterException("UndeleteOperation failed because of BlobNotFound", RouterErrorCode.BlobDoesNotExist);
        completeOperation(futureResult, callback, null, routerException);
      } else {
        getOperationController().undeleteBlob(blobId, serviceId, futureResult,
            new BlobOperationCallbackWrapper<>(blobId, callback), quotaChargeCallback);
      }
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      routerMetrics.operationDequeuingRate.mark();
      routerMetrics.onUndeleteBlobError(routerException);
      completeOperation(futureResult, callback, null, routerException);
    }
    return futureResult;
  }

  /**
   * Requests that a blob's TTL be updated asynchronously and returns a future that will eventually contain information
   * about whether the request succeeded or not.
   * There are 3 primary flows based on blob type and request path:
   *
   * 1. Named Blob TTL Update (RestMethod: PUT)
   *    - RequestPath: updateTtl
   *    - Input: /named/*
   *    - Flow:
   *        -> IdConverter: generates BlobId = /AAY*, adds version
   *        -> router.ttlUpdate
   *        -> RequestPath: updateTtl
   *        -> Input: /AAY*
   *        -> IdConverter (version present): triggers updateBlobTtlAndStateToReady
   *
   * 2. Regular Blob TTL Update (RestMethod: PUT)
   *    - RequestPath: updateTtl
   *    - Input: /AAY*
   *    - Flow:
   *        -> IdConverter: strips slash and extension
   *        -> router.ttlUpdate
   *        -> RequestPath: updateTtl
   *        -> Input: AAY*
   *        -> IdConverter: strips again
   *
   * 3. Put/Stitch Permanent Named Blob (RestMethod: PUT)
   *    - RequestPath: /named/*
   *    - Input: null
   *    - Flow:
   *        -> IdConverter: generates BlobId = /AAY*, adds version
   *        -> (first idConverter is skipped)
   *        -> Strips slash and extension
   *        -> router.ttlUpdate
   *        -> RequestPath: /named/*
   *        -> Input: AAY*
   *        -> IdConverter (version present): triggers updateBlobTtlAndStateToReady
   * @param restRequest The {@link RestRequest} of updateBlobTtl
   * @param blobId      The ID of the blob that needs its TTL updated.
   * @param serviceId   The service ID of the service updating the blob. This can be null if unknown.
   * @param expiresAtMs The new expiry time (in ms) of the blob. Using {@link Utils#Infinite_Time} makes the blob
   *                    permanent
   * @param callback    The {@link Callback} which will be invoked on the completion of a request.
   * @return A future that would contain information about whether the update succeeded or not, eventually.
   */
  @Override
  public Future<Void> updateBlobTtl(RestRequest restRequest, String blobId, String serviceId, long expiresAtMs,
      Callback<Void> callback, QuotaChargeCallback quotaChargeCallback) {
    FutureResult<Void> futureResult = new FutureResult<>();
    Callback<String> stringCallback = (result, exception) -> {
      callback.onCompletion(null, exception);
    };
    //!RequestPath.matchesOperation(blobId, Operations.NAMED_BLOB)
    //&& RestUtils.getRequestPath(restRequest).matchesOperation(Operations.NAMED_BLOB)
    //which means already go through id converter once. (put and stitch named blob first phase with short ttl)
    if (restRequest == null || !RequestPath.matchesOperation(blobId, Operations.NAMED_BLOB)
        && RestUtils.getRequestPath(restRequest).matchesOperation(Operations.NAMED_BLOB)) {
      proceedWithTtlUpdate(blobId, serviceId, expiresAtMs, restRequest, stringCallback, callback, futureResult,
          quotaChargeCallback);
    } else {
      try {
        idConverter.convert(restRequest, blobId, null, (convertedBlobId, exception) -> {
          if (exception != null) {
            stringCallback.onCompletion(null, exception);
          } else {
            proceedWithTtlUpdate(convertedBlobId, serviceId, expiresAtMs, restRequest, stringCallback, callback,
                futureResult, quotaChargeCallback);
          }
        });
      } catch (Exception e) {
        callback.onCompletion(null, e);
      }
    }
    return futureResult;
  }

  /**
   * Helper method to perform TTL update once blobId is available
   */
  private void proceedWithTtlUpdate(String blobId, String serviceId, long expiresAtMs,
      RestRequest restRequest, Callback<String> stringCallback,
      Callback<Void> originalCallback, FutureResult<Void> futureResult, QuotaChargeCallback quotaChargeCallback) {

    if (blobId == null) {
      throw new IllegalArgumentException("blobId must not be null");
    }

    blobId = RestUtils.stripSlashAndExtensionFromId(blobId);

    Callback<Void> wrappedCallback = (restRequest != null)
        ? createIdConverterCallbackForTtlUpdate(restRequest, blobId, futureResult, stringCallback)
        : originalCallback;

    currentOperationsCount.incrementAndGet();
    routerMetrics.updateBlobTtlOperationRate.mark();
    routerMetrics.operationQueuingRate.mark();

    if (isOpen.get()) {
      if (notFoundCache.getIfPresent(blobId) != null) {
        logger.info("Blob {} is known to be missing in servers", blobId);
        RouterException routerException =
            new RouterException("TtlUpdateOperation failed because of BlobNotFound", RouterErrorCode.BlobDoesNotExist);
        completeOperation(futureResult, wrappedCallback, null, routerException);
      } else {
        getOperationController().updateBlobTtl(blobId, serviceId, expiresAtMs, futureResult,
            new BlobOperationCallbackWrapper<>(blobId, wrappedCallback), quotaChargeCallback);
      }
    } else {
      RouterException routerException =
          new RouterException("Cannot accept operation because Router is closed", RouterErrorCode.RouterClosed);
      completeUpdateBlobTtlOperation(routerException, futureResult, wrappedCallback);
    }
  }

  @Override
  public RouterConfig getRouterConfig() {
    return routerConfig;
  }

  /**
   * Initiated deletes of the blobIds in the given list of ids via the {@link BackgroundDeleter}
   * @param deleteRequests the list of {@link BackgroundDeleteRequest}s to execute.
   */
  void initiateBackgroundDeletes(List<BackgroundDeleteRequest> deleteRequests) {
    for (BackgroundDeleteRequest deleteRequest : deleteRequests) {
      // Without this guard a malformed request would re-throw every poll cycle, leaving the
      // backgroundDeleteRequests list never cleared and currentOperationsCount /
      // currentBackgroundOperationsCount leaking phantom in-flight operations.
      boolean submitted = false;
      String blobId = null;
      currentOperationsCount.incrementAndGet();
      currentBackgroundOperationsCount.incrementAndGet();
      try {
        blobId = deleteRequest.getBlobId();
        // The inline callback below decrements currentBackgroundOperationsCount only when the
        // delete operation actually completes (success / async failure / timeout). It is wired to
        // a DeleteOperation that the delete manager registers on the LAST line of
        // submitDeleteBlobOperation. If deleteBlob throws a RuntimeException before that
        // registration, the operation is never created and the callback can never fire — both
        // counters would leak permanently. The finally block below rolls them back in that case.
        backgroundDeleter.deleteBlob(blobId, deleteRequest.getServiceId(), new FutureResult<>(),
            (Void result, Exception exception) -> {
              if (exception != null) {
                logger.error("Background delete operation failed with exception", exception);
              }
              currentBackgroundOperationsCount.decrementAndGet();
            }, false, deleteRequest.getQuotaChargeCallback());
        submitted = true;
      } catch (RuntimeException e) {
        routerMetrics.backgroundDeleterSubmitFailureCount.inc();
        logger.error("Skipping malformed background delete request for blobId={}", blobId, e);
      } finally {
        // submitted=true means deleteBlob returned without throwing, so either the callback
        // already fired (RouterException routed via completeOperation) or a DeleteOperation is
        // registered and the manager's poll loop will fire it. In both cases counter decrement
        // is the callback's job. submitted=false means we threw before the callback could ever
        // be reached, so we own the rollback here.
        if (!submitted) {
          decrementBackgroundDeleteRouterCounters();
        }
      }
    }
  }

  /**
   * Initiate the deletes of the data chunks associated with this blobId, if this blob turns out to be a composite
   * blob. Note that this causes the rate of gets to increase at the servers.
   * @param blobIdStr the original string of a {@link BlobId} which associated with the possibly composite blob.
   * @param serviceId the service ID associated with the original delete request.
   * @param quotaChargeCallback {@link QuotaChargeCallback} object for performing quota compliance checks.
   * @param chunkCount optional observer of the result of the existing metadata read.
   */
  void initiateChunkDeletesIfAny(final String blobIdStr, final String serviceId,
      final QuotaChargeCallback quotaChargeCallback, IntConsumer chunkCount) throws RouterException {
    Callback<GetBlobResult> callback = (GetBlobResult result, Exception exception) -> {
      int observedCount = UNKNOWN_DELETE_CHUNK_COUNT;
      if (exception != null) {
        if (chunkCount != null) {
          observedCount = failedDeleteChunkCount(exception);
        }
        // It is expected that these requests will not always succeed. For example, this may have been triggered by a
        // duplicate delete and the blob could have already been hard deleted, so the deserialization can fail, or the
        // blob could have been garbage collected and not found at all and so on.
        logger.trace("Encountered exception when attempting to get chunks of a possibly composite deleted blob {} ",
            blobIdStr, exception);
      } else if (result == null || result.getBlobDataChannel() != null) {
        logger.error("Unexpected result returned by background get operation to fetch chunk ids.");
      } else if (result.getBlobChunkIds() != null) {
        List<StoreKey> blobChunkIds = result.getBlobChunkIds();
        List<BackgroundDeleteRequest> deleteRequests = new ArrayList<>(blobChunkIds.size());
        for (StoreKey storeKey : blobChunkIds) {
          if (storeKey == null) {
            routerMetrics.backgroundDeleterNullChunkIdCount.inc();
            logger.error("Skipping null chunk id while initiating background deletes for parent blob {}", blobIdStr);
            continue;
          }
          logger.trace("Initiating delete of chunk blob: {}", storeKey);
          deleteRequests.add(new BackgroundDeleteRequest(storeKey, serviceId, quotaChargeCallback));
        }
        if (deleteRequests.size() == blobChunkIds.size()) {
          observedCount = blobChunkIds.size();
        }
        initiateBackgroundDeletes(deleteRequests);
        if (blobMetadataCache != null) {
          boolean deleteResult = blobMetadataCache.deleteObject(blobIdStr);
          logger.debug("[{}] Issued delete-metadata for blobId = {}, reason = Background delete operation, result = {}",
              blobMetadataCache.getCacheId(), blobIdStr, deleteResult);
        }
      } else {
        observedCount = 0;
      }
      currentBackgroundOperationsCount.decrementAndGet();
      if (chunkCount != null) {
        chunkCount.accept(observedCount);
      }
    };

    currentOperationsCount.incrementAndGet();
    currentBackgroundOperationsCount.incrementAndGet();
    GetBlobOptions options = new GetBlobOptionsBuilder().operationType(GetBlobOptions.OperationType.All)
        .getOption(GetOption.Include_All)
        .build();
    GetBlobOptionsInternal optionsInternal = new GetBlobOptionsInternal(options, true, routerMetrics.ageAtDelete);
    backgroundDeleter.getBlob(blobIdStr, optionsInternal, callback, quotaChargeCallback);
  }

  /**
   * Completes a getBlob operation by invoking the {@code callback} and setting the {@code futureResult} with the given
   * {@code {@link RouterException}}
   * @param routerException {@link RouterException} to be set in the callback and future result
   * @param internalOptions instance of {@link GetBlobOptionsInternal} to use
   * @param futureResult the {@link FutureResult} that needs to be set.
   * @param callback that {@link Callback} that needs to be invoked. Can be null.
   * @param isEncrypted {@code true} if the blob is encrypted, {@code false} otherwise
   */
  void completeGetBlobOperation(RouterException routerException, GetBlobOptionsInternal internalOptions,
      FutureResult<GetBlobResult> futureResult, Callback<GetBlobResult> callback, boolean isEncrypted) {
    routerMetrics.operationDequeuingRate.mark();
    routerMetrics.onGetBlobError(routerException, internalOptions, isEncrypted);
    completeOperation(futureResult, callback, null, routerException);
  }

  /**
   * Completes a updateBlobTtl operation by invoking the {@code callback} and setting the {@code futureResult} with the
   * given {@code routerException}.
   * @param routerException {@link RouterException} to be set in the callback and future result
   * @param futureResult the {@link FutureResult} that needs to be set.
   * @param callback that {@link Callback} that needs to be invoked. Can be null.
   */
  void completeUpdateBlobTtlOperation(RouterException routerException, FutureResult<Void> futureResult,
      Callback<Void> callback) {
    routerMetrics.operationDequeuingRate.mark();
    routerMetrics.onUpdateBlobTtlError(routerException);
    completeOperation(futureResult, callback, null, routerException);
  }

  /**
   * Completes a undelete blob operation by invoking the {@code callback} and setting the {@code futureResult} with the
   * given {@code routerException}.
   * @param routerException {@link RouterException} to be set in the callback and future result
   * @param futureResult the {@link FutureResult} that needs to be set.
   * @param callback that {@link Callback} that needs to be invoked. Can be null.
   */
  void completeUndeleteBlobOperation(RouterException routerException, FutureResult<Void> futureResult,
      Callback<Void> callback) {
    routerMetrics.operationDequeuingRate.mark();
    routerMetrics.onUndeleteBlobError(routerException);
    completeOperation(futureResult, callback, null, routerException);
  }

  /**
   * Closes the router and releases any resources held by the router. If the router is already closed, then this
   * method has no effect.
   * <p/>
   * After a router is closed, any further attempt to invoke Router operations will cause a {@link RouterException} with
   * error code {@link RouterErrorCode#RouterClosed} to be returned as part of the {@link Future} and {@link Callback}
   * if any.
   */
  @Override
  public void close() {
    shutDownOperationControllers();
    // wait for all the threads to actually exit
    waitForResponseHandlerThreadExit();
    // close the KeyManagementService
    if (kms != null) {
      try {
        kms.close();
      } catch (IOException e) {
        logger.error("Exception thrown on closing KMS", e);
      }
    }
    // close the crypto job handler
    if (cryptoJobHandler != null) {
      cryptoJobHandler.close();
    }
    for (Closeable resource : resourcesToClose) {
      try {
        resource.close();
      } catch (IOException e) {
        logger.error("Exception thrown on closing {}", resource.getClass().getName());
      }
    }
    if (repairRequestsDb != null) {
      try {
        repairRequestsDb.close();
      } catch (Exception e) {
        logger.error("Exception thrown on closing repair requests db", e);
      }
    }
    if (idConverter != null) {
      try {
        idConverter.close();
        idConverter = null;
      } catch (Exception e) {
        logger.error("Exception thrown on closing id converter", e);
      }
    }
    // close router metrics
    routerMetrics.close();
  }

  /**
   * Wait for all the threads to finish up.
   */
  private void waitForResponseHandlerThreadExit() {
    for (OperationController oc : ocList) {
      try {
        oc.getRequestResponseHandlerThread().join(SHUTDOWN_WAIT_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Initiate the shutdown of all the OperationControllers. This method can get executed in the context of
   * both the calling thread of the {@link #close()} method, and the RequestResponseHandler thread of any of the
   * Operation Controllers.
   */
  void shutDownOperationControllers() {
    if (isOpen.compareAndSet(true, false)) {
      logger.info("Closing the router");
      for (OperationController oc : ocList) {
        oc.shutdown();
      }
    }
  }

  /**
   * Returns whether the router is open or closed.
   * @return true if the router is open.
   */
  boolean isOpen() {
    return isOpen.get();
  }

  /**
   * Return the count of the number of operations submitted to the router that are not yet completed.
   * @return number of operations being handled at the time of this call.
   */
  public int getOperationsCount() {
    return currentOperationsCount.get();
  }

  /**
   * @return the {@link IdConverter} in the router.
   */
  public IdConverter getIdConverter() {
    return idConverter;
  }

  void incrementOperationsCount(int delta) {
    currentOperationsCount.addAndGet(delta);
  }

  /**
   * Roll back the per-request counter increments that {@link #initiateBackgroundDeletes(List)} performs
   * for a queued background-delete request whose deferred dispatch threw before reaching the
   * registration that wires the completion callback. Only safe to call from the queued-dispatch path
   * in {@link OperationController#pollForRequests(List, java.util.Set)} and only when
   * {@code super.deleteBlob} threw before {@code DeleteManager} registered the operation; otherwise
   * the async callback would also fire and the counters would underflow.
   */
  void decrementBackgroundDeleteRouterCounters() {
    currentOperationsCount.decrementAndGet();
    currentBackgroundOperationsCount.decrementAndGet();
  }

  /**
   * Return the count of the number of background operations submitted to the router that are not yet
   * completed.
   * @return number of background operations being handled at the time of this call.
   */
  int getBackgroundOperationsCount() {
    return currentBackgroundOperationsCount.get();
  }

  /**
   * Create id converter callback after router put the blob.
   * @param restRequest {@link RestRequest} to put the blob.
   * @param blobProperties {@link BlobProperties} for the blob.
   * @return
   */
  private Callback<String> createIdConverterCallbackForPutAndStitch(RestRequest restRequest, BlobProperties blobProperties,
      FutureResult<String> futureResult, Callback<String> callback) {
    return (blobId, exception) -> {
      if (exception != null) {
        // If putBlob fails, complete the future and callback with an error
        futureResult.done(null, exception);
        if (callback != null) {
          callback.onCompletion(null, exception);
        }
      } else {
        if (!isStitchRequest(restRequest)) {
          blobProperties.setBlobSize(restRequest.getBlobBytesReceived());
        }
        // Call idConverter.convert after putBlob succeeds
        restRequest.setArg(RestUtils.InternalKeys.BLOB_ID_IS_SERVER_GENERATED, true);
        idConverter.convert(restRequest, blobId, blobProperties, callback);
      }
    };
  }

  /**
   * Create id converter callback after router ttl update.
   * @param restRequest {@link RestRequest} to put the blob.
   * @param blobId the blobId to update ttl.
   * @return
   */
  private Callback<Void> createIdConverterCallbackForTtlUpdate(RestRequest restRequest, String blobId,
      FutureResult<Void> futureResult, Callback<String> callback) {
    return (result, exception) -> {
      if (exception != null) {
        // If putBlob fails, complete the future and callback with an error
        futureResult.done(null, exception);
        if (callback != null) {
          callback.onCompletion(null, exception);
        }
      } else {
        // Call idConverter.convert after putBlob succeeds
        try {
          idConverter.convert(restRequest, blobId, null, callback);
        } catch (Exception e) {
          callback.onCompletion(null, e);
        }
      }
    };
  }

  private boolean isStitchRequest(RestRequest restRequest) {
    return RestUtils.isNamedBlobStitchRequest(restRequest) || RestUtils.getRequestPath(restRequest)
        .matchesOperation(Operations.STITCH);
  }

  /**
   * Wrapper for callbacks provided to router operations to intercept the responses and do operations such as keeping
   * track of errors, etc. Currently, it caches the blob IDs which were not found in the servers to avoid querying them
   * again for a configurable duration.
   */
  protected class BlobOperationCallbackWrapper<T> implements Callback<T> {

    private final String blobId;
    private final Callback<T> callback;

    /**
     * Creates an instance of BlobOperationCallbackWrapper with the given {@code callback}.
     * @param blobId Blob Id on which operation is requested.
     * @param callback the {@link Callback} to invoke on operation completion.
     */
    public BlobOperationCallbackWrapper(String blobId, Callback<T> callback) {
      this.blobId = blobId;
      this.callback = callback;
    }

    @Override
    public void onCompletion(T result, Exception exception) {
      // If blob doesn't exist, add it to notFoundCache to avoid querying server nodes again.
      if (exception instanceof RouterException && ((RouterException) exception).getErrorCode()
          .equals(RouterErrorCode.BlobDoesNotExist)) {
        notFoundCache.put(blobId, true);
      }
      if (callback != null) {
        callback.onCompletion(result, exception);
      }
    }
  }

  private static int failedDeleteChunkCount(Exception exception) {
    return exception instanceof RouterException
        && ((RouterException) exception).getErrorCode() == RouterErrorCode.BlobDoesNotExist
        ? NOT_FOUND_DELETE_CHUNK_COUNT : UNKNOWN_DELETE_CHUNK_COUNT;
  }

  final class NamedDeleteChunkCallback extends BlobOperationCallbackWrapper<Void> {
    private final NamedDeleteChunkShadow shadow;
    private final AtomicBoolean recorded = new AtomicBoolean();

    private NamedDeleteChunkCallback(String blobId, Callback<Void> callback, NamedDeleteChunkShadow shadow) {
      super(blobId, callback);
      this.shadow = shadow;
    }

    void record(int count) {
      if (recorded.compareAndSet(false, true)) {
        shadow.record(count);
      }
    }

    @Override
    public void onCompletion(Void result, Exception exception) {
      if (exception != null) {
        record(failedDeleteChunkCount(exception));
      }
      super.onCompletion(result, exception);
    }
  }

  private final class NamedDeleteChunkShadow {
    private int remaining;
    private long childCount;
    private boolean rootNotFound;

    private NamedDeleteChunkShadow(int roots) {
      remaining = roots;
      routerMetrics.namedDeleteChunkShadowStartedCount.inc();
    }

    private synchronized void record(int count) {
      if (remaining == 0) {
        return;
      }
      try {
        if (count == UNKNOWN_DELETE_CHUNK_COUNT) {
          remaining = 0;
          routerMetrics.namedDeleteChunkShadowUnknownCount.inc();
        } else {
          if (count == NOT_FOUND_DELETE_CHUNK_COUNT) {
            rootNotFound = true;
          } else {
            childCount += count;
          }
          if (--remaining == 0) {
            if (childCount > routerConfig.routerNamedDeleteChunkShadowThreshold) {
              routerMetrics.namedDeleteChunkShadowAboveThresholdCount.inc();
            }
            if (rootNotFound) {
              routerMetrics.namedDeleteChunkShadowKnownWithNotFoundCount.inc();
            }
            routerMetrics.namedDeleteChunkShadowChildCount.update(childCount);
          }
        }
      } catch (RuntimeException e) {
        // An observation must not fail the root delete or prevent a child cascade.
        logger.warn("Could not record named DELETE chunk observation", e);
      }
    }
  }
}

