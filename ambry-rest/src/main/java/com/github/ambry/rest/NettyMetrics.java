/**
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
package com.github.ambry.rest;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;
import com.codahale.metrics.Histogram;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;
import com.github.ambry.utils.Utils;
import io.netty.channel.EventLoopGroup;
import java.util.concurrent.atomic.AtomicLong;


/**
 * Netty specific metrics tracking.
 * <p/>
 * Exports metrics that are triggered by Netty to the provided {@link MetricRegistry}.
 */
public class NettyMetrics {

  private final MetricRegistry metricRegistry;

  // Rates
  // NettyMessageProcessor
  public final Meter bytesReadRate;
  public final Meter channelCreationRate;
  public final Meter channelDestructionRate;
  public final Meter requestArrivalRate;
  public final Meter multipartPostRequestRate;
  // NettyResponseChannel
  public final Meter bytesWriteRate;
  public final Meter requestCompletionRate;
  // PublicAccessLogHandler
  public final Meter publicAccessLogRequestRate;
  // HealthCheckRequestHandler
  public final Meter healthCheckRequestRate;

  // Latencies
  // NettyMessageProcessor
  public final Histogram channelActiveToFirstMessageReceiveTimeInMs;
  public final Histogram sslChannelActiveToFirstMessageReceiveTimeInMs;
  public final Histogram requestChunkProcessingTimeInMs;
  public final Histogram clientTerminatedRequestTimeInMs;
  public final Histogram idleTerminatedRequestTimeInMs;
  // NettyResponseChannel
  public final Histogram channelWriteFailureProcessingTimeInMs;
  public final Histogram chunkDispenseTimeInMs;
  public final Histogram chunkQueueTimeInMs;
  public final Histogram channelWriteTimeInMs;
  public final Histogram chunkResolutionProcessingTimeInMs;
  public final Histogram errorResponseProcessingTimeInMs;
  public final Histogram headerSetTimeInMs;
  public final Histogram responseFinishProcessingTimeInMs;
  public final Histogram responseMetadataAfterWriteProcessingTimeInMs;
  public final Histogram responseMetadataProcessingTimeInMs;
  public final Histogram writeProcessingTimeInMs;
  // PublicAccessLogHandler
  public final Histogram publicAccessLogRequestProcessingTimeInMs;
  public final Histogram publicAccessLogResponseProcessingTimeInMs;
  // HealthCheckRequestHandler
  public final Histogram healthCheckRequestProcessingTimeInMs;
  public final Histogram healthCheckRequestRoundTripTimeInMs;
  public final Histogram healthCheckResponseProcessingTimeInMs;

  // Errors
  // NettyMessageProcessor
  public final Counter contentAdditionError;
  public final Counter duplicateRequestError;
  public final Counter exceptionCaughtTasksError;
  public final Counter malformedRequestError;
  public final Counter missingResponseChannelError;
  public final Counter noRequestError;
  public final Counter unknownHttpObjectError;
  // NettyMultipartRequest
  public final Counter multipartRequestAlreadyClosedError;
  public final Counter multipartRequestDecodeError;
  public final Counter multipartRequestSizeMismatchError;
  public final Counter repeatedPartsError;
  public final Counter unsupportedPartError;
  // NettyRequest
  public final Counter requestAlreadyClosedError;
  public final Counter unsupportedHttpMethodError;
  // NettyResponseChannel
  public final Counter channelWriteError;
  public final Counter deadResponseAccessError;
  public final Counter responseCompleteTasksError;
  // NettyServer
  public final Counter nettyServerShutdownError;
  public final Counter nettyServerStartError;

  // Other
  // NettyRequest
  public final Counter contentCopyCount;
  public final Histogram digestCalculationTimeInMs;
  public final Counter watermarkOverflowCount;
  // NettyMessageProcessor
  public final Histogram channelReadIntervalInMs;
  public final Histogram clientTerminatedWholeBlobRequestBytesReceived;
  public final Histogram clientTerminatedDeclaredWholeBlobSizeInBytes;
  public final Counter idleConnectionCloseCount;
  public final Counter processorErrorAfterCloseCount;
  public final Counter processorExceptionCaughtCount;
  public final Counter processorIOExceptionCount;
  public final Counter processorRestServiceExceptionCount;
  public final Counter processorThrowableCount;
  public final Counter processorUnknownExceptionCount;

  // NettyResponseChannel
  public final Counter clientEarlyTerminationCount;
  public final Counter clientChannelClosedOnWriteCount;
  public final Counter acceptedCount;
  public final Counter createdCount;
  public final Counter okCount;
  public final Counter continueCount;
  public final Counter noContentCount;
  public final Counter partialContentCount;
  public final Counter notModifiedCount;
  public final Counter badRequestCount;
  public final Counter unauthorizedCount;
  public final Counter goneCount;
  public final Counter internalServerErrorCount;
  public final Counter notImplementedErrorCount;
  // incremented when a generic internal-error 500 could not be delivered to the client because response metadata
  // (e.g. a 200) had already been committed for a streamed GET, and the request's service ID identifies it as a
  // known offline (e.g. composite router secondary/parity-check) caller. internalServerErrorCount is still
  // incremented unconditionally for these, same as before; this is purely additive visibility.
  public final Counter offlineInternalServerErrorOnlyCount;
  // same as offlineInternalServerErrorOnlyCount above, but for a 503 that could not be delivered to the client.
  // excludes host-level-throttled drops, matching how serviceUnavailableErrorCount itself excludes them.
  public final Counter offlineServiceUnavailableOnlyCount;
  public final Counter serviceUnavailableErrorCount;
  public final Counter hostLevelThrottledCount;
  // same as offlineServiceUnavailableOnlyCount above, but specifically for host-level-throttled drops that could
  // not be delivered to the client, matching how hostLevelThrottledCount itself is tracked separately from
  // serviceUnavailableErrorCount.
  public final Counter offlineHostLevelThrottledOnlyCount;
  public final Counter insufficientCapacityErrorCount;
  public final Counter preconditionFailedErrorCount;
  public final Counter methodNotAllowedErrorCount;
  public final Counter notFoundCount;
  public final Counter conflictCount;
  public final Counter forbiddenCount;
  public final Counter proxyAuthRequiredCount;
  public final Counter rangeNotSatisfiableCount;
  public final Counter tooManyRequests;
  public final Counter requestTooLargeCount;
  public final Counter throwableCount;
  public final Counter unknownResponseStatusCount;
  public final Counter channelStatusInconsistentCount;
  public final Counter delayedCloseScheduledCount;
  public final Counter delayedCloseExecutedCount;
  public final Counter delayedCloseActivatedCount;
  // NettyServer
  public final Histogram nettyServerShutdownTimeInMs;
  public final Histogram nettyServerStartTimeInMs;
  // ConnectionStatsHandler
  public final Counter connectionsConnectedCount;
  public final Counter connectionsDisconnectedCount;
  public final Counter handshakeFailureCount;

  // PublicAccessLogHandler
  public final Counter publicAccessLogRequestDisconnectWhileInProgressCount;
  public final Counter publicAccessLogRequestCloseWhileRequestInProgressCount;
  // HealthCheckRequestHandler
  public final Counter healthCheckHandlerChannelCloseOnWriteCount;

  /**
   * Creates an instance of NettyMetrics using the given {@code metricRegistry}.
   * @param metricRegistry the {@link MetricRegistry} to use for the metrics.
   */
  public NettyMetrics(MetricRegistry metricRegistry) {
    this.metricRegistry = metricRegistry;
    // Rates
    // NettyMessageProcessor
    bytesReadRate = metricRegistry.meter(MetricRegistry.name(NettyMessageProcessor.class, "BytesReadRate"));
    channelCreationRate = metricRegistry.meter(MetricRegistry.name(NettyMessageProcessor.class, "ChannelCreationRate"));
    channelDestructionRate =
        metricRegistry.meter(MetricRegistry.name(NettyMessageProcessor.class, "ChannelDestructionRate"));
    requestArrivalRate = metricRegistry.meter(MetricRegistry.name(NettyMessageProcessor.class, "RequestArrivalRate"));
    multipartPostRequestRate =
        metricRegistry.meter(MetricRegistry.name(NettyMessageProcessor.class, "MultipartPostRequestRate"));
    // NettyResponseChannel
    bytesWriteRate = metricRegistry.meter(MetricRegistry.name(NettyResponseChannel.class, "BytesWriteRate"));
    requestCompletionRate =
        metricRegistry.meter(MetricRegistry.name(NettyResponseChannel.class, "RequestCompletionRate"));
    publicAccessLogRequestRate =
        metricRegistry.meter(MetricRegistry.name(PublicAccessLogHandler.class, "RequestArrivalRate"));
    healthCheckRequestRate = metricRegistry.meter(MetricRegistry.name(HealthCheckHandler.class, "RequestArrivalRate"));

    // Latencies
    // NettyMessageProcessor
    channelActiveToFirstMessageReceiveTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "ChannelActiveToFirstMessageReceiveTimeInMs"));
    sslChannelActiveToFirstMessageReceiveTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "SslChannelActiveToFirstMessageReceiveTimeInMs"));
    requestChunkProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyMessageProcessor.class, "RequestChunkProcessingTimeInMs"));
    clientTerminatedRequestTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "ClientTerminatedRequestTimeInMs"));
    idleTerminatedRequestTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "IdleTerminatedRequestTimeInMs"));
    // NettyResponseChannel
    channelWriteFailureProcessingTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyResponseChannel.class, "ChannelWriteFailureProcessingTimeInMs"));
    chunkDispenseTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ChunkDispenseTimeInMs"));
    chunkQueueTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ChunkQueueTimeInMs"));
    channelWriteTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ChannelWriteTimeInMs"));
    chunkResolutionProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ChunkResolutionProcessingTimeInMs"));
    errorResponseProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ErrorResponseProcessingTimeInMs"));
    headerSetTimeInMs = metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "HeaderSetTimeInMs"));
    responseFinishProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ResponseFinishProcessingTimeInMs"));
    responseMetadataAfterWriteProcessingTimeInMs = metricRegistry.histogram(
        MetricRegistry.name(NettyResponseChannel.class, "ResponseMetadataAfterWriteProcessingTimeInMs"));
    responseMetadataProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "ResponseMetadataProcessingTimeInMs"));
    writeProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyResponseChannel.class, "WriteProcessingTimeInMs"));
    // PublicAccessLogHandler
    publicAccessLogRequestProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(PublicAccessLogHandler.class, "RequestProcessingTimeInMs"));
    publicAccessLogResponseProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(PublicAccessLogHandler.class, "ResponseProcessingTimeInMs"));
    // HealthCheckHandler
    healthCheckRequestProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(HealthCheckHandler.class, "RequestProcessingTimeInMs"));
    healthCheckRequestRoundTripTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(HealthCheckHandler.class, "RequestRoundTripTimeInMs"));
    healthCheckResponseProcessingTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(HealthCheckHandler.class, "ResponseProcessingTimeInMs"));

    // Errors
    // NettyMessageProcessor
    contentAdditionError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "ContentAdditionError"));
    duplicateRequestError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "DuplicateRequestError"));
    exceptionCaughtTasksError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "ExceptionCaughtTasksError"));
    malformedRequestError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "MalformedRequestError"));
    missingResponseChannelError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "MissingResponseChannelError"));
    noRequestError = metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "NoRequestError"));
    unknownHttpObjectError =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "UnknownHttpObjectError"));
    // NettyMultipartRequest
    multipartRequestAlreadyClosedError =
        metricRegistry.counter(MetricRegistry.name(NettyMultipartRequest.class, "AlreadyClosedError"));
    multipartRequestDecodeError =
        metricRegistry.counter(MetricRegistry.name(NettyMultipartRequest.class, "DecodeError"));
    multipartRequestSizeMismatchError =
        metricRegistry.counter(MetricRegistry.name(NettyMultipartRequest.class, "SizeMismatchError"));
    repeatedPartsError = metricRegistry.counter(MetricRegistry.name(NettyMultipartRequest.class, "RepeatedPartsError"));
    unsupportedPartError =
        metricRegistry.counter(MetricRegistry.name(NettyMultipartRequest.class, "UnsupportedPartError"));
    // NettyRequest
    requestAlreadyClosedError = metricRegistry.counter(MetricRegistry.name(NettyRequest.class, "AlreadyClosedError"));
    unsupportedHttpMethodError =
        metricRegistry.counter(MetricRegistry.name(NettyRequest.class, "UnsupportedHttpMethodError"));
    // NettyResponseChannel
    channelWriteError = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ChannelWriteError"));
    deadResponseAccessError =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "DeadResponseAccessError"));
    responseCompleteTasksError =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ResponseCompleteTasksError"));
    // NettyServer
    nettyServerShutdownError = metricRegistry.counter(MetricRegistry.name(NettyServer.class, "ShutdownError"));
    nettyServerStartError = metricRegistry.counter(MetricRegistry.name(NettyServer.class, "StartError"));
    // PublicAccessLogHandler
    publicAccessLogRequestDisconnectWhileInProgressCount = metricRegistry.counter(
        MetricRegistry.name(PublicAccessLogHandler.class, "ChannelDisconnectWhileRequestInProgressCount"));
    publicAccessLogRequestCloseWhileRequestInProgressCount = metricRegistry.counter(
        MetricRegistry.name(PublicAccessLogHandler.class, "ChannelCloseWhileRequestInProgressCount"));
    // HealthCheckHandler
    healthCheckHandlerChannelCloseOnWriteCount =
        metricRegistry.counter(MetricRegistry.name(HealthCheckHandler.class, "ChannelCloseOnWriteCount"));

    // Other
    // NettyRequest
    contentCopyCount = metricRegistry.counter(MetricRegistry.name(NettyRequest.class, "ContentCopyCount"));
    digestCalculationTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyRequest.class, "DigestCalculationTimeInMs"));
    watermarkOverflowCount = metricRegistry.counter(MetricRegistry.name(NettyRequest.class, "WatermarkOverflowCount"));
    // NettyMessageProcessor
    channelReadIntervalInMs =
        metricRegistry.histogram(MetricRegistry.name(NettyMessageProcessor.class, "ChannelReadIntervalInMs"));
    clientTerminatedWholeBlobRequestBytesReceived = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "ClientTerminatedWholeBlobRequestBytesReceived"));
    clientTerminatedDeclaredWholeBlobSizeInBytes = metricRegistry.histogram(
        MetricRegistry.name(NettyMessageProcessor.class, "ClientTerminatedDeclaredWholeBlobSizeInBytes"));
    idleConnectionCloseCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "IdleConnectionCloseCount"));
    processorErrorAfterCloseCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "ErrorAfterCloseCount"));
    processorExceptionCaughtCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "ExceptionCaughtCount"));
    processorIOExceptionCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "IOExceptionCount"));
    processorRestServiceExceptionCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "RestServiceExceptionCount"));
    processorThrowableCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "ThrowableCount"));
    processorUnknownExceptionCount =
        metricRegistry.counter(MetricRegistry.name(NettyMessageProcessor.class, "UnknownExceptionCount"));
    // NettyResponseChannel
    clientEarlyTerminationCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ClientEarlyTerminationCount"));
    clientChannelClosedOnWriteCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ClientChannelClosedOnWriteCount"));
    acceptedCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "AcceptedCount"));
    createdCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "CreatedCount"));
    okCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "OkCount"));
    continueCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ContinueCount"));
    noContentCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "NoContentCount"));
    partialContentCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "PartialContentCount"));
    notModifiedCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "NotModifiedCount"));
    badRequestCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "BadRequestCount"));
    unauthorizedCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "UnauthorizedCount"));
    goneCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "GoneCount"));
    internalServerErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "InternalServerErrorCount"));
    notImplementedErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "NotImplementedErrorCount"));
    offlineInternalServerErrorOnlyCount = metricRegistry.counter(
        MetricRegistry.name(NettyResponseChannel.class, "OfflineInternalServerErrorOnlyCount"));
    offlineServiceUnavailableOnlyCount = metricRegistry.counter(
        MetricRegistry.name(NettyResponseChannel.class, "OfflineServiceUnavailableOnlyCount"));
    serviceUnavailableErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ServiceUnavailableErrorCount"));
    hostLevelThrottledCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "HostLevelThrottledCount"));
    offlineHostLevelThrottledOnlyCount = metricRegistry.counter(
        MetricRegistry.name(NettyResponseChannel.class, "OfflineHostLevelThrottledOnlyCount"));
    insufficientCapacityErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "InsufficientCapacityErrorCount"));
    preconditionFailedErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "PreconditionFailedErrorCount"));
    methodNotAllowedErrorCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "MethodNotAllowedErrorCount"));
    notFoundCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "NotFoundCount"));
    conflictCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ConflictCount"));
    forbiddenCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ForbiddenCount"));
    proxyAuthRequiredCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ProxyAuthenticationRequiredCount"));
    rangeNotSatisfiableCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "RangeNotSatisfiableCount"));
    tooManyRequests = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "TooManyRequests"));
    requestTooLargeCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "RequestTooLargeCount"));
    throwableCount = metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ThrowableCount"));
    unknownResponseStatusCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "UnknownResponseStatusCount"));
    channelStatusInconsistentCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "ChannelStatusInconsistentCount"));
    delayedCloseScheduledCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "DelayedCloseScheduledCount"));
    delayedCloseExecutedCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "DelayedCloseExecutedCount"));
    delayedCloseActivatedCount =
        metricRegistry.counter(MetricRegistry.name(NettyResponseChannel.class, "DelayedCloseActivatedCount"));

    // NettyServer
    nettyServerShutdownTimeInMs = metricRegistry.histogram(MetricRegistry.name(NettyServer.class, "ShutdownTimeInMs"));
    nettyServerStartTimeInMs = metricRegistry.histogram(MetricRegistry.name(NettyServer.class, "StartTimeInMs"));
    // ConnectionStatsHandler
    connectionsConnectedCount =
        metricRegistry.counter(MetricRegistry.name(ConnectionStatsHandler.class, "ConnectionsConnectedCount"));
    connectionsDisconnectedCount =
        metricRegistry.counter(MetricRegistry.name(ConnectionStatsHandler.class, "ConnectionsDisconnectedCount"));
    handshakeFailureCount =
        metricRegistry.counter(MetricRegistry.name(ConnectionStatsHandler.class, "HandshakeFailureCount"));
  }

  /**
   * Registers the {@link ConnectionStatsHandler} to track open connections
   * @param openConnectionsCount open connections count to be tracked
   */
  void registerConnectionsStatsHandler(final AtomicLong openConnectionsCount) {
    Gauge<Long> openConnections = openConnectionsCount::get;
    metricRegistry.register(MetricRegistry.name(ConnectionStatsHandler.class, "OpenConnections"), openConnections);
  }

  /**
   * Registers pendingTasks of NettyServer worker's EventLoopGroup to track
   * @param eventLoopGroup the {@link EventLoopGroup} tracked
   * @param groupName the eventLoopGroup's name: Worker or Boss
   */
  void registerNettyPendingTasksGauge(EventLoopGroup eventLoopGroup, String groupName) {
    Gauge<Long> pendingTasksGetter = () -> Utils.getNumberOfPendingTasks(eventLoopGroup);
    metricRegistry.register(MetricRegistry.name(NettyServer.class, "Netty" + groupName + "PendingTasks"),
        pendingTasksGetter);
  }
}
