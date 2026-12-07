/**
 * Copyright 2025 LinkedIn Corp. All rights reserved.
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
import com.codahale.metrics.Histogram;
import com.codahale.metrics.Meter;
import com.codahale.metrics.MetricRegistry;


public class Metrics {
  private final MetricRegistry metricRegistry;
  private final String prefix;

  public final Counter namedDataNotFoundGetCount;
  public final Counter namedDataErrorGetCount;
  public final Counter namedDataInconsistentGetCount;

  public final Counter namedDataInconsistentListCount;

  public final Counter namedDataNotFoundDeleteCount;
  public final Counter namedDataErrorDeleteCount;
  public final Counter namedDataInconsistentDeleteCount;

  public final Counter namedDataErrorPutCount;

  public final Counter namedTtlupdateErrorCount;

  public final Histogram namedBlobGetTimeInMs;
  public final Histogram namedBlobListTimeInMs;
  public final Histogram namedBlobPutTimeInMs;
  public final Histogram namedBlobDeleteTimeInMs;

  public final Histogram namedBlobPullStaleTimeInMs;
  public final Histogram namedBlobCleanupTimeInMs;

  public final Histogram namedTtlupdateTimeInMs;

  public final Meter namedBlobGetRate;
  public final Meter namedBlobListRate;
  public final Meter namedBlobDeleteRate;
  public final Meter namedBlobInsertRate;
  public final Meter namedBlobUpdateRate;

  // This list of DBxxxErrorCount metrics records the error count
  // when performancing db operations on named blobs. It doesn't include
  // the error for argument validation, state validation etc.
  public final Counter namedBlobDBGetErrorCount;
  public final Counter namedBlobDBListErrorCount;
  public final Counter namedBlobDBDeleteErrorCount;
  public final Counter namedBlobDBInsertErrorCount;
  final Counter fenceAwarePutDeadlockCount;
  final Counter fenceAwarePutSessionRejectedCount;
  final Counter fenceAwarePutVersionRejectedCount;
  public final Counter namedBlobDBUpdateErrorCount;
  final Counter connectionCloseErrorCount;
  final Counter retirementConnectionFailureCount;
  final Counter retirementWriterBusyCount;
  final Counter retirementReceiptRecoveredCount;
  final Counter retirementUnconfirmedCount;
  final Counter retirementChildBudgetExhaustedCount;

  /**
   * Constructor to create the Metrics.
   * @param metricRegistry The {@link MetricRegistry}.
   */
  public Metrics(MetricRegistry metricRegistry, String prefix) {
    this.metricRegistry = metricRegistry;
    this.prefix = prefix;
    namedDataNotFoundGetCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataNotFoundGetCount"));
    namedDataErrorGetCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataErrorGetCount"));
    namedDataInconsistentGetCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataInconsistentGetCount"));

    namedDataInconsistentListCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataInconsistentListCount"));

    namedDataNotFoundDeleteCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataNotFoundDeleteCount"));
    namedDataErrorDeleteCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataErrorDeleteCount"));
    namedDataInconsistentDeleteCount = metricRegistry.counter(
        MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataInconsistentDeleteCount"));

    namedDataErrorPutCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedDataErrorPutCount"));

    namedTtlupdateErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedTtlupdateErrorCount"));

    namedBlobGetTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobGetTimeInMs"));
    namedBlobListTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobListTimeInMs"));
    namedBlobPutTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobPutTimeInMs"));
    namedBlobDeleteTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDeleteTimeInMs"));

    namedBlobPullStaleTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobPullStaleTimeInMs"));
    namedBlobCleanupTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobCleanupTimeInMs"));

    namedTtlupdateTimeInMs =
        metricRegistry.histogram(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedTtlupdateTimeInMs"));

    namedBlobGetRate = metricRegistry.meter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobGetRate"));
    namedBlobListRate = metricRegistry.meter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobListRate"));
    namedBlobDeleteRate =
        metricRegistry.meter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDeleteRate"));
    namedBlobInsertRate =
        metricRegistry.meter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobPutRate"));
    namedBlobUpdateRate =
        metricRegistry.meter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobUpdateRate"));

    namedBlobDBGetErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBGetErrorCount"));
    namedBlobDBListErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBListErrorCount"));
    namedBlobDBDeleteErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBDeleteErrorCount"));
    namedBlobDBInsertErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBInsertErrorCount"));
    fenceAwarePutDeadlockCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "FenceAwarePutDeadlockCount"));
    fenceAwarePutSessionRejectedCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "FenceAwarePutSessionRejectedCount"));
    fenceAwarePutVersionRejectedCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "FenceAwarePutVersionRejectedCount"));
    namedBlobDBUpdateErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "NamedBlobDBUpdateErrorCount"));
    connectionCloseErrorCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "ConnectionCloseErrorCount"));
    retirementConnectionFailureCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "RetirementConnectionFailureCount"));
    retirementWriterBusyCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "RetirementWriterBusyCount"));
    retirementReceiptRecoveredCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "RetirementReceiptRecoveredCount"));
    retirementUnconfirmedCount =
        metricRegistry.counter(MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "RetirementUnconfirmedCount"));
    retirementChildBudgetExhaustedCount = metricRegistry.counter(
        MetricRegistry.name(MySqlNamedBlobDb.class, prefix + "RetirementChildBudgetExhaustedCount"));
  }

  /**
   * @return the {@link MetricRegistry} backing this {@link Metrics} instance.
   * Used by {@link MySqlNamedBlobDb.TransactionExecutor} to register per-datacenter gauges.
   */
  MetricRegistry getMetricRegistry() {
    return metricRegistry;
  }

  /**
   * @return the metric-name prefix supplied at construction time. Used to keep dynamically
   * registered gauges in the same namespace as the static counters/histograms above.
   */
  String getPrefix() {
    return prefix;
  }
}
