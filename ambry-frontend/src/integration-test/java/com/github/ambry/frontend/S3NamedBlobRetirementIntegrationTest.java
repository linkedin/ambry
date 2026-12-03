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

import com.codahale.metrics.MetricRegistry;
import com.github.ambry.account.Account;
import com.github.ambry.account.AccountService;
import com.github.ambry.account.AccountServiceFactory;
import com.github.ambry.account.Container;
import com.github.ambry.account.InMemAccountService;
import com.github.ambry.clustermap.MockClusterMap;
import com.github.ambry.commons.BlobId;
import com.github.ambry.commons.LoggingNotificationSystem;
import com.github.ambry.config.FrontendConfig;
import com.github.ambry.config.VerifiableProperties;
import com.github.ambry.named.NamedBlobDb;
import com.github.ambry.named.NamedBlobDbFactory;
import com.github.ambry.quota.QuotaResourceType;
import com.github.ambry.rest.NettyClient;
import com.github.ambry.rest.RestServer;
import com.github.ambry.rest.RestServiceErrorCode;
import com.github.ambry.rest.RestServiceException;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;


/** Exercises S3 DELETE over HTTP with a real frontend and in-memory router, and injected named DB outcomes. */
public class S3NamedBlobRetirementIntegrationTest {
  private static final String KEY = "object";
  private static final InMemAccountService ACCOUNTS = new InMemAccountService(false, false);
  private static final NamedBlobDb DB = mock(NamedBlobDb.class);
  private static MockClusterMap clusterMap;
  private static RestServer server;
  private static Container container;
  private static String objectPath;
  private static BlobId missingRoot;

  @ClassRule
  public static final TemporaryFolder TEMP = new TemporaryFolder();

  @BeforeClass
  public static void startServer() throws Exception {
    Account account = ACCOUNTS.createAndAddRandomAccount(QuotaResourceType.ACCOUNT);
    container = account.getAllContainers().iterator().next();
    String namespace = account.getName() + "/" + container.getName();
    objectPath = "/s3/" + namespace + "/" + KEY;
    Properties extraProps = new Properties();
    extraProps.setProperty(FrontendConfig.NAMED_BLOB_RETIREMENT_NAMESPACE, namespace);
    extraProps.setProperty("rest.server.account.service.factory", TestAccountServiceFactory.class.getName());
    extraProps.setProperty("netty.server.enable.ssl", "false");
    Properties props = S3IntegrationTest.buildFrontendVProps(TEMP.newFile("truststore.jks"),
        TestNamedBlobDbFactory.class.getName(), extraProps);
    clusterMap = new MockClusterMap();
    missingRoot = new BlobId(BlobId.BLOB_ID_V6, BlobId.BlobIdType.NATIVE, clusterMap.getLocalDatacenterId(),
        account.getId(), container.getId(), clusterMap.getWritablePartitionIds(null).get(0), false,
        BlobId.BlobDataType.METADATA);
    server = new RestServer(new VerifiableProperties(props), clusterMap, new LoggingNotificationSystem(), null);
    server.start();
  }

  @AfterClass
  public static void stopServer() {
    try {
      if (server != null) {
        server.shutdown();
      }
    } finally {
      if (clusterMap != null) {
        clusterMap.close();
      }
    }
  }

  @Before
  public void resetDb() {
    reset(DB);
  }

  @Test
  public void testSuccessfulRetirementReturnsNoContent() throws Exception {
    doNothing().when(DB).retire(eq(container), eq(KEY), any(), any());
    assertDelete(objectPath, HttpResponseStatus.NO_CONTENT, true);
  }

  @Test
  public void testAbsentNameReturnsNoContent() throws Exception {
    doThrow(new RestServiceException("Name is absent", RestServiceErrorCode.NotFound)).when(DB)
        .retire(eq(container), eq(KEY), any(), any());
    assertDelete(objectPath, HttpResponseStatus.NO_CONTENT, true);
  }

  @Test
  public void testMissingStorageRootReturnsServiceUnavailable() throws Exception {
    doAnswer(call -> {
      NamedBlobDb.RetirementLoader loader = call.getArgument(3);
      loader.load(missingRoot, 1);
      return null;
    }).when(DB).retire(eq(container), eq(KEY), any(), any());
    assertDelete(objectPath, HttpResponseStatus.SERVICE_UNAVAILABLE, true);
  }

  @Test
  public void testUnconfirmedPublicationReturnsServiceUnavailable() throws Exception {
    doThrow(new RestServiceException("Retirement was not confirmed", RestServiceErrorCode.ServiceUnavailable))
        .when(DB).retire(eq(container), eq(KEY), any(), any());
    assertDelete(objectPath, HttpResponseStatus.SERVICE_UNAVAILABLE, true);
  }

  @Test
  public void testVersionIdDoesNotEnterEitherDeletePath() throws Exception {
    assertDelete(objectPath + "?versionId=1", HttpResponseStatus.METHOD_NOT_ALLOWED, false);
  }

  private void assertDelete(String path, HttpResponseStatus expected, boolean expectRetirement) throws Exception {
    try (NettyClient client = new NettyClient("::1", FrontendIntegrationTestBase.PLAINTEXT_SERVER_PORT, null)) {
      DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.DELETE, path);
      NettyClient.ResponseParts parts = client.sendRequest(request, null, null).get(10, TimeUnit.SECONDS);
      try {
        assertEquals(expected, ((HttpResponse) parts.queue.element()).status());
      } finally {
        parts.queue.forEach(ReferenceCountUtil::release);
      }
    }
    if (expectRetirement) {
      verify(DB).retire(eq(container), eq(KEY), any(), any());
    }
    verifyNoMoreInteractions(DB);
  }

  public static class TestAccountServiceFactory implements AccountServiceFactory {
    public TestAccountServiceFactory(VerifiableProperties properties, MetricRegistry metrics) {
    }

    @Override
    public AccountService getAccountService() {
      return ACCOUNTS;
    }
  }

  public static class TestNamedBlobDbFactory implements NamedBlobDbFactory {
    public TestNamedBlobDbFactory(VerifiableProperties properties, MetricRegistry metrics, AccountService accounts) {
    }

    @Override
    public NamedBlobDb getNamedBlobDb() {
      return DB;
    }
  }
}
