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


/** Exercises named DELETE over HTTP with a real frontend, in-memory router, and injected named DB outcomes. */
public class S3NamedBlobRetirementIntegrationTest {
  private static final String KEY = "object";
  private static final int SERVER_PORT = FrontendIntegrationTestBase.PLAINTEXT_SERVER_PORT;
  private static final int PAUSED_SERVER_PORT = SERVER_PORT + 100;
  private static final InMemAccountService ACCOUNTS = new InMemAccountService(false, false);
  private static final NamedBlobDb DB = mock(NamedBlobDb.class);
  private static MockClusterMap clusterMap;
  private static RestServer server;
  private static Container container;
  private static String namespace;
  private static String objectPath;
  private static BlobId missingRoot;

  @ClassRule
  public static final TemporaryFolder TEMP = new TemporaryFolder();

  @BeforeClass
  public static void startServer() throws Exception {
    Account account = ACCOUNTS.createAndAddRandomAccount(QuotaResourceType.ACCOUNT);
    container = account.getAllContainers().iterator().next();
    namespace = account.getName() + "/" + container.getName();
    objectPath = "/s3/" + namespace + "/" + KEY;
    clusterMap = new MockClusterMap();
    missingRoot = new BlobId(BlobId.BLOB_ID_V6, BlobId.BlobIdType.NATIVE, clusterMap.getLocalDatacenterId(),
        account.getId(), container.getId(), clusterMap.getWritablePartitionIds(null).get(0), false,
        BlobId.BlobDataType.METADATA);
    server = createServer(clusterMap, SERVER_PORT, false);
    server.start();
  }

  private static RestServer createServer(MockClusterMap map, int port, boolean paused) throws Exception {
    Properties extraProps = new Properties();
    extraProps.setProperty(FrontendConfig.NAMED_BLOB_RETIREMENT_NAMESPACE, namespace);
    if (paused) {
      extraProps.setProperty(FrontendConfig.NAMED_BLOB_RETIREMENT_PAUSED, "true");
    }
    extraProps.setProperty("rest.server.account.service.factory", TestAccountServiceFactory.class.getName());
    extraProps.setProperty("netty.server.port", Integer.toString(port));
    extraProps.setProperty("netty.server.enable.ssl", "false");
    Properties props = S3IntegrationTest.buildFrontendVProps(TEMP.newFile(),
        TestNamedBlobDbFactory.class.getName(), extraProps);
    return new RestServer(new VerifiableProperties(props), map, new LoggingNotificationSystem(), null);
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

  @Test
  public void testPausePropertyRejectsNativeAndS3NamedDelete() throws Exception {
    try (MockClusterMap pausedMap = new MockClusterMap()) {
      RestServer pausedServer = createServer(pausedMap, PAUSED_SERVER_PORT, true);
      try {
        pausedServer.start();
        assertDeleteStatus(PAUSED_SERVER_PORT, "/named/" + namespace + "/" + KEY, HttpResponseStatus.METHOD_NOT_ALLOWED);
        assertDeleteStatus(PAUSED_SERVER_PORT, objectPath, HttpResponseStatus.METHOD_NOT_ALLOWED);
        verifyNoInteractions(DB);
      } finally {
        pausedServer.shutdown();
      }
    }
  }

  private void assertDelete(String path, HttpResponseStatus expected, boolean expectRetirement) throws Exception {
    assertDeleteStatus(SERVER_PORT, path, expected);
    if (expectRetirement) {
      verify(DB).retire(eq(container), eq(KEY), any(), any());
    }
    verifyNoMoreInteractions(DB);
  }

  private void assertDeleteStatus(int port, String path, HttpResponseStatus expected) throws Exception {
    try (NettyClient client = new NettyClient("::1", port, null)) {
      DefaultFullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.DELETE, path);
      NettyClient.ResponseParts parts = client.sendRequest(request, null, null).get(10, TimeUnit.SECONDS);
      try {
        assertEquals(expected, ((HttpResponse) parts.queue.element()).status());
      } finally {
        parts.queue.forEach(ReferenceCountUtil::release);
      }
    }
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
