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
import com.github.ambry.config.RestServerConfig;
import com.github.ambry.config.VerifiableProperties;
import com.github.ambry.named.NamedBlobDb;
import com.github.ambry.named.NamedBlobDbFactory;
import com.github.ambry.quota.QuotaResourceType;
import com.github.ambry.rest.NettyClient;
import com.github.ambry.rest.RestServer;
import com.github.ambry.rest.RestServiceErrorCode;
import com.github.ambry.rest.RestServiceException;
import com.github.ambry.utils.TestUtils;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;


/** Exercises named DELETE over HTTP with a real frontend, in-memory router, and injected named DB outcomes. */
public class S3NamedBlobRetirementIntegrationTest {
  private static final String KEY = "object";
  private static final int SERVER_PORT = FrontendIntegrationTestBase.PLAINTEXT_SERVER_PORT;
  private static final int SECOND_SERVER_PORT = SERVER_PORT + 100;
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
    server = createServer(clusterMap, SERVER_PORT, false, null);
    server.start();
  }

  private static RestServer createServer(MockClusterMap map, int port, boolean paused, ChannelHandler handler)
      throws Exception {
    Properties extraProps = new Properties();
    extraProps.setProperty(FrontendConfig.NAMED_BLOB_RETIREMENT_NAMESPACE, namespace);
    if (paused) {
      extraProps.setProperty(FrontendConfig.NAMED_BLOB_RETIREMENT_PAUSED, "true");
    }
    extraProps.setProperty("rest.server.account.service.factory", TestAccountServiceFactory.class.getName());
    extraProps.setProperty("netty.server.port", Integer.toString(port));
    extraProps.setProperty("netty.server.enable.ssl", "false");
    extraProps.setProperty(RestServerConfig.ENABLE_ADDED_CHANNEL_HANDLERS, Boolean.toString(handler != null));
    Properties props = S3IntegrationTest.buildFrontendVProps(TEMP.newFile(),
        TestNamedBlobDbFactory.class.getName(), extraProps);
    return new RestServer(new VerifiableProperties(props), map, new LoggingNotificationSystem(), null,
        handler == null ? null : Collections.singletonList(handler), null);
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
      RestServer pausedServer = createServer(pausedMap, SECOND_SERVER_PORT, true, null);
      try {
        pausedServer.start();
        assertDeleteStatus(SECOND_SERVER_PORT, "/named/" + namespace + "/" + KEY, HttpResponseStatus.METHOD_NOT_ALLOWED);
        assertDeleteStatus(SECOND_SERVER_PORT, objectPath, HttpResponseStatus.METHOD_NOT_ALLOWED);
        verifyNoInteractions(DB);
      } finally {
        pausedServer.shutdown();
      }
    }
  }

  @Test
  public void testDeploymentDrainWaitsForFinalWriteAfterRetirement() throws Exception {
    assertDeploymentDrainWaitsForFinalWrite(HttpResponseStatus.NO_CONTENT);
  }

  @Test
  public void testDeploymentDrainWaitsForFinalErrorWrite() throws Exception {
    doThrow(new RestServiceException("Retirement was not confirmed", RestServiceErrorCode.ServiceUnavailable))
        .when(DB).retire(eq(container), eq(KEY), any(), any());
    assertDeploymentDrainWaitsForFinalWrite(HttpResponseStatus.SERVICE_UNAVAILABLE);
  }

  private void assertDeploymentDrainWaitsForFinalWrite(HttpResponseStatus status) throws Exception {
    CompletableFuture<Runnable> releaseWrite = new CompletableFuture<>();
    try (MockClusterMap map = new MockClusterMap()) {
      RestServer drainingServer =
          createServer(map, SECOND_SERVER_PORT, false, new HoldDeleteResponse(status, releaseWrite));
      try {
        drainingServer.start();
        try (NettyClient client = new NettyClient("::1", SECOND_SERVER_PORT, null)) {
          DefaultFullHttpRequest request =
              new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.DELETE, objectPath);
          Future<NettyClient.ResponseParts> response = client.sendRequest(request, null, null);
          Runnable release = releaseWrite.get(10, TimeUnit.SECONDS);
          try {
            awaitRetirementWorkerCompletion(drainingServer);
            verify(DB).retire(eq(container), eq(KEY), any(), any());
            assertFalse("The held response alone must keep the drain pending",
                drainingServer.drainNamedBlobRetirement(0, TimeUnit.SECONDS));
            assertDeleteStatus(SECOND_SERVER_PORT, objectPath, HttpResponseStatus.METHOD_NOT_ALLOWED);
            assertFalse(response.isDone());
          } finally {
            release.run();
          }
          NettyClient.ResponseParts parts = response.get(10, TimeUnit.SECONDS);
          try {
            assertEquals(status, ((HttpResponse) parts.queue.element()).status());
          } finally {
            parts.queue.forEach(ReferenceCountUtil::release);
          }
          assertTrue(drainingServer.drainNamedBlobRetirement(10, TimeUnit.SECONDS));
          verifyNoMoreInteractions(DB);
        }
      } finally {
        drainingServer.shutdown();
      }
    }
  }

  private static void awaitRetirementWorkerCompletion(RestServer server) throws ReflectiveOperationException {
    // The injected DB returns before the worker calls back and marks its work finished.
    Object service = readField(RestServer.class, server, "restRequestService");
    Object handler = readField(FrontendRestRequestService.class, service, "retirementHandler");
    ThreadPoolExecutor worker = (ThreadPoolExecutor) readField(NamedBlobRetirementHandler.class, handler, "worker");
    assertTrue("The retirement worker must finish before the drain is checked",
        TestUtils.checkAndSleep(1L, worker::getCompletedTaskCount, (int) TimeUnit.SECONDS.toMillis(10)));
  }

  private static Object readField(Class<?> owner, Object instance, String name) throws ReflectiveOperationException {
    Field field = owner.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(instance);
  }

  @Test
  public void testDeploymentDrainWaitsForWorkerAfterClientDisconnect() throws Exception {
    CountDownLatch inWriter = new CountDownLatch(1);
    CountDownLatch releaseWriter = new CountDownLatch(1);
    doAnswer(call -> {
      inWriter.countDown();
      if (!releaseWriter.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Test did not release the retirement worker");
      }
      return null;
    }).when(DB).retire(eq(container), eq(KEY), any(), any());

    try (MockClusterMap map = new MockClusterMap()) {
      ObserveDisconnect disconnect = new ObserveDisconnect();
      RestServer drainingServer = createServer(map, SECOND_SERVER_PORT, false, disconnect);
      try {
        drainingServer.start();
        try {
          try (Socket client = new Socket()) {
            client.connect(new InetSocketAddress("::1", SECOND_SERVER_PORT), 10_000);
            client.getOutputStream().write(("DELETE " + objectPath + " HTTP/1.1\r\nHost: [::1]\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
            assertTrue("Retirement should reach the worker", inWriter.await(10, TimeUnit.SECONDS));
          }
          assertTrue("The server must observe the socket close", disconnect.closed.await(10, TimeUnit.SECONDS));
          assertFalse("A disconnect must not mark the worker drained",
              drainingServer.drainNamedBlobRetirement(0, TimeUnit.SECONDS));
        } finally {
          releaseWriter.countDown();
        }
        assertTrue(drainingServer.drainNamedBlobRetirement(10, TimeUnit.SECONDS));
        verify(DB).retire(eq(container), eq(KEY), any(), any());
        verifyNoMoreInteractions(DB);
      } finally {
        drainingServer.shutdown();
      }
    }
  }

  @ChannelHandler.Sharable
  private static final class ObserveDisconnect extends ChannelInboundHandlerAdapter {
    private final CountDownLatch closed = new CountDownLatch(1);

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
      ctx.fireChannelInactive();
      closed.countDown();
    }
  }

  @ChannelHandler.Sharable
  private static final class HoldDeleteResponse extends ChannelOutboundHandlerAdapter {
    private final HttpResponseStatus status;
    private final CompletableFuture<Runnable> releaseWrite;

    HoldDeleteResponse(HttpResponseStatus status, CompletableFuture<Runnable> releaseWrite) {
      this.status = status;
      this.releaseWrite = releaseWrite;
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
      if (message instanceof HttpResponse && ((HttpResponse) message).status().equals(status)
          && releaseWrite.complete(() -> ctx.writeAndFlush(message, promise))) {
        return;
      }
      ctx.write(message, promise);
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
