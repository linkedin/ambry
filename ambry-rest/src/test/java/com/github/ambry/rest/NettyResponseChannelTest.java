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

import com.codahale.metrics.MetricRegistry;
import com.github.ambry.account.Account;
import com.github.ambry.account.AccountBuilder;
import com.github.ambry.account.Container;
import com.github.ambry.account.ContainerBuilder;
import com.github.ambry.account.InMemAccountService;
import com.github.ambry.commons.Callback;
import com.github.ambry.config.NettyConfig;
import com.github.ambry.config.PerformanceConfig;
import com.github.ambry.frontend.ContainerMetrics;
import com.github.ambry.rest.BlobPayloadTransferListener.Direction;
import com.github.ambry.config.VerifiableProperties;
import com.github.ambry.utils.NettyByteBufLeakHelper;
import com.github.ambry.utils.TestUtils;
import com.github.ambry.utils.Utils;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOutboundHandler;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelProgressivePromise;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultChannelProgressivePromise;
import io.netty.channel.DefaultEventLoopGroup;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.local.LocalAddress;
import io.netty.channel.local.LocalChannel;
import io.netty.channel.local.LocalServerChannel;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.util.Attribute;
import io.netty.util.AttributeKey;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.EventExecutor;
import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.text.ParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;


/**
 * Tests functionality of {@link NettyResponseChannel}.
 * <p/>
 * To understand what each {@link TestingUri} is doing, refer to
 * {@link MockNettyMessageProcessor#handleRequest(HttpRequest)} and
 * {@link MockNettyMessageProcessor#handleContent(HttpContent)}.
 */
public class NettyResponseChannelTest {
  private static final String CONTAINER_METRIC_PREFIX =
      ContainerMetrics.class.getCanonicalName() + ".account___container___PostBlob";
  private static final AtomicLong LOCAL_CHANNEL_ID = new AtomicLong(0);
  private NettyByteBufLeakHelper nettyByteBufLeakHelper = new NettyByteBufLeakHelper();

  @Before
  public void before() {
    nettyByteBufLeakHelper.beforeTest();
  }

  @After
  public void after() {
    nettyByteBufLeakHelper.afterTest();
  }

  /**
   * Tests the common workflow of the {@link NettyResponseChannel} i.e., add some content to response body via
   * {@link NettyResponseChannel#write(ByteBuf, Callback)} and then complete the response.
   * <p/>
   * These responses have the header Transfer-Encoding set to chunked.
   * @throws Exception
   */
  @Test
  public void responsesWithTransferEncodingChunkedTest() throws Exception {
    String content = "@@randomContent@@@";
    String lastContent = "@@randomLastContent@@@";
    EmbeddedChannel channel = createEmbeddedChannel();
    MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    AtomicLong contentIdGenerator = new AtomicLong(0);

    final int ITERATIONS = 10;
    for (int i = 0; i < ITERATIONS; i++) {
      boolean isKeepAlive = i != (ITERATIONS - 1);
      HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST, "/", null);
      HttpUtil.setKeepAlive(httpRequest, isKeepAlive);
      channel.writeInbound(httpRequest);
      ArrayList<String> contents = new ArrayList<>();
      for (int j = 0; j <= i; j++) {
        String contentToSend = content + contentIdGenerator.getAndIncrement();
        channel.writeInbound(createContent(contentToSend, false));
        contents.add(contentToSend);
      }
      channel.writeInbound(createContent(lastContent, true));
      verifyCallbacks(processor);
      // first outbound has to be response.
      HttpResponse response = channel.readOutbound();
      assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
      assertTrue("Response must say 'Transfer-Encoding : chunked'", HttpUtil.isTransferEncodingChunked(response));
      // content echoed back.
      for (String srcOfTruth : contents) {
        HttpContent responseContent = channel.readOutbound();
        String returnedContent = RestTestUtils.getContentString(responseContent);
        responseContent.release();
        assertEquals("Content does not match with expected content", srcOfTruth, returnedContent);
      }
      HttpContent responseContent = channel.readOutbound();
      // last content echoed back.
      String returnedContent = RestTestUtils.getContentString(responseContent);
      responseContent.release();
      assertEquals("Content does not match with expected content", lastContent, returnedContent);
      // When the Transfer-Encoding is Chunked, response channel would send the last http content in the request as
      // regular http content and then send an empty last http content after that.
      assertTrue("Did not receive end marker", channel.readOutbound() instanceof LastHttpContent);
      assertEquals("Unexpected channel state on the server", isKeepAlive, channel.isActive());
    }
  }

  /**
   * Tests that requests can be correctly evaluated based on their performance (i.e. latency, bandwidth)
   * @throws Exception
   */
  @Test
  public void requestPerformanceEvaluationTest() throws Exception {
    long BANDWIDTH_THRESHOLD = 500L;
    long TIME_TO_FIRST_BYTE_THRESHOLD = 30L;
    String content = "@@randomContent@@@";
    MockNettyRequest.inboundBytes = content.length();
    Properties properties = new Properties();
    properties.put("performance.success.post.average.bandwidth.threshold", Long.toString(BANDWIDTH_THRESHOLD));
    properties.put("performance.success.get.average.bandwidth.threshold", Long.toString(BANDWIDTH_THRESHOLD));
    properties.put("performance.success.get.time.to.first.byte.threshold", Long.toString(TIME_TO_FIRST_BYTE_THRESHOLD));
    properties.put(PerformanceConfig.NON_SUCCESS_REST_REQUEST_TOTAL_TIME_THRESHOLD_STR,
        "{\"PUT\": \"35\",\"GET\": \"35\",\"POST\": \"35\",\"HEAD\": \"35\",\"DELETE\": \"35\"}");
    properties.put(PerformanceConfig.SUCCESS_REST_REQUEST_TOTAL_TIME_THRESHOLD_STR,
        "{\"PUT\": \"35\",\"GET\": \"35\",\"POST\": \"35\",\"HEAD\": \"35\",\"DELETE\": \"35\"}");
    PerformanceConfig config = new PerformanceConfig(new VerifiableProperties(properties));
    MockNettyMessageProcessor.useMockNettyRequest = true;
    MockNettyMessageProcessor.PERFORMANCE_CONFIG = config;

    // test "Satisfied" requests
    MockNettyRequest.roundTripTime = 30L;
    MockNettyRequest.timeToFirstByte = 25L;
    verifySatisfactionOfRequests(content, true);

    // test "Unsatisfied" requests
    MockNettyRequest.roundTripTime = 40L;
    MockNettyRequest.timeToFirstByte = 36L;
    verifySatisfactionOfRequests(content, false);

    // use OPTIONS request as an example, which should skip evaluation and mark as satisfied directly
    HttpRequest httpRequest =
        RestTestUtils.createFullRequest(HttpMethod.OPTIONS, TestingUri.ImmediateResponseComplete.toString(), null,
            TestUtils.getRandomBytes(18));
    sendRequestAndEvaluateResponsePerformance(httpRequest, null, HttpResponseStatus.OK, true);
  }

  /**
   * Tests the common workflow of the {@link NettyResponseChannel} i.e., add some content to response body via
   * {@link NettyResponseChannel#write(ByteBuffer, Callback)} and then complete the response.
   * <p/>
   * These responses have the header Content-Length set.
   * @throws Exception
   */
  @Test
  public void responsesWithContentLengthTest() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    final int ITERATIONS = 10;
    for (int i = 0; i < ITERATIONS; i++) {
      boolean isKeepAlive = i != (ITERATIONS - 1);
      HttpHeaders httpHeaders = new DefaultHttpHeaders();
      httpHeaders.set(MockNettyMessageProcessor.CHUNK_COUNT_HEADER_NAME, i);
      HttpRequest httpRequest =
          RestTestUtils.createRequest(HttpMethod.POST, TestingUri.ResponseWithContentLength.toString(), httpHeaders);
      HttpUtil.setKeepAlive(httpRequest, isKeepAlive);
      channel.writeInbound(httpRequest);
      verifyCallbacks(processor);

      // first outbound has to be response.
      HttpResponse response = channel.readOutbound();
      assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
      long contentLength = HttpUtil.getContentLength(response, NettyRequest.UNKNOWN_CONTENT_LENGTH);
      assertEquals("Unexpected Content-Length", MockNettyMessageProcessor.CHUNK.length * i, contentLength);
      if (contentLength == 0) {
        // special case. Since Content-Length is set, the response should be an instance of FullHttpResponse.
        assertTrue("Response not instance of FullHttpResponse", response instanceof FullHttpResponse);
      } else {
        HttpContent httpContent = null;
        for (int j = 0; j < i; j++) {
          httpContent = channel.readOutbound();
          byte[] returnedContent = new byte[httpContent.content().readableBytes()];
          httpContent.content().readBytes(returnedContent);
          httpContent.release();
          assertArrayEquals("Content does not match with expected content", MockNettyMessageProcessor.CHUNK,
              returnedContent);
        }
        // When we know the content-length, the last httpContent would be an instance of LastHttpContent and there is no
        // empty last http content following it.
        // the last HttpContent should also be an instance of LastHttpContent
        assertTrue("The last part of the content is not LastHttpContent", httpContent instanceof LastHttpContent);
      }
      assertEquals("Unexpected channel state on the server", isKeepAlive, channel.isActive());
    }
  }

  /**
   * Checks the case where no body needs to be returned but just a
   * {@link RestResponseChannel#onResponseComplete(Exception)} is called on the server. This should return just
   * response metadata.
   */
  @Test
  public void noResponseBodyTest() {
    EmbeddedChannel channel = createEmbeddedChannel();

    // with Transfer-Encoding:Chunked
    HttpRequest httpRequest =
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ImmediateResponseComplete.toString(), null);
    channel.writeInbound(httpRequest);
    // There should be a response.
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    assertTrue("Response must say 'Transfer-Encoding : chunked'", HttpUtil.isTransferEncodingChunked(response));
    // since this is Transfer-Encoding:chunked, there should be a LastHttpContent
    assertTrue("Did not receive end marker", channel.readOutbound() instanceof LastHttpContent);
    assertTrue("Channel should be alive", channel.isActive());

    // with Content-Length set
    HttpHeaders headers = new DefaultHttpHeaders();
    headers.set(MockNettyMessageProcessor.CHUNK_COUNT_HEADER_NAME, 0);
    httpRequest = RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ImmediateResponseComplete.toString(), headers);
    HttpUtil.setKeepAlive(httpRequest, false);
    channel.writeInbound(httpRequest);
    // There should be a response.
    response = channel.readOutbound();
    assertEquals("Response must have Content-Length set to 0", 0,
        HttpUtil.getContentLength(response, NettyRequest.UNKNOWN_CONTENT_LENGTH));
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    // since Content-Length is set, the response should be an instance of FullHttpResponse.
    assertTrue("Response not instance of FullHttpResponse", response instanceof FullHttpResponse);
    assertFalse("Channel should not be alive", channel.isActive());
  }

  /**
   * Performs bad state transitions and verifies that they throw the right exceptions.
   * @throws Exception
   */
  @Test
  public void badStateTransitionsTest() throws Exception {
    // write after close.
    doBadStateTransitionTest(TestingUri.WriteAfterClose, IOException.class);

    // modify response data after it has been written to the channel
    doBadStateTransitionTest(TestingUri.ModifyResponseMetadataAfterWrite, IllegalStateException.class);
  }

  /**
   * Tests that no exceptions are thrown on repeating idempotent operations. Does <b><i>not</i></b> currently test that
   * state changes are idempotent.
   */
  @Test
  public void idempotentOperationsTest() {
    doIdempotentOperationsTest(TestingUri.MultipleClose);
    doIdempotentOperationsTest(TestingUri.MultipleOnResponseComplete);
  }

  /**
   * Tests behaviour of various functions of {@link NettyResponseChannel} under write failures.
   * @throws Exception
   */
  @Test
  public void behaviourUnderWriteFailuresTest() throws Exception {
    onResponseCompleteUnderWriteFailureTest(TestingUri.ImmediateResponseComplete);
    onResponseCompleteUnderWriteFailureTest(TestingUri.OnResponseCompleteWithNonRestException);

    // writing to channel with a outbound handler that generates an Exception
    String message = TestUtils.getRandomString(10);
    try {
      String content = "@@randomContent@@@";
      MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
      ChannelOutboundHandler badOutboundHandler = new ExceptionOutboundHandler(new Exception(message));
      EmbeddedChannel channel = new EmbeddedChannel(badOutboundHandler, processor);
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      // channel has been closed because of write failure
      channel.writeInbound(createContent(content, true));
      verifyCallbacks(processor);
      fail("Callback for write would have thrown an Exception");
    } catch (Exception e) {
      assertEquals("Exception not as expected", message, e.getMessage());
    }

    // writing to channel with a outbound handler that encounters a ClosedChannelException
    try {
      String content = "@@randomContent@@@";
      MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
      ChannelOutboundHandler badOutboundHandler = new ExceptionOutboundHandler(new ClosedChannelException());
      EmbeddedChannel channel = new EmbeddedChannel(badOutboundHandler, processor);
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      // channel has been closed because of write failure
      channel.writeInbound(createContent(content, true));
      verifyCallbacks(processor);
      fail("Callback for write would have thrown an Exception");
    } catch (IOException e) {
      assertTrue("Should be recognized as a client termination", Utils.isPossibleClientTermination(e));
    }

    // writing to channel with a outbound handler that generates an Error
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    EmbeddedChannel channel = new EmbeddedChannel(new ErrorOutboundHandler(), processor);
    try {
      channel.writeInbound(
          RestTestUtils.createRequest(HttpMethod.GET, TestingUri.WriteFailureWithThrowable.toString(), null));
      verifyCallbacks(processor);
    } catch (Error e) {
      assertEquals("Unexpected error", ErrorOutboundHandler.ERROR_MESSAGE, e.getMessage());
    }

    channel = createEmbeddedChannel();
    processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidway.toString(), null));
    verifyCallbacks(processor);
    assertFalse("Channel is not closed at the remote end", channel.isActive());
  }

  /**
   * Asks the server to write more data than the set Content-Length and checks behavior.
   * @throws Exception
   */
  @Test
  public void writeMoreThanContentLengthTest() throws Exception {
    doWriteMoreThanContentLengthTest(0);
    doWriteMoreThanContentLengthTest(5);
  }

  /**
   * Tests handling of content that is larger than write buffer size. In this test case, the write buffer low and high
   * watermarks are requested to be set to 1 and 2 respectively so the content will be written byte by byte into the
   * {@link NettyResponseChannel}. This does <b><i>not</i></b> test for the same situation in a async scenario since
   * {@link EmbeddedChannel} only provides blocking semantics.
   * @throws IOException
   */
  @Test
  public void fillWriteBufferTest() throws IOException {
    String content = "@@randomContent@@@";
    String lastContent = "@@randomLastContent@@@";
    EmbeddedChannel channel = createEmbeddedChannel();
    HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.GET, TestingUri.FillWriteBuffer.toString(), null);
    HttpUtil.setKeepAlive(httpRequest, false);
    channel.writeInbound(httpRequest);
    channel.writeInbound(createContent(content, false));
    channel.writeInbound(createContent(lastContent, true));

    // first outbound has to be response.
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    // content echoed back.
    StringBuilder returnedContent = new StringBuilder();
    while (returnedContent.length() < content.length()) {
      HttpContent responseContent = channel.readOutbound();
      returnedContent.append(RestTestUtils.getContentString(responseContent));
      responseContent.release();
    }
    assertEquals("Content does not match with expected content", content, returnedContent.toString());
    // last content echoed back.
    StringBuilder returnedLastContent = new StringBuilder();
    while (returnedLastContent.length() < lastContent.length()) {
      HttpContent responseContent = channel.readOutbound();
      returnedLastContent.append(RestTestUtils.getContentString(responseContent));
      responseContent.release();
    }
    assertEquals("Content does not match with expected content", lastContent, returnedLastContent.toString());
    assertFalse("Channel not closed on the server", channel.isActive());
  }

  /**
   * Sends a request with certain headers that will copied into the response. Checks the response for those headers to
   * see that values match.
   * @throws ParseException
   */
  @Test
  public void headersPresenceTest() throws ParseException {
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.CopyHeaders.toString());
    HttpUtil.setKeepAlive(request, false);
    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = channel.readOutbound();
    assertFalse("Channel not closed on the server", channel.isActive());

    checkHeaders(request, response);
  }

  /**
   * Tests when setting internal send-failure-reason back to client.
   * @throws Exception
   */
  @Test
  public void setFailureReasonInResponseTest() throws Exception {
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetFailureReasonInResponse.toString());
    HttpUtil.setKeepAlive(request, false);

    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR, response.status());
    assertEquals(TestingUri.SetFailureReasonInResponse.toString(),
        response.headers().get(NettyResponseChannel.FAILURE_REASON_HEADER));
    assertFalse("Channel not closed on the server", channel.isActive());

    request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetFailureReasonInResponseWithException.toString());
    HttpUtil.setKeepAlive(request, false);

    channel = createEmbeddedChannel();
    channel.writeInbound(request);

    response = channel.readOutbound();
    assertEquals(HttpResponseStatus.INTERNAL_SERVER_ERROR, response.status());
    assertFalse(response.headers().contains(NettyResponseChannel.FAILURE_REASON_HEADER));
    assertFalse("Channel not closed on the server", channel.isActive());
  }

  /**
   * Tests that no NPE occurs when the root cause of a RestServiceException has a null message (e.g.,
   * {@link java.util.concurrent.TimeoutException} created by {@link java.util.concurrent.CompletableFuture#orTimeout}).
   */
  @Test
  public void setFailureReasonNullMessageNoNpeTest() throws Exception {
    HttpRequest request =
        createRequestWithHeaders(HttpMethod.GET, TestingUri.SetFailureReasonInResponseWithNullMessage.toString());
    HttpUtil.setKeepAlive(request, false);

    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = channel.readOutbound();
    assertEquals(HttpResponseStatus.SERVICE_UNAVAILABLE, response.status());
    // No FAILURE_REASON_HEADER when root cause message is null — no NPE should be thrown
    assertFalse("Should not have failure reason header when root message is null",
        response.headers().contains(NettyResponseChannel.FAILURE_REASON_HEADER));
    assertFalse("Channel not closed on the server", channel.isActive());
  }

  /**
   * Sends null input to {@link NettyResponseChannel#setHeader(String, Object)} (through
   * {@link MockNettyMessageProcessor}) and tests for reaction.
   */
  @Test
  public void nullHeadersSetTest() {
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetNullHeader.toString());
    HttpUtil.setKeepAlive(request, false);
    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.ACCEPTED, response.status());
    assertFalse("Channel not closed on the server", channel.isActive());
  }

  /**
   * Tries different exception scenarios for {@link NettyResponseChannel#setRequest(NettyRequest)}.
   */
  @Test
  public void setRequestTest() {
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetRequest.toString());
    HttpUtil.setKeepAlive(request, false);
    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.ACCEPTED, response.status());
    assertFalse("Channel not closed on the server", channel.isActive());
  }

  /**
   * Tests setting of different available {@link ResponseStatus} codes and sees that they are recognized and converted
   * in {@link NettyResponseChannel}.
   * <p/>
   * If this test fails, a case for conversion probably needs to be added in {@link NettyResponseChannel}.
   */
  @Test
  public void setStatusTest() {
    // ask for every status to be set
    for (ResponseStatus expectedResponseStatus : ResponseStatus.values()) {
      HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetStatus.toString());
      request.headers().set(MockNettyMessageProcessor.STATUS_HEADER_NAME, expectedResponseStatus);
      HttpUtil.setKeepAlive(request, false);
      EmbeddedChannel channel = createEmbeddedChannel();
      channel.writeInbound(request);

      HttpResponse response = channel.readOutbound();
      try {
        assertEquals("Unexpected HTTP status code for " + expectedResponseStatus,
            expectedResponseStatus.getStatusCode(), response.status().code());
        assertFalse("Channel not closed on the server", channel.isActive());
      } finally {
        ReferenceCountUtil.release(response);
        channel.finishAndReleaseAll();
      }
    }
    // check if all the ResponseStatus codes were recognized.
    String metricName = MetricRegistry.name(NettyResponseChannel.class, "UnknownResponseStatusCount");
    long metricCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(metricName).getCount();
    assertEquals("Some of the ResponseStatus codes were not recognized", 0, metricCount);
  }

  /**
   * Verifies that {@link ResponseStatus#NotImplemented} maps to HTTP 501 and increments its dedicated counter without
   * polluting {@code InternalServerErrorCount} or {@code UnknownResponseStatusCount}.
   */
  @Test
  public void testNotImplementedStatusAndMetrics() {
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.SetStatus.toString());
    request.headers().set(MockNettyMessageProcessor.STATUS_HEADER_NAME, ResponseStatus.NotImplemented);
    HttpUtil.setKeepAlive(request, false);
    EmbeddedChannel channel = createEmbeddedChannel();
    MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    long notImplementedBefore = processor.getNettyMetrics().notImplementedErrorCount.getCount();
    long internalServerErrorBefore = processor.getNettyMetrics().internalServerErrorCount.getCount();
    long unknownStatusBefore = processor.getNettyMetrics().unknownResponseStatusCount.getCount();

    channel.writeInbound(request);
    HttpResponse response = channel.readOutbound();
    try {
      assertEquals("Unexpected response status", HttpResponseStatus.NOT_IMPLEMENTED, response.status());
      assertFalse("Channel not closed on the server", channel.isActive());
    } finally {
      ReferenceCountUtil.release(response);
      channel.finishAndReleaseAll();
    }
    assertEquals("NotImplementedErrorCount should increment by 1", notImplementedBefore + 1,
        processor.getNettyMetrics().notImplementedErrorCount.getCount());
    assertEquals("InternalServerErrorCount should not increment for 501", internalServerErrorBefore,
        processor.getNettyMetrics().internalServerErrorCount.getCount());
    assertEquals("UnknownResponseStatusCount should not increment for 501", unknownStatusBefore,
        processor.getNettyMetrics().unknownResponseStatusCount.getCount());
  }

  /**
   * Tests that error responses are correctly formed.
   */
  @Test
  public void errorResponseTest() {
    EmbeddedChannel channel = createEmbeddedChannel();
    for (RestServiceErrorCode errorCode : RestServiceErrorCode.values()) {
      for (boolean includeExceptionMessageInResponse : new boolean[]{true, false}) {
        HttpHeaders httpHeaders = new DefaultHttpHeaders();
        httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, errorCode);
        if (includeExceptionMessageInResponse) {
          httpHeaders.set(MockNettyMessageProcessor.INCLUDE_EXCEPTION_MESSAGE_IN_RESPONSE_HEADER_NAME, "true");
        }
        channel.writeInbound(
            RestTestUtils.createRequest(HttpMethod.HEAD, TestingUri.OnResponseCompleteWithRestException.toString(),
                httpHeaders));
        HttpResponse response = channel.readOutbound();
        HttpResponseStatus expectedStatus = getExpectedHttpResponseStatus(errorCode);
        assertEquals("Unexpected response status", expectedStatus, response.status());
        boolean containsFailureReasonHeader = response.headers().contains(NettyResponseChannel.FAILURE_REASON_HEADER);
        if (expectedStatus == HttpResponseStatus.BAD_REQUEST
            || expectedStatus == HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE || includeExceptionMessageInResponse) {
          assertTrue("Could not find failure reason header.", containsFailureReasonHeader);
        } else {
          assertFalse("Should not have found failure reason header.", containsFailureReasonHeader);
        }
        if (HttpStatusClass.CLIENT_ERROR.contains(response.status().code())) {
          assertEquals("Wrong error code", errorCode,
              RestServiceErrorCode.valueOf(response.headers().get(NettyResponseChannel.ERROR_CODE_HEADER)));
        } else {
          assertFalse("Should not have found error code header",
              response.headers().contains(NettyResponseChannel.ERROR_CODE_HEADER));
        }
        if (expectedStatus == HttpResponseStatus.METHOD_NOT_ALLOWED) {
          assertEquals("Unexpected value for " + HttpHeaderNames.ALLOW,
              MockNettyMessageProcessor.METHOD_NOT_ALLOWED_ALLOW_HEADER_VALUE,
              response.headers().get(HttpHeaderNames.ALLOW));
        }
        if (response instanceof FullHttpResponse) {
          // assert that there is no content
          assertEquals("The response should not contain content", 0,
              ((FullHttpResponse) response).content().readableBytes());
        } else {
          HttpContent content = channel.readOutbound();
          assertTrue("End marker should be received", content instanceof LastHttpContent);
          content.release();
        }
        assertNull("There should be no more data in the channel", channel.readOutbound());
        boolean shouldBeAlive = !NettyResponseChannel.CLOSE_CONNECTION_ERROR_STATUSES.contains(expectedStatus);
        assertEquals("Channel state (open/close) not as expected", shouldBeAlive, channel.isActive());
        assertEquals("Connection header should be consistent with channel state", shouldBeAlive,
            HttpUtil.isKeepAlive(response));
        if (!shouldBeAlive) {
          channel = createEmbeddedChannel();
        }
      }
    }
    channel.close();
  }

  @Test
  public void testBlobPayloadDownloadWaitsForSuccessfulCompletion() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      Account account = trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] firstChunk = {1, 2, 3};
      byte[] secondChunk = {4, 5};
      long returnedBytes = firstChunk.length + secondChunk.length;
      response.setStatus(ResponseStatus.PartialContent);
      response.setHeader(RestUtils.Headers.CONTENT_LENGTH, returnedBytes);
      response.setHeader(RestUtils.Headers.BLOB_SIZE, 100);
      response.write(ByteBuffer.wrap(firstChunk), null).get(5, TimeUnit.SECONDS);
      response.write(ByteBuffer.wrap(secondChunk), null).get(5, TimeUnit.SECONDS);
      verifyNoInteractions(listener);

      response.onResponseComplete(null);
      response.onResponseComplete(null);
      channel.runPendingTasks();
      verify(listener).onTransferComplete(Direction.DOWNLOAD, account, account.getContainerById((short) 2),
          returnedBytes);
      verifyNoMoreInteractions(listener);
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadChunkedDownload() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      RestRequest request = processor.getRequest();
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      Account account = trackBlobPayload(request, Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] firstChunk = {1, 2, 3};
      byte[] secondChunk = {4, 5};
      assertEquals(firstChunk.length, response.write(ByteBuffer.wrap(firstChunk), null).get(5, TimeUnit.SECONDS)
          .longValue());
      assertEquals(secondChunk.length, response.write(ByteBuffer.wrap(secondChunk), null).get(5, TimeUnit.SECONDS)
          .longValue());
      verifyNoInteractions(listener);

      response.onResponseComplete(null);
      channel.runPendingTasks();
      assertChunkedBlobResponse(channel, firstChunk.length, secondChunk.length);
      assertFalse("Netty finished writing the response", request.isOpen());
      verify(listener).onTransferComplete(Direction.DOWNLOAD, account, account.getContainerById((short) 2),
          firstChunk.length + secondChunk.length);
      verifyNoMoreInteractions(listener);
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadDownloadIsNotRecordedAfterTermination() throws Exception {
    for (boolean clientAbort : new boolean[]{true, false}) {
      EmbeddedChannel channel = createEmbeddedChannel();
      try {
        channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
        MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
        RestRequest request = processor.getRequest();
        BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
        trackBlobPayload(request, Direction.DOWNLOAD, listener);
        NettyResponseChannel response = processor.getRestResponseChannel();
        byte[] payload = {1, 2, 3};
        assertEquals(payload.length, response.write(ByteBuffer.wrap(payload), null).get(5, TimeUnit.SECONDS)
            .longValue());
        // Mark termination without closing the channel so the final write can still succeed.
        RestRequestMetricsTracker tracker = request.getMetricsTracker();
        assertTrue(clientAbort ? tracker.markClientAborted(false) : tracker.markIdleTimeoutTermination());

        response.onResponseComplete(null);
        channel.runPendingTasks();
        assertChunkedBlobResponse(channel, payload.length);
        assertFalse("Netty finished writing the response", request.isOpen());
        verifyNoInteractions(listener);
      } finally {
        channel.finishAndReleaseAll();
      }
    }
  }

  private static void assertChunkedBlobResponse(EmbeddedChannel channel, int... chunkLengths) {
    HttpResponse headers = channel.readOutbound();
    try {
      assertEquals(HttpResponseStatus.OK, headers.status());
      assertTrue(HttpUtil.isTransferEncodingChunked(headers));
      assertFalse(HttpUtil.isContentLengthSet(headers));
    } finally {
      ReferenceCountUtil.release(headers);
    }
    for (int length : chunkLengths) {
      HttpContent content = channel.readOutbound();
      try {
        assertFalse("Expected a body chunk", content instanceof LastHttpContent);
        assertEquals(length, content.content().readableBytes());
      } finally {
        ReferenceCountUtil.release(content);
      }
    }
    HttpContent end = channel.readOutbound();
    try {
      assertTrue("Expected the final chunk", end instanceof LastHttpContent);
      assertEquals(0, end.content().readableBytes());
    } finally {
      ReferenceCountUtil.release(end);
    }
    assertNull(channel.readOutbound());
  }

  @Test
  public void testBlobPayloadMultipartUploadExcludesFraming() throws Exception {
    MetricRegistry registry = new MetricRegistry();
    NettyMetrics nettyMetrics = new NettyMetrics(registry);
    VerifiableProperties properties = new VerifiableProperties(new Properties());
    EmbeddedChannel channel = new EmbeddedChannel(new ChunkedWriteHandler(), new ChannelInboundHandlerAdapter());
    try {
      String payload = "blob-payload";
      String boundary = "part-boundary";
      byte[] multipart = ("--" + boundary + "\r\nContent-Disposition: form-data; name=\""
          + RestUtils.MultipartPost.BLOB_PART + "\"; filename=\"blob\"\r\n"
          + "Content-Type: application/octet-stream\r\n\r\n" + payload + "\r\n--" + boundary + "--\r\n")
          .getBytes(StandardCharsets.US_ASCII);
      HttpHeaders headers = new DefaultHttpHeaders().set(HttpHeaderNames.CONTENT_TYPE,
          "multipart/form-data; boundary=" + boundary);
      NettyMultipartRequest request = new NettyMultipartRequest(
          RestTestUtils.createRequest(HttpMethod.POST, "/", headers), channel, nettyMetrics, Collections.emptySet(),
          Long.MAX_VALUE);
      request.getMetricsTracker().injectMetrics(new RestRequestMetrics(getClass(), "MultipartPayload", registry));
      HttpContent content = new DefaultLastHttpContent(Unpooled.wrappedBuffer(multipart));
      try {
        request.addContent(content);
        request.prepare();
        assertEquals(multipart.length, request.getBytesReceived());
        BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
        Account account = trackBlobPayload(request, Direction.UPLOAD, listener);
        NettyResponseChannel response = new NettyResponseChannel(channel.pipeline().lastContext(), nettyMetrics,
            new PerformanceConfig(properties), new NettyConfig(properties));
        response.setRequest(request);
        response.setStatus(ResponseStatus.Created);
        response.setHeader(RestUtils.Headers.CONTENT_LENGTH, 0);
        verifyNoInteractions(listener);
        response.onResponseComplete(null);
        verify(listener).onTransferComplete(Direction.UPLOAD, account, account.getContainerById((short) 2),
            payload.length());
        verifyNoMoreInteractions(listener);
      } finally {
        request.close();
        content.release();
      }
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadDownloadIsNotRecordedWhenLastWriteFails() throws Exception {
    ChannelOutboundHandlerAdapter failLastContent = new ChannelOutboundHandlerAdapter() {
      @Override
      public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
        if (msg instanceof LastHttpContent && !(msg instanceof HttpResponse)) {
          ReferenceCountUtil.release(msg);
          promise.setFailure(new ClosedChannelException());
        } else {
          ctx.write(msg, promise);
        }
      }
    };
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    EmbeddedChannel channel = new EmbeddedChannel(failLastContent, new ChunkedWriteHandler(), processor);
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] payload = {1, 2, 3};
      assertEquals(payload.length,
          response.write(ByteBuffer.wrap(payload), null).get(5, TimeUnit.SECONDS).longValue());
      assertEquals(HttpResponseStatus.OK, ((HttpResponse) channel.readOutbound()).status());
      response.onResponseComplete(null);
      channel.runPendingTasks();
      assertFalse("The final write failed", processor.getRequest().isOpen());
      verifyNoInteractions(listener);
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadDownloadIsNotRecordedWhenHandlingFailsAfterFinalWrite() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] payload = {1, 2, 3};
      response.setHeader(RestUtils.Headers.CONTENT_LENGTH, payload.length);
      assertEquals(payload.length,
          response.write(ByteBuffer.wrap(payload), null).get(5, TimeUnit.SECONDS).longValue());
      response.onResponseComplete(new IOException("response stream failed"));
      response.onResponseComplete(null);
      channel.runPendingTasks();
      verifyNoInteractions(listener);
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadDownloadIsNotRecordedForShortBody() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] payload = {1, 2, 3};
      response.setHeader(RestUtils.Headers.CONTENT_LENGTH, payload.length + 1);
      assertEquals(payload.length,
          response.write(ByteBuffer.wrap(payload), null).get(5, TimeUnit.SECONDS).longValue());
      response.onResponseComplete(null);
      channel.runPendingTasks();
      assertFalse("Netty finished writing the response", processor.getRequest().isOpen());
      verifyNoInteractions(listener);
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadRequiresFinalSuccessAndResolvedTenant() throws Exception {
    for (ResponseStatus status : Arrays.asList(ResponseStatus.Continue, ResponseStatus.NotModified,
        ResponseStatus.Accepted)) {
      EmbeddedChannel channel = createEmbeddedChannel();
      try {
        channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
        MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
        BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
        trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
        if (status.isSuccess()) {
          processor.getRequest().setArg(RestUtils.InternalKeys.TARGET_CONTAINER_KEY, "client-provided-value");
        }
        NettyResponseChannel response = processor.getRestResponseChannel();
        response.setStatus(status);
        response.setHeader(RestUtils.Headers.CONTENT_LENGTH, 0);
        response.onResponseComplete(null);
        channel.runPendingTasks();
        FullHttpResponse outbound = channel.readOutbound();
        try {
          assertEquals(status.getStatusCode(), outbound.status().code());
          verifyNoInteractions(listener);
        } finally {
          outbound.release();
        }
      } finally {
        channel.finishAndReleaseAll();
      }
    }
  }

  @Test
  public void testBlobPayloadDownloadIsRecordedForUnknownAccount() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      RestRequest request = processor.getRequest();
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      request.setArg(RestUtils.InternalKeys.TARGET_ACCOUNT_KEY, InMemAccountService.UNKNOWN_ACCOUNT);
      request.setArg(RestUtils.InternalKeys.TARGET_CONTAINER_KEY, Container.DEFAULT_PUBLIC_CONTAINER);
      request.getMetricsTracker().trackBlobPayloadTransfer(Direction.DOWNLOAD, listener);
      NettyResponseChannel response = processor.getRestResponseChannel();
      byte[] payload = {1, 2, 3};
      response.setHeader(RestUtils.Headers.CONTENT_LENGTH, payload.length);
      assertEquals(payload.length,
          response.write(ByteBuffer.wrap(payload), null).get(5, TimeUnit.SECONDS).longValue());
      response.onResponseComplete(null);
      channel.runPendingTasks();
      HttpResponse outbound = channel.readOutbound();
      try {
        assertEquals(HttpResponseStatus.OK, outbound.status());
        assertFalse("Netty finished writing the response", request.isOpen());
        verify(listener).onTransferComplete(Direction.DOWNLOAD, InMemAccountService.UNKNOWN_ACCOUNT,
            Container.DEFAULT_PUBLIC_CONTAINER, payload.length);
        verifyNoMoreInteractions(listener);
      } finally {
        ReferenceCountUtil.release(outbound);
      }
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  @Test
  public void testBlobPayloadListenerFailureDoesNotChangeResponse() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      BlobPayloadTransferListener listener = mock(BlobPayloadTransferListener.class);
      Account account = trackBlobPayload(processor.getRequest(), Direction.DOWNLOAD, listener);
      Container container = account.getContainerById((short) 2);
      doThrow(new IllegalStateException("exporter failed"))
          .when(listener).onTransferComplete(Direction.DOWNLOAD, account, container, 0);
      NettyResponseChannel response = processor.getRestResponseChannel();
      response.setHeader(RestUtils.Headers.CONTENT_LENGTH, 0);
      response.onResponseComplete(null);
      channel.runPendingTasks();
      FullHttpResponse outbound = channel.readOutbound();
      try {
        assertEquals(HttpResponseStatus.OK, outbound.status());
        assertEquals(0, outbound.content().readableBytes());
        verify(listener).onTransferComplete(Direction.DOWNLOAD, account, container, 0);
        assertFalse("Request should close even if the exporter fails", processor.getRequest().isOpen());
      } finally {
        outbound.release();
      }
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  private static Account trackBlobPayload(RestRequest request, Direction direction,
      BlobPayloadTransferListener listener) {
    short accountId = 1;
    Container container = new ContainerBuilder((short) 2, "payload-container", Container.ContainerStatus.ACTIVE, "",
        accountId).build();
    Account account = new AccountBuilder(accountId, "payload-account", Account.AccountStatus.ACTIVE)
        .containers(Collections.singletonList(container)).build();
    request.setArg(RestUtils.InternalKeys.TARGET_ACCOUNT_KEY, account);
    request.setArg(RestUtils.InternalKeys.TARGET_CONTAINER_KEY, container);
    request.getMetricsTracker().trackBlobPayloadTransfer(direction, listener);
    return account;
  }

  @Test
  public void testResponseTtfbSeparatesHeaderStatusClasses() throws Exception {
    ResponseStatus[] statuses = {ResponseStatus.Ok, ResponseStatus.Created, ResponseStatus.Accepted,
        ResponseStatus.NoContent, ResponseStatus.PartialContent, ResponseStatus.NotModified, ResponseStatus.BadRequest,
        ResponseStatus.Unauthorized, ResponseStatus.Forbidden, ResponseStatus.NotFound, ResponseStatus.TooManyRequests,
        ResponseStatus.InternalServerError, ResponseStatus.NotImplemented, ResponseStatus.ServiceUnavailable,
        ResponseStatus.InsufficientCapacity};
    String[] populations = {"Successful", "Successful", "Successful", "Successful", "Successful", "Successful",
        "ClientError", "ClientError", "ClientError", "ClientError", "ClientError", "ServerError", "ServerError",
        "ServerError", "ServerError"};
    for (int i = 0; i < statuses.length; i++) {
      for (HttpMethod method : new HttpMethod[]{HttpMethod.GET, HttpMethod.HEAD}) {
        EmbeddedChannel channel = createEmbeddedChannel();
        try {
          channel.writeInbound(RestTestUtils.createRequest(method, "/", null));
          MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
          MetricRegistry registry = new MetricRegistry();
          RestRequestMetrics metrics = new RestRequestMetrics(getClass(), "Response", registry);
          processor.getRequest().getMetricsTracker().injectMetrics(metrics);
          NettyResponseChannel responseChannel = processor.getRestResponseChannel();
          responseChannel.setStatus(statuses[i]);
          responseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH, 0);
          responseChannel.onResponseComplete(null);
          channel.runPendingTasks();
          String prefix = getClass().getName() + ".Response";
          for (String population : new String[]{"Successful", "ClientError", "ServerError"}) {
            String histogramName = prefix + population + "ResponseNioTimeToFirstByteInMs";
            assertNotNull("Missing response TTFB histogram " + histogramName, registry.getHistograms().get(histogramName));
            long expected = population.equals(populations[i]) ? 1 : 0;
            assertEquals(statuses[i] + " " + method, expected, registry.getHistograms().get(histogramName).getCount());
            assertEquals(expected, registry.getMeters().get(prefix + population + "ResponseTtfbSampleRate").getCount());
          }
          assertEquals(1, metrics.nioTimeToFirstByteInMs.getCount());
          assertEquals(1, metrics.operationCount.getCount());
          assertEquals(1, metrics.operationRate.getCount());
          assertEquals(0, registry.getCounters().get(prefix + "ResponseTtfbMissingCount").getCount());
          assertEquals(statuses[i].isServerError() ? 1 : 0, metrics.serverErrorCount.getCount());
          assertEquals(statuses[i] == ResponseStatus.NotFound ? 1 : 0, metrics.notFoundCount.getCount());
          responseChannel.onResponseComplete(new IOException("late cleanup"));
          processor.getRequest().getMetricsTracker().recordMetrics();
          assertEquals(1, metrics.operationCount.getCount());
        } finally {
          channel.finishAndReleaseAll();
        }
      }
    }
  }

  @Test
  public void testResponseTtfbRecordsDeliveredErrors() throws Exception {
    RestServiceErrorCode[] codes = {RestServiceErrorCode.NotFound, RestServiceErrorCode.TooManyRequests,
        RestServiceErrorCode.InternalServerError, RestServiceErrorCode.ServiceUnavailable,
        RestServiceErrorCode.HostLevelThrottled};
    String[] populations = {"ClientError", "ClientError", "ServerError", "ServerError", "ServerError"};
    for (int i = 0; i < codes.length; i++) {
      EmbeddedChannel channel = createEmbeddedChannel();
      try {
        channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
        MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
        MetricRegistry registry = new MetricRegistry();
        RestRequestMetrics metrics = new RestRequestMetrics(getClass(), "ErrorResponse", registry);
        processor.getRequest().getMetricsTracker().injectMetrics(metrics);
        long throttledBefore = processor.getNettyMetrics().hostLevelThrottledCount.getCount();
        long unavailableBefore = processor.getNettyMetrics().serviceUnavailableErrorCount.getCount();
        processor.getRestResponseChannel().onResponseComplete(new RestServiceException("error", codes[i]));
        channel.runPendingTasks();
        String prefix = getClass().getName() + ".ErrorResponse" + populations[i];
        assertEquals(codes[i].toString(), 1,
            registry.getHistograms().get(prefix + "ResponseNioTimeToFirstByteInMs").getCount());
        assertEquals(1, registry.getMeters().get(prefix + "ResponseTtfbSampleRate").getCount());
        assertEquals(0, metrics.successfulResponseNioTimeToFirstByteInMs.getCount());
        assertEquals(1, metrics.operationError.getCount());
        assertEquals(1, metrics.nioTimeToFirstByteInMs.getCount());
        assertEquals(i < 2 ? 0 : 1, metrics.serverErrorCount.getCount());
        if (codes[i] == RestServiceErrorCode.HostLevelThrottled) {
          assertEquals(throttledBefore + 1, processor.getNettyMetrics().hostLevelThrottledCount.getCount());
          assertEquals(unavailableBefore, processor.getNettyMetrics().serviceUnavailableErrorCount.getCount());
        }
      } finally {
        channel.finishAndReleaseAll();
      }
    }
  }

  @Test
  public void testResponseTtfbKeepsHeaderStatusWhenStreamFails() throws Exception {
    for (ResponseStatus status : new ResponseStatus[]{ResponseStatus.Ok, ResponseStatus.PartialContent}) {
      for (boolean failAfterHeaders : new boolean[]{false, true}) {
        EmbeddedChannel channel = createEmbeddedChannel();
        try {
          channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
          MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
          RestRequestMetrics metrics = new RestRequestMetrics(getClass(), "Stream", new MetricRegistry());
          processor.getRequest().getMetricsTracker().injectMetrics(metrics);
          NettyResponseChannel responseChannel = processor.getRestResponseChannel();
          responseChannel.setStatus(status);
          responseChannel.write(ByteBuffer.wrap(new byte[]{1, 2, 3}), null);
          assertEquals(0, metrics.successfulResponseNioTimeToFirstByteInMs.getCount());
          responseChannel.onResponseComplete(failAfterHeaders ? new IOException("body failed") : null);
          channel.runPendingTasks();
          assertEquals(1, metrics.successfulResponseNioTimeToFirstByteInMs.getCount());
          assertEquals(1, metrics.successfulResponseTtfbSampleRate.getCount());
          assertEquals(failAfterHeaders ? 1 : 0, metrics.operationError.getCount());
          assertEquals(0, metrics.serverErrorResponseNioTimeToFirstByteInMs.getCount());
          assertEquals(1, metrics.operationCount.getCount());
          assertEquals(1, metrics.nioTimeToFirstByteInMs.getCount());
        } finally {
          channel.finishAndReleaseAll();
        }
      }
    }
  }

  @Test
  public void testNotFoundAccountingOnResponseComplete() throws Exception {
    for (boolean useException : new boolean[]{false, true}) {
      EmbeddedChannel channel = createEmbeddedChannel();
      try {
        channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, "/", null));
        MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
        RestRequestMetrics metrics = new RestRequestMetrics(getClass(), "GetBlob", new MetricRegistry());
        processor.getRequest().getMetricsTracker().injectMetrics(metrics);
        NettyResponseChannel responseChannel = processor.getRestResponseChannel();
        long globalNotFoundBefore = processor.getNettyMetrics().notFoundCount.getCount();
        RestServiceException exception = new RestServiceException("missing blob", RestServiceErrorCode.NotFound);
        if (!useException) {
          responseChannel.setStatus(ResponseStatus.NotFound);
        }
        responseChannel.onResponseComplete(useException ? exception : null);
        HttpResponse response = channel.readOutbound();
        try {
          assertEquals(HttpResponseStatus.NOT_FOUND, response.status());
        } finally {
          ReferenceCountUtil.release(response);
        }
        assertEquals(1, metrics.notFoundCount.getCount());
        responseChannel.onResponseComplete(exception);
        processor.getRequest().getMetricsTracker().recordMetrics();
        assertEquals(1, metrics.notFoundCount.getCount());
        assertEquals(1, metrics.operationCount.getCount());
        assertEquals(0, metrics.serverErrorCount.getCount());
        assertEquals(globalNotFoundBefore + 1, processor.getNettyMetrics().notFoundCount.getCount());
      } finally {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that tracking headers are copied over correctly for error responses.
   */
  @Test
  public void errorResponseTrackingHeadersTest() {
    EmbeddedChannel channel = createEmbeddedChannel();
    for (boolean shouldTrackingHeadersExist : new boolean[]{true, false}) {
      TestingUri uri;
      HttpHeaders httpHeaders;
      HttpResponse response;
      for (RestServiceErrorCode errorCode : RestServiceErrorCode.values()) {
        httpHeaders = new DefaultHttpHeaders();
        if (shouldTrackingHeadersExist) {
          addTrackingHeaders(httpHeaders);
        }
        uri = shouldTrackingHeadersExist ? TestingUri.CopyHeadersAndOnResponseCompleteWithRestException
            : TestingUri.OnResponseCompleteWithRestException;
        httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, errorCode);
        channel.writeInbound(RestTestUtils.createRequest(HttpMethod.HEAD, uri.toString(), httpHeaders));
        response = channel.readOutbound();
        verifyTrackingHeaders(response, shouldTrackingHeadersExist);
      }
      httpHeaders = new DefaultHttpHeaders();
      if (shouldTrackingHeadersExist) {
        addTrackingHeaders(httpHeaders);
      }
      uri = shouldTrackingHeadersExist ? TestingUri.CopyHeadersAndOnResponseCompleteWithNonRestException
          : TestingUri.OnResponseCompleteWithNonRestException;
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.HEAD, uri.toString(), httpHeaders));
      response = channel.readOutbound();
      verifyTrackingHeaders(response, shouldTrackingHeadersExist);
    }
  }

  /**
   * Tests keep-alive for different HTTP methods and error statuses.
   */
  @Test
  public void keepAliveTest() {
    HttpMethod[] HTTP_METHODS = {HttpMethod.POST, HttpMethod.PUT, HttpMethod.GET, HttpMethod.HEAD, HttpMethod.DELETE};
    EmbeddedChannel channel = createEmbeddedChannel();
    for (HttpMethod httpMethod : HTTP_METHODS) {
      for (RestServiceErrorCode errorCode : RestServiceErrorCode.values()) {
        channel = doKeepAliveTest(channel, httpMethod, errorCode, getExpectedHttpResponseStatus(errorCode), 0, null);
      }
      channel = doKeepAliveTest(channel, httpMethod, null, HttpResponseStatus.INTERNAL_SERVER_ERROR, 0, null);
      channel = doKeepAliveTest(channel, httpMethod, null, HttpResponseStatus.INTERNAL_SERVER_ERROR, 0, true);
      channel = doKeepAliveTest(channel, httpMethod, null, HttpResponseStatus.INTERNAL_SERVER_ERROR, 0, false);
    }
    // special test for put because the keep alive depends on content size (0 already tested above)
    channel = doKeepAliveTest(channel, HttpMethod.PUT, null, HttpResponseStatus.INTERNAL_SERVER_ERROR, 1, null);
    channel = doKeepAliveTest(channel, HttpMethod.PUT, null, HttpResponseStatus.INTERNAL_SERVER_ERROR, 100, null);
    channel.close();
  }

  /**
   * Tests that client initiated terminations don't count towards {@link HttpResponseStatus#INTERNAL_SERVER_ERROR}.
   */
  @Test
  public void clientEarlyTerminationTest() throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    TestingUri uri = TestingUri.OnResponseCompleteWithEarlyClientTermination;
    HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST, uri.toString(), null);
    HttpUtil.setKeepAlive(httpRequest, false);

    String brMetricName = MetricRegistry.name(NettyResponseChannel.class, "BadRequestCount");
    long brBeforeCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(brMetricName).getCount();
    String cetMetricName = MetricRegistry.name(NettyResponseChannel.class, "ClientEarlyTerminationCount");
    long cetBeforeCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(cetMetricName).getCount();

    channel.writeInbound(httpRequest);
    // first outbound has to be response.
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.BAD_REQUEST, response.status());
    if (!(response instanceof FullHttpResponse)) {
      // empty the channel
      while (channel.readOutbound() != null) {
      }
    }

    assertEquals("Client terminations should not count towards Bad request count", brBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(brMetricName).getCount());
    assertEquals("Client terminations should have been tracked", cetBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(cetMetricName).getCount());
  }

  /**
   * Tests that {@link NettyMetrics#internalServerErrorCount} is incremented unconditionally for generic internal
   * errors (same as before), and that {@link NettyMetrics#offlineInternalServerErrorOnlyCount} is additionally
   * incremented only when a generic internal failure occurs after response metadata (e.g. a 200) has already been
   * committed to the client AND the request's {@link RestUtils.Headers#SERVICE_ID} identifies it as a configured
   * offline (e.g. composite router secondary/parity-check) caller.
   */
  @Test
  public void offlineInternalServerErrorOnlyCountTest() throws Exception {
    String offlineServiceId = "ambry-offline-parity-checker";
    NettyConfig nettyConfigWithOfflineServiceId = new NettyConfig(new VerifiableProperties(new Properties() {
      {
        setProperty(NettyConfig.NETTY_SERVER_OFFLINE_SERVICE_IDS, offlineServiceId);
      }
    }));
    String iseMetricName = MetricRegistry.name(NettyResponseChannel.class, "InternalServerErrorCount");
    String offlineIseMetricName =
        MetricRegistry.name(NettyResponseChannel.class, "OfflineInternalServerErrorOnlyCount");
    long iseBeforeCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount();
    long offlineIseBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount();

    // generic exception before any response metadata has been sent -> internalServerErrorCount tracked, no offline
    // metric change even though the request is from the configured offline service ID, since the 500 reached the
    // wire.
    HttpHeaders offlineServiceHeaders = new DefaultHttpHeaders().set(RestUtils.Headers.SERVICE_ID, offlineServiceId);
    EmbeddedChannel channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.OnResponseCompleteWithNonRestException.toString(),
            offlineServiceHeaders));
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.INTERNAL_SERVER_ERROR, response.status());
    if (!(response instanceof FullHttpResponse)) {
      while (channel.readOutbound() != null) {
      }
    }
    assertEquals("internalServerErrorCount should have been tracked", iseBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount());
    assertEquals("offlineInternalServerErrorOnlyCount should not have changed", offlineIseBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount());

    // generic exception after response metadata (200) already committed, request from the configured offline
    // service ID -> internalServerErrorCount is still tracked exactly as before, and offlineInternalServerErrorOnlyCount
    // is additionally tracked since the 500 never reached the wire.
    iseBeforeCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount();
    offlineIseBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount();
    channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidway.toString(),
            offlineServiceHeaders));
    response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("internalServerErrorCount should still have been tracked", iseBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount());
    assertEquals("offlineInternalServerErrorOnlyCount should have been tracked", offlineIseBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount());

    // same already-committed-response scenario, but request is NOT from a configured offline service ID ->
    // internalServerErrorCount is still tracked, but offlineInternalServerErrorOnlyCount should not change.
    iseBeforeCount = MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount();
    offlineIseBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount();
    channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidway.toString(), null));
    response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("internalServerErrorCount should still have been tracked", iseBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(iseMetricName).getCount());
    assertEquals("offlineInternalServerErrorOnlyCount should not have changed", offlineIseBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineIseMetricName).getCount());
  }

  /**
   * Tests that {@link NettyMetrics#offlineServiceUnavailableOnlyCount} is incremented only when a genuine (non
   * host-level-throttled) 503 could not be delivered to the client because response metadata (e.g. a 200) had
   * already been committed, AND the request's {@link RestUtils.Headers#SERVICE_ID} identifies it as a configured
   * offline caller. Host-level-throttled drops, which share the 503 wire status, must be excluded, matching how
   * {@link NettyMetrics#serviceUnavailableErrorCount} itself already excludes them; those are instead tracked via
   * {@link NettyMetrics#offlineHostLevelThrottledOnlyCount}.
   */
  @Test
  public void offlineServiceUnavailableOnlyCountTest() throws Exception {
    String offlineServiceId = "ambry-offline-parity-checker";
    NettyConfig nettyConfigWithOfflineServiceId = new NettyConfig(new VerifiableProperties(new Properties() {
      {
        setProperty(NettyConfig.NETTY_SERVER_OFFLINE_SERVICE_IDS, offlineServiceId);
      }
    }));
    String offlineSuMetricName =
        MetricRegistry.name(NettyResponseChannel.class, "OfflineServiceUnavailableOnlyCount");
    String offlineHltMetricName =
        MetricRegistry.name(NettyResponseChannel.class, "OfflineHostLevelThrottledOnlyCount");
    HttpHeaders offlineServiceHeaders = new DefaultHttpHeaders().set(RestUtils.Headers.SERVICE_ID, offlineServiceId);

    // genuine ServiceUnavailable after response metadata (200) already committed, request from the configured
    // offline service ID -> offlineServiceUnavailableOnlyCount is tracked since the 503 never reached the wire.
    long offlineSuBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount();
    long offlineHltBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount();
    EmbeddedChannel channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidwayServiceUnavailable.toString(),
            offlineServiceHeaders));
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("offlineServiceUnavailableOnlyCount should have been tracked", offlineSuBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount());
    assertEquals("offlineHostLevelThrottledOnlyCount should not have changed", offlineHltBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount());

    // host-level-throttled drop after response metadata already committed, request from the configured offline
    // service ID -> offlineServiceUnavailableOnlyCount should NOT change (throttler-driven drops are excluded from
    // it), but offlineHostLevelThrottledOnlyCount should be tracked instead.
    offlineSuBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount();
    offlineHltBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount();
    channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidwayHostLevelThrottled.toString(),
            offlineServiceHeaders));
    response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("offlineServiceUnavailableOnlyCount should not have changed", offlineSuBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount());
    assertEquals("offlineHostLevelThrottledOnlyCount should have been tracked", offlineHltBeforeCount + 1,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount());

    // same genuine-ServiceUnavailable-after-commit scenario, but request is NOT from a configured offline service
    // ID -> offlineServiceUnavailableOnlyCount should not change.
    offlineSuBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount();
    channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidwayServiceUnavailable.toString(),
            null));
    response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("offlineServiceUnavailableOnlyCount should not have changed", offlineSuBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineSuMetricName).getCount());

    // same host-level-throttled-after-commit scenario, but request is NOT from a configured offline service ID ->
    // offlineHostLevelThrottledOnlyCount should not change.
    offlineHltBeforeCount =
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount();
    channel = createEmbeddedChannel(nettyConfigWithOfflineServiceId);
    channel.writeInbound(
        RestTestUtils.createRequest(HttpMethod.GET, TestingUri.ResponseFailureMidwayHostLevelThrottled.toString(),
            null));
    response = channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel is not closed at the remote end", channel.isActive());
    assertEquals("offlineHostLevelThrottledOnlyCount should not have changed", offlineHltBeforeCount,
        MockNettyMessageProcessor.METRIC_REGISTRY.getCounters().get(offlineHltMetricName).getCount());
  }

  /**
   * Tests that a recognizable client-termination exception without a network-boundary observation does not record a
   * per-container client abort.
   */
  @Test
  public void clientTerminationExceptionWithoutNetworkEvidenceTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    try {
      EmbeddedChannel channel = createEmbeddedChannel();
      HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST,
          TestingUri.OnResponseCompleteWithEarlyClientTermination.toString(), null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      // empty the channel so that the request is fully completed and its metrics recorded.
      while (channel.readOutbound() != null) {
      }

      assertEquals("An exception alone should not be treated as proof of a remote client termination", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("Client terminations should still count towards the container's bad request count", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "BadRequestCount").getCount());
      assertEquals("Client terminations should still count towards the container's client error count", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientErrorCount").getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
    }
  }

  /**
   * Tests that a closed-channel failure while writing a successful response records the client abort and its duration
   * without changing the existing success classification.
   */
  @Test
  public void clientAbortOnSuccessfulResponseWriteFailureTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
      channel = new EmbeddedChannel(new FailingResponseWriteHandler(HttpResponseStatus.OK),
          new ChunkedWriteHandler(), processor);
      long durationCountBefore = processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount();
      HttpRequest httpRequest =
          RestTestUtils.createRequest(HttpMethod.POST, TestingUri.ImmediateResponseComplete.toString(), null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      channel.runPendingTasks();

      assertEquals("The failed network write should record one client abort", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("A successful response should not enter the server-error abort subset", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("The existing success classification should be retained", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "SuccessCount").getCount());
      assertEquals("The response-write path should record the termination duration exactly once",
          durationCountBefore + 1, processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that a client disconnect while a genuine 500 response is being written records the general abort signal
   * without placing the existing server error in the subtractable subset.
   */
  @Test
  public void serverErrorResponseWriteFailureRecordsGeneralClientAbortTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
      channel = new EmbeddedChannel(new FailingResponseWriteHandler(HttpResponseStatus.INTERNAL_SERVER_ERROR),
          new ChunkedWriteHandler(), processor);
      long durationCountBefore = processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount();
      HttpRequest httpRequest =
          RestTestUtils.createRequest(HttpMethod.POST, TestingUri.OnResponseCompleteWithNonRestException.toString(),
              null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      channel.runPendingTasks();

      assertEquals("The original server error should remain visible", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorCount").getCount());
      assertEquals("The failed network write should record the general client abort", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("A late response-write disconnect should not enter the subtractable 5xx subset", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("The failed network write should record the client-termination duration",
          durationCountBefore + 1, processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that a failure while writing streamed response content records the client abort through the progressive
   * write callback.
   */
  @Test
  public void streamedResponseWriteFailureRecordsClientAbortTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
      channel =
          new EmbeddedChannel(new FailingChunkContentWriteHandler(), new ChunkedWriteHandler(), processor);
      long durationCountBefore = processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount();
      HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST, "/", null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      channel.writeInbound(createContent("@@randomContent@@@", true));
      channel.runPendingTasks();

      assertEquals("Expected one streamed-content callback", 1, processor.writeCallbacksToVerify.size());
      ChannelWriteCallback callback = processor.writeCallbacksToVerify.get(0);
      callback.compareWithFuture();
      assertTrue("The failed content write should retain a recognizable client-termination exception",
          Utils.isPossibleClientTermination(callback.exception));
      assertEquals("The failed streamed write should record one client abort", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("A successful response should not enter the server-error abort subset", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("The streamed-write path should record the termination duration exactly once",
          durationCountBefore + 1, processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that a synthetic closed-channel exception used to clean up a stray post-completion write does not claim the
   * request's client-termination outcome.
   */
  @Test
  public void syntheticCleanupFailureDoesNotRecordClientAbortTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      channel = createEmbeddedChannel();
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      long durationCountBefore = processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount();
      HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST, "/", null);
      HttpUtil.setKeepAlive(httpRequest, true);

      channel.writeInbound(httpRequest);
      channel.writeInbound(createContent("@@randomContent@@@", true));
      channel.runPendingTasks();
      verifyCallbacks(processor);
      NettyRequest request = processor.getRequest();
      NettyResponseChannel responseChannel = processor.getRestResponseChannel();
      Object outbound;
      while ((outbound = channel.readOutbound()) != null) {
        ReferenceCountUtil.release(outbound);
      }
      assertFalse("The completed request should be closed", request.isOpen());
      assertTrue("A keep-alive response should leave the network channel active", channel.isActive());
      assertEquals("The completed request should retain its success classification", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "SuccessCount").getCount());

      Future<Long> strayWrite = responseChannel.write(ByteBuffer.allocate(1), null);
      try {
        strayWrite.get(1, TimeUnit.SECONDS);
        fail("The stray write should fail during synthetic cleanup");
      } catch (ExecutionException e) {
        assertTrue("The cleanup should return a closed-channel failure",
            Utils.isPossibleClientTermination(e.getCause()));
      }

      // Normal completion already sealed the request metrics, so claim the tracker outcome directly to prove that the
      // synthetic cleanup path did not consume it.
      assertTrue("Synthetic cleanup must leave the request termination outcome unclaimed",
          request.getMetricsTracker().markIdleTimeoutTermination());
      assertEquals("Synthetic cleanup should not record a client abort", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("Synthetic cleanup should not record a client-termination duration", durationCountBefore,
          processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that a local content-length validation failure supplied through the progressive write future is not
   * attributed to a remote client termination.
   */
  @Test
  public void nonClientWriteFailureDoesNotRecordClientAbortTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      channel = createEmbeddedChannel();
      MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
      long durationCountBefore = processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount();
      HttpRequest httpRequest = RestTestUtils.createRequest(HttpMethod.POST, "/", null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      NettyRequest request = processor.getRequest();
      NettyResponseChannel responseChannel = processor.getRestResponseChannel();
      responseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH, 1);

      Future<Long> writeFuture = responseChannel.write(ByteBuffer.wrap(MockNettyMessageProcessor.CHUNK), null);
      try {
        writeFuture.get(1, TimeUnit.SECONDS);
        fail("Writing more than Content-Length should fail");
      } catch (ExecutionException e) {
        assertTrue("The write should fail with the local content-length validation error",
            e.getCause() instanceof IllegalStateException);
        assertTrue("The failure should identify the Content-Length overflow",
            e.getCause().getMessage().contains("greater than Content-Length set [1]"));
      }

      assertTrue("A local validation failure must leave the request termination outcome unclaimed",
          request.getMetricsTracker().markIdleTimeoutTermination());
      assertEquals("A local validation failure should not record a client abort", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("A local validation failure should not enter the server-error abort subset", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("A local validation failure should not record a client-termination duration", durationCountBefore,
          processor.getNettyMetrics().clientTerminatedRequestTimeInMs.getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that request-lifecycle state alone is not treated as client-abort provenance.
   */
  @Test
  public void requestChannelClosedWithoutNetworkEvidenceDoesNotRecordClientAbortTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    EmbeddedChannel channel = null;
    try {
      channel = createEmbeddedChannel();
      HttpHeaders headers = new DefaultHttpHeaders();
      headers.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME,
          RestServiceErrorCode.RequestChannelClosed);
      HttpRequest httpRequest =
          RestTestUtils.createRequest(HttpMethod.POST, TestingUri.OnResponseCompleteWithRestException.toString(),
              headers);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      HttpResponse response = channel.readOutbound();

      assertEquals("RequestChannelClosed should retain its existing response status",
          HttpResponseStatus.INTERNAL_SERVER_ERROR, response.status());
      assertEquals("RequestChannelClosed is not proof that the remote client closed the network", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("The genuine 5xx should remain in the server error count", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorCount").getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
      if (channel != null) {
        channel.finishAndReleaseAll();
      }
    }
  }

  /**
   * Tests that the inline inactive POST cleanup retains its existing success metric classification while recording
   * separate client-abort provenance.
   */
  @Test
  public void inactivePostWritePreservesInlineStatusMetricsTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    RestRequestMetricsTracker.setDefaults(metricRegistry);
    NettyMetrics nettyMetrics = new NettyMetrics(metricRegistry);
    EmbeddedChannel channel = new EmbeddedChannel(new ChunkedWriteHandler());
    try {
      VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
      NettyResponseChannel responseChannel =
          new NettyResponseChannel(new MockChannelHandlerContext(channel), nettyMetrics,
              new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
      NettyRequest request =
          new NettyRequest(RestTestUtils.createRequest(HttpMethod.POST, "/", null), channel, nettyMetrics,
              Collections.emptySet());
      request.getMetricsTracker().injectContainerMetrics(
          new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null));
      responseChannel.setRequest(request);
      channel.disconnect().awaitUninterruptibly();

      Exception writeException;
      try {
        responseChannel.write(ByteBuffer.allocate(1), null).get();
        fail("The inactive channel write should have failed");
        return;
      } catch (ExecutionException e) {
        assertTrue("The POST write should retain a bare ClosedChannelException",
            e.getCause() instanceof ClosedChannelException);
        writeException = (Exception) e.getCause();
      }
      responseChannel.onResponseComplete(writeException);

      assertEquals("The inactive network write should be recorded as a client abort", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("No 5xx was recorded in this ordering, so the subtractable subset should remain empty", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("The inactive write should not synthesize a server error metric", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorCount").getCount());
      assertEquals("The existing inline success classification should remain unchanged", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "SuccessCount").getCount());
      assertEquals("The inactive write should record one client-termination duration", 1,
          nettyMetrics.clientTerminatedRequestTimeInMs.getCount());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  /**
   * Tests that an inactive POST whose completion runs off the event loop retains its existing 5xx classification and
   * enters the subtractable client-abort subset.
   */
  @Test
  public void inactivePostWriteRecordsRetainedServerErrorSubsetOffEventLoopTest() throws Exception {
     verifyInactivePostWriteOffEventLoop(ResponseStatus.Ok, 1);
   }

   /**
    * Tests that a disconnect while writing an existing 5xx is recorded only in the general abort counter.
    */
   @Test
   public void inactivePostWriteDoesNotDiscountExistingServerErrorOffEventLoopTest() throws Exception {
     verifyInactivePostWriteOffEventLoop(ResponseStatus.InternalServerError, 0);
   }

   private void verifyInactivePostWriteOffEventLoop(ResponseStatus initialStatus,
       long expectedServerErrorClientAbortCount) throws Exception {
     MetricRegistry metricRegistry = new MetricRegistry();
     RestRequestMetricsTracker.setDefaults(metricRegistry);
     NettyMetrics nettyMetrics = new NettyMetrics(metricRegistry);
    try (RealInactiveChannelFixture fixture = new RealInactiveChannelFixture()) {
      VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
      NettyResponseChannel responseChannel =
          new NettyResponseChannel(new MockChannelHandlerContext(fixture.server()), nettyMetrics,
              new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
      NettyRequest request =
          new NettyRequest(RestTestUtils.createRequest(HttpMethod.POST, "/", null), fixture.server(), nettyMetrics,
              Collections.emptySet());
      request.getMetricsTracker().injectContainerMetrics(
          new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null));
      responseChannel.setRequest(request);
      if (initialStatus != ResponseStatus.Ok) {
        responseChannel.setStatus(initialStatus);
      }
      fixture.closeClientAndDrainServer();

      Exception writeException;
      try {
        responseChannel.write(ByteBuffer.allocate(1), null).get();
        fail("The inactive channel write should have failed");
        return;
      } catch (ExecutionException e) {
        writeException = (Exception) e.getCause();
      }
      responseChannel.onResponseComplete(writeException);
      fixture.drainServerEventLoop();

      assertEquals("The inactive network write should be recorded as a client abort", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("The subtractable subset should reflect whether the abort caused the 5xx",
          expectedServerErrorClientAbortCount,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("The existing off-event-loop server error classification should remain unchanged", 1,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorCount").getCount());
      assertEquals("The inactive write should record one client-termination duration", 1,
          nettyMetrics.clientTerminatedRequestTimeInMs.getCount());
    }
  }

  /**
   * Tests that an inactive POST write is not attributed to the client for either an outbound server disconnect or
   * service shutdown.
   */
  @Test
  public void serverInitiatedInactivePostWriteDoesNotRecordClientAbortTest() throws Exception {
    verifyServerTerminatedInactivePostWriteDoesNotRecordClientAbort(false);
    verifyServerTerminatedInactivePostWriteDoesNotRecordClientAbort(true);
  }

  private void verifyServerTerminatedInactivePostWriteDoesNotRecordClientAbort(boolean serviceDown) throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    RestRequestMetricsTracker.setDefaults(metricRegistry);
    NettyMetrics nettyMetrics = new NettyMetrics(metricRegistry);
    RestServerState restServerState = new RestServerState("/healthCheck");
    restServerState.markServiceUp();
    EmbeddedChannel channel =
        new EmbeddedChannel(new PublicAccessLogHandler(
            new MockPublicAccessLogger(new String[0], new String[0], false), nettyMetrics, restServerState),
            new ChunkedWriteHandler());
    try {
      VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
      NettyResponseChannel responseChannel =
          new NettyResponseChannel(new MockChannelHandlerContext(channel), nettyMetrics,
              new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
      NettyRequest request =
          new NettyRequest(RestTestUtils.createRequest(HttpMethod.POST, "/", null), channel, nettyMetrics,
              Collections.emptySet());
      request.getMetricsTracker().injectContainerMetrics(
          new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null));
      responseChannel.setRequest(request);
      if (serviceDown) {
        restServerState.markServiceDown();
        ChannelPromise closePromise = channel.newPromise();
        channel.unsafe().close(closePromise);
        closePromise.awaitUninterruptibly();
        assertFalse("The unsafe shutdown close should bypass the outbound marker",
            PublicAccessLogHandler.isServerCloseInitiated(channel));
      } else {
        channel.disconnect().awaitUninterruptibly();
        assertTrue("The outbound disconnect should set the server close marker",
            PublicAccessLogHandler.isServerCloseInitiated(channel));
      }
      assertTrue("Both paths should be classified as server terminations",
          PublicAccessLogHandler.isServerTermination(channel));

      Exception writeException;
      try {
        responseChannel.write(ByteBuffer.allocate(1), null).get();
        fail("The inactive channel write should have failed");
        return;
      } catch (ExecutionException e) {
        writeException = (Exception) e.getCause();
      }
      responseChannel.onResponseComplete(writeException);

      assertEquals("A server-initiated inactive write should not record a client abort", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ClientAbortCount").getCount());
      assertEquals("A server-initiated inactive write should not enter the server-error abort subset", 0,
          metricRegistry.getCounters().get(CONTAINER_METRIC_PREFIX + "ServerErrorClientAbortCount").getCount());
      assertEquals("A server-initiated inactive write should not record a client-termination duration", 0,
          nettyMetrics.clientTerminatedRequestTimeInMs.getCount());
    } finally {
      channel.finishAndReleaseAll();
    }
  }

  /**
   * Tests that a request that completes normally is not recorded as a client abort.
   */
  @Test
  public void noClientAbortRecordedOnNormalCompletionTest() throws Exception {
    MetricRegistry metricRegistry = new MetricRegistry();
    MockNettyMessageProcessor.containerMetricsToInject =
        new ContainerMetrics("account", "container", "PostBlob", metricRegistry, false, null);
    try {
      EmbeddedChannel channel = createEmbeddedChannel();
      HttpRequest httpRequest =
          RestTestUtils.createRequest(HttpMethod.POST, TestingUri.ImmediateResponseComplete.toString(), null);
      HttpUtil.setKeepAlive(httpRequest, false);

      channel.writeInbound(httpRequest);
      while (channel.readOutbound() != null) {
      }

      String metricPrefix = ContainerMetrics.class.getCanonicalName() + ".account___container___PostBlob";
      assertEquals("A successful request should not be recorded as a client abort", 0,
          metricRegistry.getCounters().get(metricPrefix + "ClientAbortCount").getCount());
      assertEquals("A successful request should have been recorded as a success", 1,
          metricRegistry.getCounters().get(metricPrefix + "SuccessCount").getCount());
    } finally {
      MockNettyMessageProcessor.containerMetricsToInject = null;
    }
  }

  /**
   * Tests that the underlying network channel is closed when {@link NettyResponseChannel#close()} is called.
   */
  @Test
  public void closeTest() {
    // request is keep-alive by default.
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.Close.toString());
    EmbeddedChannel channel = createEmbeddedChannel();
    channel.writeInbound(request);

    HttpResponse response = (HttpResponse) channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.INTERNAL_SERVER_ERROR, response.status());
    assertFalse("Inconsistent value for Connection header", HttpUtil.isKeepAlive(response));
    // drain the channel of content.
    while (channel.readOutbound() != null) {
    }
    assertFalse("Channel should be closed", channel.isOpen());
  }

  /**
   * ClosedChannelException is expected when write to a NettyResponseChannel and channel is inactive.
   */
  @Test
  public void channelInactiveTest() {
    // request is keep-alive by default.
    HttpRequest request = createRequestWithHeaders(HttpMethod.GET, TestingUri.Close.toString());
    ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
    EmbeddedChannel channel = new EmbeddedChannel(chunkedWriteHandler);
    VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
    NettyResponseChannel nettyResponseChannel =
        new NettyResponseChannel(new MockChannelHandlerContext(channel), new NettyMetrics(new MetricRegistry()),
            new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
    channel.disconnect().awaitUninterruptibly();
    assertFalse("Channel should be closed", channel.isOpen());
    Future<Long> future = nettyResponseChannel.write(Unpooled.buffer(1), null);
    try {
      future.get();
      fail("Future.get() should throw exception.");
    } catch (InterruptedException | ExecutionException e) {
      assertTrue("Should be ClosedChannelException", e.getCause() instanceof ClosedChannelException);
    }
  }

  /**
   * Tests that writing to an inactive channel for a GET request tags the exception as a client termination,
   * while writing for a POST request keeps a bare {@link ClosedChannelException}.
   * This ensures we only reclassify client disconnects for GET streaming and don't mask server-side errors on other methods.
   */
  @Test
  public void channelInactiveWriteTaggingByMethodTest() throws Exception {
    // GET request should be tagged as client termination
    {
      ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
      EmbeddedChannel channel = new EmbeddedChannel(chunkedWriteHandler);
      VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
      NettyMetrics nettyMetrics = new NettyMetrics(new MetricRegistry());
      NettyResponseChannel nettyResponseChannel =
          new NettyResponseChannel(new MockChannelHandlerContext(channel), nettyMetrics,
              new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
      HttpRequest getRequest = createRequestWithHeaders(HttpMethod.GET, TestingUri.Close.toString());
      nettyResponseChannel.setRequest(
          new NettyRequest(getRequest, channel, nettyMetrics, Collections.emptySet()));
      channel.disconnect().awaitUninterruptibly();
      Future<Long> future = nettyResponseChannel.write(Unpooled.buffer(1), null);
      try {
        future.get();
        fail("Future.get() should throw exception.");
      } catch (InterruptedException | ExecutionException e) {
        assertTrue("GET write to inactive channel should be tagged as client termination",
            Utils.isPossibleClientTermination(e.getCause()));
      }
    }
    // POST request should NOT be tagged — keeps bare ClosedChannelException
    {
      ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
      EmbeddedChannel channel = new EmbeddedChannel(chunkedWriteHandler);
      VerifiableProperties verifiableProperties = new VerifiableProperties(new Properties());
      NettyMetrics nettyMetrics = new NettyMetrics(new MetricRegistry());
      NettyResponseChannel nettyResponseChannel =
          new NettyResponseChannel(new MockChannelHandlerContext(channel), nettyMetrics,
              new PerformanceConfig(verifiableProperties), new NettyConfig(verifiableProperties));
      HttpRequest postRequest = createRequestWithHeaders(HttpMethod.POST, TestingUri.Close.toString());
      nettyResponseChannel.setRequest(
          new NettyRequest(postRequest, channel, nettyMetrics, Collections.emptySet()));
      channel.disconnect().awaitUninterruptibly();
      Future<Long> future = nettyResponseChannel.write(Unpooled.buffer(1), null);
      try {
        future.get();
        fail("Future.get() should throw exception.");
      } catch (InterruptedException | ExecutionException e) {
        assertFalse("POST write to inactive channel should NOT be tagged as client termination",
            Utils.isPossibleClientTermination(e.getCause()));
        assertTrue("POST write should be bare ClosedChannelException",
            e.getCause() instanceof ClosedChannelException);
      }
    }
  }

  /**
   * Tests the invocation of DELAYED_CLOSE when post failures happen in {@link NettyResponseChannel}.
   */
  @Test
  public void completeRequestWithDelayedCloseTest() throws Exception {
    Properties properties = new Properties();
    long delayMs = 500;
    properties.setProperty(NettyConfig.NETTY_SERVER_CLOSE_DELAY_TIMEOUT_MS, String.valueOf(delayMs));
    NettyConfig nettyConfig = new NettyConfig(new VerifiableProperties(properties));
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    processor.setNettyConfig(nettyConfig);
    ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
    EmbeddedChannel channel = new EmbeddedChannel(chunkedWriteHandler, processor);

    RestServiceErrorCode REST_ERROR_CODE = RestServiceErrorCode.BadRequest;
    String content = "@@randomContent@@@";
    HttpHeaders httpHeaders = new DefaultHttpHeaders();
    httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, REST_ERROR_CODE);
    httpHeaders.set(MockNettyMessageProcessor.INCLUDE_EXCEPTION_MESSAGE_IN_RESPONSE_HEADER_NAME, "true");
    HttpRequest httpRequest =
        RestTestUtils.createFullRequest(HttpMethod.POST, TestingUri.OnResponseCompleteWithRestException.toString(),
            httpHeaders, content.getBytes());
    channel.writeInbound(httpRequest);
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", getExpectedHttpResponseStatus(REST_ERROR_CODE), response.status());
    //channel should not be closed right away.
    assertTrue("Channel closed on the server", channel.isActive());
    //wait for delayed time * 2 times (to rule out timing out on border) and then check again.
    Thread.sleep(delayMs * 2);
    channel.runPendingTasks();
    assertFalse("Channel not closed on the server", channel.isActive());
    assertEquals("delayed close scheduled counter mismatch", 1,
        processor.getNettyMetrics().delayedCloseScheduledCount.getCount());
    assertEquals("delayed close executed counter mismatch", 1,
        processor.getNettyMetrics().delayedCloseExecutedCount.getCount());
    assertEquals("delayed close expired counter mismatch", 1,
        processor.getNettyMetrics().delayedCloseActivatedCount.getCount());
  }

  // helpers
  // general

  /**
   * Creates {@link HttpContent} wrapping the {@code content}.
   * @param content the content to wrap.
   * @param isLast {@code true} if this is the last piece of content. {@code false} otherwise.
   * @return a {@link HttpContent} wrapping the {@code content}.
   */
  private HttpContent createContent(String content, boolean isLast) {
    ByteBuf buf = PooledByteBufAllocator.DEFAULT.heapBuffer(content.getBytes().length);
    buf.writeBytes(content.getBytes());
    if (isLast) {
      return new DefaultLastHttpContent(buf);
    } else {
      return new DefaultHttpContent(buf);
    }
  }

  /**
   * Creates a new {@link EmbeddedChannel} with a {@link ChunkedWriteHandler} and {@link MockNettyMessageProcessor} in
   * the pipeline.
   * @return the created {@link EmbeddedChannel}.
   */
  private EmbeddedChannel createEmbeddedChannel() {
    ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    return new EmbeddedChannel(chunkedWriteHandler, processor);
  }

  /**
   * Same as {@link #createEmbeddedChannel()}, but with the given {@code nettyConfig} injected into the
   * {@link MockNettyMessageProcessor}, instead of the default one.
   */
  private EmbeddedChannel createEmbeddedChannel(NettyConfig nettyConfig) {
    ChunkedWriteHandler chunkedWriteHandler = new ChunkedWriteHandler();
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    processor.setNettyConfig(nettyConfig);
    return new EmbeddedChannel(chunkedWriteHandler, processor);
  }

  /**
   * Verifies any callbacks queued in the {@code processor}.
   * @param processor the {@link MockNettyMessageProcessor} that contains the callbacks that need to be verified.
   * @throws Exception
   */
  private void verifyCallbacks(MockNettyMessageProcessor processor) throws Exception {
    assertNotNull("There is no MockNettyMessageProcessor in the channel", processor);
    for (ChannelWriteCallback callback : processor.writeCallbacksToVerify) {
      callback.compareWithFuture();
      if (callback.exception != null) {
        throw callback.exception;
      }
    }
  }

  /**
   * @param code the {@link RestServiceErrorCode} whose {@link HttpResponseStatus} equivalent is required.
   * @return the {@link HttpResponseStatus} equivalent of {@code code}.
   */
  private HttpResponseStatus getExpectedHttpResponseStatus(RestServiceErrorCode code) {
    switch (code) {
      case RequestTooLarge:
        return HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE;
      case Conflict:
        return HttpResponseStatus.CONFLICT;
      case Deleted:
        return HttpResponseStatus.GONE;
      case NotFound:
        return HttpResponseStatus.NOT_FOUND;
      case BadRequest:
      case InvalidArgs:
      case InvalidAccount:
      case InvalidContainer:
      case InvalidRequestState:
      case MalformedRequest:
      case MissingArgs:
      case UnsupportedHttpMethod:
      case UnsupportedEncoding:
        return HttpResponseStatus.BAD_REQUEST;
      case ResourceDirty:
      case AccessDenied:
        return HttpResponseStatus.FORBIDDEN;
      case Unauthorized:
        return HttpResponseStatus.UNAUTHORIZED;
      case ResourceScanInProgress:
        return HttpResponseStatus.PROXY_AUTHENTICATION_REQUIRED;
      case RangeNotSatisfiable:
        return HttpResponseStatus.REQUESTED_RANGE_NOT_SATISFIABLE;
      case ServiceUnavailable:
      case HostLevelThrottled:
        return HttpResponseStatus.SERVICE_UNAVAILABLE;
      case TooManyRequests:
        return HttpResponseStatus.TOO_MANY_REQUESTS;
      case InsufficientCapacity:
        return HttpResponseStatus.INSUFFICIENT_STORAGE;
      case IdConverterServiceError:
      case InternalServerError:
      case RequestChannelClosed:
      case RequestResponseQueuingFailure:
      case UnsupportedRestMethod:
        return HttpResponseStatus.INTERNAL_SERVER_ERROR;
      case PreconditionFailed:
        return HttpResponseStatus.PRECONDITION_FAILED;
      case NotAllowed:
        return HttpResponseStatus.METHOD_NOT_ALLOWED;
      default:
        throw new IllegalArgumentException("Unrecognized RestServiceErrorCode - " + code);
    }
  }

  // badStateTransitionsTest() helpers

  /**
   * Creates a channel and sends the request to the {@link EmbeddedChannel}. Checks for an exception and verifies the
   * exception class matches. If {@code exceptionClass} is {@link RestServiceException}, then checks the provided
   * {@link RestServiceErrorCode}.
   * @param uri the uri to hit.
   * @param exceptionClass the class of the exception expected.
   * @throws Exception
   */
  private void doBadStateTransitionTest(TestingUri uri, Class exceptionClass) throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    try {
      channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, uri.toString(), null));
      verifyCallbacks(processor);
      fail("This test was expecting the handler in the channel to throw an exception");
    } catch (Exception e) {
      if (!exceptionClass.isInstance(e)) {
        throw e;
      }
    }
  }

  // idempotentOperationsTest() helpers

  /**
   * Checks that idempotent operations do not throw exceptions when called multiple times. Does <b><i>not</i></b>
   * currently test that state changes are idempotent.
   * @param uri the uri to be hit.
   */
  private void doIdempotentOperationsTest(TestingUri uri) {
    EmbeddedChannel channel = createEmbeddedChannel();
    // no exceptions.
    channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, uri.toString(), null));
    HttpResponse response = (HttpResponse) channel.readOutbound();
    assertEquals("Unexpected response status", HttpResponseStatus.OK, response.status());
  }

  /**
   * Checks that no exceptions are thrown by {@link RestResponseChannel#onResponseComplete(Exception)} when
   * there are write failures.
   * @param uri the uri to hit.
   */
  private void onResponseCompleteUnderWriteFailureTest(TestingUri uri) {
    MockNettyMessageProcessor processor = new MockNettyMessageProcessor();
    ExceptionOutboundHandler exceptionOutboundHandler = new ExceptionOutboundHandler(new Exception());
    EmbeddedChannel channel = new EmbeddedChannel(exceptionOutboundHandler, processor);
    // no exception because onResponseComplete() swallows it.
    channel.writeInbound(RestTestUtils.createRequest(HttpMethod.GET, uri.toString(), null));
    assertFalse("Channel is not closed at the remote end", channel.isActive());
  }

  // writeMoreThanContentLengthTest() helpers.

  /**
   * Asks the server to write more data than the set Content-Length and checks behavior.
   * @param chunkCount the number of chunks of {@link MockNettyMessageProcessor#CHUNK} to use to set Content-Length.
   * @throws Exception
   */
  private void doWriteMoreThanContentLengthTest(int chunkCount) throws Exception {
    EmbeddedChannel channel = createEmbeddedChannel();
    MockNettyMessageProcessor processor = channel.pipeline().get(MockNettyMessageProcessor.class);
    HttpHeaders httpHeaders = new DefaultHttpHeaders();
    httpHeaders.set(MockNettyMessageProcessor.CHUNK_COUNT_HEADER_NAME, chunkCount);
    HttpRequest httpRequest =
        RestTestUtils.createRequest(HttpMethod.POST, TestingUri.WriteMoreThanContentLength.toString(), httpHeaders);
    HttpUtil.setKeepAlive(httpRequest, true);
    channel.writeInbound(httpRequest);

    try {
      verifyCallbacks(processor);
      fail("One of the callbacks should have failed because the data written was more than Content-Length");
    } catch (IllegalStateException e) {
      // expected. Nothing to do.
    }

    // It doesn't matter what the response is - because it may either fail or succeed depending on certain race
    // conditions. What matters is that the programming error is caught appropriately by NettyResponseChannel and it
    // makes a callback with the right exception.
    while (channel.readOutbound() != null) {
    }
    channel.close();
  }

  // headersPresenceTest() helpers

  /**
   * Creates a {@link HttpRequest} with some headers set that will be checked on response.
   * @param httpMethod the {@link HttpMethod} desired.
   * @param uri the URI to hit.
   * @return a link {@link HttpRequest} with some headers set.
   */
  private HttpRequest createRequestWithHeaders(HttpMethod httpMethod, String uri) {
    long currentTime = System.currentTimeMillis();
    HttpRequest request = RestTestUtils.createRequest(httpMethod, uri, null);
    request.headers().set(HttpHeaderNames.CONTENT_TYPE, "dummy/content-type");
    request.headers().set(HttpHeaderNames.CONTENT_LENGTH, 100);
    request.headers().set(HttpHeaderNames.LOCATION, "dummyLocation");
    request.headers().set(HttpHeaderNames.LAST_MODIFIED, new Date(currentTime));
    request.headers().set(HttpHeaderNames.EXPIRES, new Date(currentTime + 1));
    request.headers().set(HttpHeaderNames.CACHE_CONTROL, "dummyCacheControl");
    request.headers().set(HttpHeaderNames.PRAGMA, "dummyPragma");
    request.headers().set(HttpHeaderNames.DATE, new Date(currentTime + 2));
    request.headers().set(MockNettyMessageProcessor.CUSTOM_HEADER_NAME, "customHeaderValue");
    return request;
  }

  /**
   * Checks the headers in the response match those in the request.
   * @param request the {@link HttpRequest} with the original value of the headers.
   * @param response the {@link HttpResponse} that should have the same value for some headers in {@code request}.
   * @throws ParseException
   */
  private void checkHeaders(HttpRequest request, HttpResponse response) throws ParseException {
    assertEquals("Unexpected response status", HttpResponseStatus.ACCEPTED, response.status());
    assertEquals(HttpHeaderNames.CONTENT_TYPE + " does not match", request.headers().get(HttpHeaderNames.CONTENT_TYPE),
        response.headers().get(HttpHeaderNames.CONTENT_TYPE));
    assertEquals(HttpHeaderNames.CONTENT_LENGTH + " does not match",
        request.headers().get(HttpHeaderNames.CONTENT_LENGTH), response.headers().get(HttpHeaderNames.CONTENT_LENGTH));
    assertEquals(HttpHeaderNames.LOCATION + " does not match", request.headers().get(HttpHeaderNames.LOCATION),
        response.headers().get(HttpHeaderNames.LOCATION));
    assertEquals(HttpHeaderNames.LAST_MODIFIED + " does not match",
        request.headers().getTimeMillis(HttpHeaderNames.LAST_MODIFIED),
        response.headers().getTimeMillis(HttpHeaderNames.LAST_MODIFIED));
    assertEquals(HttpHeaderNames.EXPIRES + " does not match", request.headers().getTimeMillis(HttpHeaderNames.EXPIRES),
        response.headers().getTimeMillis(HttpHeaderNames.EXPIRES));
    assertEquals(HttpHeaderNames.CACHE_CONTROL + " does not match",
        request.headers().get(HttpHeaderNames.CACHE_CONTROL), response.headers().get(HttpHeaderNames.CACHE_CONTROL));
    assertEquals(HttpHeaderNames.PRAGMA + " does not match", request.headers().get(HttpHeaderNames.PRAGMA),
        response.headers().get(HttpHeaderNames.PRAGMA));
    assertEquals(HttpHeaderNames.DATE + " does not match", request.headers().getTimeMillis(HttpHeaderNames.DATE),
        response.headers().getTimeMillis(HttpHeaderNames.DATE));
    assertEquals(MockNettyMessageProcessor.CUSTOM_HEADER_NAME + " does not match",
        request.headers().get(MockNettyMessageProcessor.CUSTOM_HEADER_NAME),
        response.headers().get(MockNettyMessageProcessor.CUSTOM_HEADER_NAME));
  }

  // keepAliveTest() helpers.

  /**
   * Does the keep-alive test by setting the {@link HttpHeaderNames#CONNECTION} to its two possible values and tests
   * that the response has the appropriate value for the {@link HttpHeaderNames#CONNECTION}.
   * @param channel the {@link EmbeddedChannel} to send the request over.
   * @param httpMethod the {@link HttpMethod} of the request.
   * @param errorCode the {@link RestServiceErrorCode} to induce at {@link MockNettyMessageProcessor}. {@code null} if
   *                  {@link TestingUri#OnResponseCompleteWithNonRestException} is desired.
   * @param expectedResponseStatus the expected {@link HttpResponseStatus} from remote.
   * @param contentSize the size of the content to attach with the request. No content attached if size is 0. If size >
   *                    1, then {@link HttpHeaderNames#TRANSFER_ENCODING} is set to {@link HttpHeaderValues#CHUNKED}.
   * @param keepAliveHint if {@code null}, no hint is added. If not {@code null}, hint is set to the given value
   * @return the {@link EmbeddedChannel} to use once this function is complete. If the channel did not close, this
   * function will return the {@code channel} instance that was passed, otherwise it returns a new channel.
   */
  private EmbeddedChannel doKeepAliveTest(EmbeddedChannel channel, HttpMethod httpMethod,
      RestServiceErrorCode errorCode, HttpResponseStatus expectedResponseStatus, int contentSize,
      Boolean keepAliveHint) {
    boolean keepAlive = true;
    for (int i = 0; i < 2; i++) {
      HttpHeaders httpHeaders = new DefaultHttpHeaders();
      TestingUri uri = TestingUri.OnResponseCompleteWithNonRestException;
      if (errorCode != null) {
        uri = TestingUri.OnResponseCompleteWithRestException;
        httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, errorCode);
      }
      if (!keepAlive) {
        httpHeaders.set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
      }
      if (keepAliveHint != null) {
        // this will get set in the NettyRequest when it is created
        httpHeaders.set(RestUtils.InternalKeys.KEEP_ALIVE_ON_ERROR_HINT, keepAliveHint);
      }
      byte[] content = null;
      if (contentSize > 0) {
        content = TestUtils.getRandomBytes(contentSize);
      }
      HttpRequest request = RestTestUtils.createFullRequest(httpMethod, uri.toString(), httpHeaders, content);
      if (contentSize > 1) {
        HttpUtil.setTransferEncodingChunked(request, true);
      } else {
        HttpUtil.setContentLength(request, contentSize);
      }
      channel.writeInbound(request);
      HttpResponse response = channel.readOutbound();
      assertEquals("Unexpected response status", expectedResponseStatus, response.status());
      if (!(response instanceof FullHttpResponse)) {
        // empty the channel
        while (channel.readOutbound() != null) {
        }
      }
      boolean shouldBeAlive = true;
      if (keepAliveHint != null) {
        shouldBeAlive = keepAliveHint;
      } else if (httpMethod.equals(HttpMethod.POST)) {
        shouldBeAlive = false;
      } else if (httpMethod.equals(HttpMethod.PUT)) {
        shouldBeAlive = contentSize == 0;
      }
      shouldBeAlive = shouldBeAlive && keepAlive && !NettyResponseChannel.CLOSE_CONNECTION_ERROR_STATUSES.contains(
          expectedResponseStatus);

      assertEquals("Channel state (open/close) not as expected", shouldBeAlive, channel.isActive());
      assertEquals("Connection header should be consistent with channel state", shouldBeAlive,
          HttpUtil.isKeepAlive(response));
      if (!shouldBeAlive) {
        channel.close();
        channel = createEmbeddedChannel();
      }
      keepAlive = !keepAlive;
    }
    return channel;
  }

  /**
   * Add tracking headers to the {@link HttpHeaders}
   * @param httpHeaders the {@link HttpHeaders} to be added with tracking headers
   */
  private void addTrackingHeaders(HttpHeaders httpHeaders) {
    for (String header : RestUtils.TrackingHeaders.TRACKING_HEADERS) {
      httpHeaders.set(header, header);
    }
  }

  /**
   * Verify tracking headers exist in the response when they are suppose to be and vice versa.
   * @param response the {@link HttpResponse} that will have its headers checked.
   * @param shouldTrackingHeadersExist the boolean indicating are tracking headers expected.
   */
  private void verifyTrackingHeaders(HttpResponse response, boolean shouldTrackingHeadersExist) {
    for (String header : RestUtils.TrackingHeaders.TRACKING_HEADERS) {
      if (shouldTrackingHeadersExist) {
        assertEquals("Unexpected tracking header", header, response.headers().get(header));
      } else {
        assertFalse("Response should not contain any tracking headers", response.headers().contains(header));
      }
    }
  }

  // requestPerformanceEvaluationTest() helpers.

  /**
   * Verify satisfaction of all types of requests in both success and non-success cases.
   * @param content the http content used by POST request
   * @param shouldBeSatisfied whether the requests should be satisfied or not
   * @throws IOException
   */
  private void verifySatisfactionOfRequests(String content, boolean shouldBeSatisfied) throws IOException {
    byte[] fullRequestBytesArr = TestUtils.getRandomBytes(18);
    RestServiceErrorCode REST_ERROR_CODE = RestServiceErrorCode.AccessDenied;
    HttpRequest httpRequest;
    // headers with error code
    HttpHeaders httpHeaders = new DefaultHttpHeaders();
    httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, REST_ERROR_CODE);
    httpHeaders.set(MockNettyMessageProcessor.INCLUDE_EXCEPTION_MESSAGE_IN_RESPONSE_HEADER_NAME, "true");
    for (HttpMethod httpMethod : Arrays.asList(HttpMethod.POST, HttpMethod.GET, HttpMethod.PUT, HttpMethod.DELETE,
        HttpMethod.HEAD)) {
      if (httpMethod == HttpMethod.POST || httpMethod == HttpMethod.GET) {
        // success POST/GET requests
        httpRequest = RestTestUtils.createRequest(httpMethod, "/", null);
        sendRequestAndEvaluateResponsePerformance(httpRequest, content, HttpResponseStatus.OK, shouldBeSatisfied);
      } else {
        // success PUT/DELETE/HEAD requests
        httpRequest = RestTestUtils.createFullRequest(httpMethod, TestingUri.ImmediateResponseComplete.toString(), null,
            fullRequestBytesArr);
        sendRequestAndEvaluateResponsePerformance(httpRequest, null, HttpResponseStatus.OK, shouldBeSatisfied);
      }
      // non-success PUT/DELETE/HEAD/POST/GET requests (3xx or 4xx status code)
      httpRequest =
          RestTestUtils.createFullRequest(httpMethod, TestingUri.OnResponseCompleteWithRestException.toString(),
              httpHeaders, fullRequestBytesArr);
      sendRequestAndEvaluateResponsePerformance(httpRequest, null, getExpectedHttpResponseStatus(REST_ERROR_CODE),
          shouldBeSatisfied);
      if (!shouldBeSatisfied) {
        // test 5xx status code
        httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME,
            RestServiceErrorCode.InternalServerError);
        httpRequest =
            RestTestUtils.createFullRequest(httpMethod, TestingUri.OnResponseCompleteWithRestException.toString(),
                httpHeaders, fullRequestBytesArr);
        sendRequestAndEvaluateResponsePerformance(httpRequest, null,
            getExpectedHttpResponseStatus(RestServiceErrorCode.InternalServerError), false);
        httpHeaders.set(MockNettyMessageProcessor.REST_SERVICE_ERROR_CODE_HEADER_NAME, REST_ERROR_CODE);
      }
    }
  }

  /**
   * Send the curated request and verify that the response and satisfaction are expected.
   * @param httpRequest the request to be handled by {@link MockNettyMessageProcessor}
   * @param requestContent the content needed for POST request
   * @param expectedStatus the expected {@link HttpResponseStatus}
   * @param shouldBeSatisfied whether the request should be satisfied or not
   * @throws IOException
   */
  private void sendRequestAndEvaluateResponsePerformance(HttpRequest httpRequest, String requestContent,
      HttpResponseStatus expectedStatus, boolean shouldBeSatisfied) throws IOException {
    EmbeddedChannel channel = createEmbeddedChannel();
    channel.pipeline().get(MockNettyMessageProcessor.class);
    channel.writeInbound(httpRequest);
    if (requestContent != null) {
      channel.writeInbound(createContent(requestContent, true));
    }
    HttpResponse response = channel.readOutbound();
    assertEquals("Unexpected response status", expectedStatus, response.status());
    if (requestContent != null) {
      HttpContent responseContent = channel.readOutbound();
      String returnedContent = RestTestUtils.getContentString(responseContent);
      responseContent.release();
      assertEquals("Content does not match with expected content", requestContent, returnedContent);
    }
    if (shouldBeSatisfied) {
      assertTrue(httpRequest.method() + " request should be satisfied", MockNettyRequest.mockTracker.isSatisfied());
    } else {
      assertFalse(httpRequest.method() + " request should be unsatisfied", MockNettyRequest.mockTracker.isSatisfied());
    }
    assertEquals(httpRequest.method() + " request server error tracking is incorrect", expectedStatus.code() >= 500,
        MockNettyRequest.mockTracker.isServerError());
  }

  /**
   * Real event-loop fixture used to exercise deferred promise-listener notification after a remote close.
   */
  private static class RealInactiveChannelFixture implements AutoCloseable {
    private final EventLoopGroup group = new DefaultEventLoopGroup(1);
    private final AtomicReference<Channel> serverChannel = new AtomicReference<>();
    private final CountDownLatch serverInitialized = new CountDownLatch(1);
    private final Channel listener;
    private final Channel client;

    RealInactiveChannelFixture() throws Exception {
      LocalAddress address = new LocalAddress("response-client-abort-" + LOCAL_CHANNEL_ID.incrementAndGet());
      listener = new ServerBootstrap().group(group)
          .channel(LocalServerChannel.class)
          .childHandler(new ChannelInitializer<LocalChannel>() {
            @Override
            protected void initChannel(LocalChannel channel) {
              channel.pipeline().addLast(new ChunkedWriteHandler());
              serverChannel.set(channel);
              serverInitialized.countDown();
            }
          })
          .bind(address)
          .sync()
          .channel();
      client = new Bootstrap().group(group)
          .channel(LocalChannel.class)
          .handler(new ChannelInboundHandlerAdapter())
          .connect(address)
          .sync()
          .channel();
      assertTrue("Server child channel should have initialized", serverInitialized.await(5, TimeUnit.SECONDS));
    }

    Channel server() {
      return serverChannel.get();
    }

    void closeClientAndDrainServer() throws Exception {
      client.close().sync();
      assertTrue("Server side channel should have closed", server().closeFuture().await(5, TimeUnit.SECONDS));
      drainServerEventLoop();
    }

    void drainServerEventLoop() throws Exception {
      server().eventLoop().submit(() -> {
      }).sync();
      server().eventLoop().submit(() -> {
      }).sync();
    }

    @Override
    public void close() throws Exception {
      client.close().awaitUninterruptibly();
      Channel server = serverChannel.get();
      if (server != null) {
        server.close().awaitUninterruptibly();
      }
      listener.close().awaitUninterruptibly();
      group.shutdownGracefully().sync();
    }
  }
}

/**
 * List of all the testing URIs.
 */
enum TestingUri {
  /**
   * When this request is received, {@link NettyResponseChannel#close()} is called immediately.
   */
  Close,
  /**
   * When this request is received, headers from the request are copied into the response channel.
   */
  CopyHeaders,
  /**
   * When this request is received, {@link RestResponseChannel#onResponseComplete(Exception)} is called
   * immediately with null {@code cause}.
   */
  ImmediateResponseComplete,
  /**
   * Reduces the write buffer low and high watermarks to 1 and 2 bytes respectively in
   * {@link io.netty.channel.ChannelConfig} so that data is written to the channel byte by byte. This simulates filling
   * up of write buffer (but does not test async writing and flushing since {@link EmbeddedChannel} is blocking).
   */
  FillWriteBuffer,
  /**
   * When this request is received, some data is initially written to the channel via
   * {@link NettyResponseChannel#write(ByteBuffer, Callback)} . An attempt to modify response headers (metadata) is made
   * after this.
   */
  ModifyResponseMetadataAfterWrite,
  /**
   * When this request is received, {@link NettyResponseChannel#close()} is called multiple times.
   */
  MultipleClose,
  /**
   * When this request is received, {@link RestResponseChannel#onResponseComplete(Exception)} is called
   * multiple times.
   */
  MultipleOnResponseComplete,
  /**
   * When this request is received, {@link RestResponseChannel#onResponseComplete(Exception)} is called
   * immediately with a {@link RestServiceException} as {@code cause}. The exception message and error code is the
   * {@link RestServiceErrorCode} passed in as the value of the header
   * {@link MockNettyMessageProcessor#REST_SERVICE_ERROR_CODE_HEADER_NAME}.
   */
  OnResponseCompleteWithRestException,
  /**
   * When this request is received, {@link RestResponseChannel#onResponseComplete(Exception)} is called
   * immediately with a {@link RuntimeException} as {@code cause}. The exception message is the URI string.
   */
  OnResponseCompleteWithNonRestException,
  /**
   * When this request is received tracking headers are copied over and then behaviors of OnResponseCompleteWithRestException is applied.
   */
  CopyHeadersAndOnResponseCompleteWithRestException,
  /**
   * When this request is received tracking headers are copied over and then behaviors of OnResponseCompleteWithNonRestException is applied.
   */
  CopyHeadersAndOnResponseCompleteWithNonRestException,
  /**
   * When this request is received, {@link RestResponseChannel#onResponseComplete(Exception)} is called
   * immediately with an {@link IOException} with message {@link Utils#CLIENT_RESET_EXCEPTION_MSG}.
   */
  OnResponseCompleteWithEarlyClientTermination,
  /**
   * Response sending fails midway through a write.
   */
  ResponseFailureMidway,
  /**
   * Response sending fails midway through a write with a {@link RestServiceException} mapping to
   * {@link ResponseStatus#ServiceUnavailable}.
   */
  ResponseFailureMidwayServiceUnavailable,
  /**
   * Response sending fails midway through a write with a {@link RestServiceException} using
   * {@link RestServiceErrorCode#HostLevelThrottled}, which shares the 503 wire status with
   * {@link ResponseStatus#ServiceUnavailable} but should be excluded from the offline-only 503 metric.
   */
  ResponseFailureMidwayHostLevelThrottled,
  /**
   * When this request is received, a response with {@link RestUtils.Headers#CONTENT_LENGTH} set is returned.
   * The value of the header {@link MockNettyMessageProcessor#CHUNK_COUNT_HEADER_NAME} is used to determine the number
   * of chunks (each equal to {@link MockNettyMessageProcessor#CHUNK}) to return.
   * <p/>
   * The {@link RestUtils.Headers#CONTENT_LENGTH} is equal to the value in
   * {@link MockNettyMessageProcessor#CHUNK_COUNT_HEADER_NAME} times the length of
   * {@link MockNettyMessageProcessor#CHUNK}
   */
  ResponseWithContentLength,
  /**
   * When this request is received, {@link NettyResponseChannel#setHeader(String, Object)} is attempted with null
   * arguments. If these calls don't fail, we report an error.
   */
  SetNullHeader,
  /**
   * Tests setting of a {@link NettyRequest} in {@link NettyResponseChannel}.
   */
  SetRequest,
  /**
   * Requests a certain status to be set.
   */
  SetStatus,
  /**
   * When this request is received, the {@link NettyResponseChannel} is closed and then a write operation is attempted.
   */
  WriteAfterClose,
  /**
   * Fail a write with a {@link Throwable} to test reactions.
   */
  WriteFailureWithThrowable,
  /**
   * When this request is received, a response with {@link RestUtils.Headers#CONTENT_LENGTH} set is returned.
   * The value of the header {@link MockNettyMessageProcessor#CHUNK_COUNT_HEADER_NAME} is used to determine the number
   * of chunks (each equal to {@link MockNettyMessageProcessor#CHUNK}) to add to the response channel. The chunks added
   * is one more than the value of {@link MockNettyMessageProcessor#CHUNK_COUNT_HEADER_NAME}. The last chunk write is
   * checked for error.
   * <p/>
   * The {@link RestUtils.Headers#CONTENT_LENGTH} is equal to the value in
   * {@link MockNettyMessageProcessor#CHUNK_COUNT_HEADER_NAME} times the length of
   * {@link MockNettyMessageProcessor#CHUNK}
   */
  WriteMoreThanContentLength,
  /**
   * When this request is receive, an RestServiceException will be used onResponseComplete and the failure reason should
   * be returned to client.
   */
  SetFailureReasonInResponse,
  /**
   * When this request is receive, an Exception will be used onResponseComplete and failure reasons will not be returned
   * to the client.
   */
  SetFailureReasonInResponseWithException,
  /**
   * When this request is received, a RestServiceException whose root cause has a null message is used on
   * onResponseComplete. Verifies no NPE when the root cause message is null.
   */
  SetFailureReasonInResponseWithNullMessage,
  /**
   * Catch all TestingUri.
   */
  Unknown;

  /**
   * Converts the uri specified by the input string into a {@link TestingUri}.
   * @param uri the TestingUri as a string.
   * @return the uri requested as a valid {@link TestingUri} if uri is known, otherwise returns {@link #Unknown}
   */
  public static TestingUri getTestingURI(String uri) {
    try {
      return TestingUri.valueOf(uri);
    } catch (IllegalArgumentException e) {
      return TestingUri.Unknown;
    }
  }
}

/**
 * A test handler that forms the pipeline of the {@link EmbeddedChannel} used in tests.
 * <p/>
 * Exposes some URI strings through which a predefined flow can be executed and verified.
 */
class MockNettyMessageProcessor extends SimpleChannelInboundHandler<HttpObject> {
  static final MetricRegistry METRIC_REGISTRY = new MetricRegistry();
  /**
   * If non-null, is injected into every request handled, so that a test can observe the per container metrics that
   * the request produces. Tests that set this must reset it to {@code null} afterwards.
   */
  static ContainerMetrics containerMetricsToInject = null;
  static final String CUSTOM_HEADER_NAME = "customHeader";
  static final String STATUS_HEADER_NAME = "status";
  static final String REST_SERVICE_ERROR_CODE_HEADER_NAME = "restServiceErrorCode";
  static final String INCLUDE_EXCEPTION_MESSAGE_IN_RESPONSE_HEADER_NAME = "includeExceptionMessageInResponse";
  static final String METHOD_NOT_ALLOWED_ALLOW_HEADER_VALUE = "thisIsAHeaderValueForAllow";

  // CHUNK and CHUNK_COUNT HEADER_NAME together help in Content-Length tests.
  // If a test sets CHUNK_COUNT_HEADER_NAME to 3,
  // 1. The Content-Length is set to 3 * CHUNK.length
  // 2. The content is sent in two chunks both of which contain the same data.
  // 3. The last chunk will be sent as LastHttpContent.
  static final byte[] CHUNK = TestUtils.getRandomBytes(1024);
  static final String CHUNK_COUNT_HEADER_NAME = "chunkCount";
  static PerformanceConfig PERFORMANCE_CONFIG = new PerformanceConfig(new VerifiableProperties(new Properties()));
  static boolean useMockNettyRequest = false;

  // the write callbacks to verify if any. This is reset at the beginning of every request.
  final List<ChannelWriteCallback> writeCallbacksToVerify = new ArrayList<>();
  private NettyConfig nettyConfig = new NettyConfig(new VerifiableProperties(new Properties()));

  private ChannelHandlerContext ctx;
  private NettyRequest request;
  private NettyResponseChannel restResponseChannel;
  private NettyMetrics nettyMetrics;

  public void setNettyConfig(NettyConfig nettyConfig) {
    this.nettyConfig = nettyConfig;
  }

  public NettyMetrics getNettyMetrics() {
    return nettyMetrics;
  }

  NettyRequest getRequest() {
    return request;
  }

  NettyResponseChannel getRestResponseChannel() {
    return restResponseChannel;
  }

  @Override
  public void channelActive(ChannelHandlerContext ctx) {
    this.ctx = ctx;
    nettyMetrics = new NettyMetrics(METRIC_REGISTRY);
    RestRequestMetricsTracker.setDefaults(METRIC_REGISTRY);
  }

  @Override
  public void channelRead0(ChannelHandlerContext ctx, HttpObject obj) throws Exception {
    if (obj != null && obj instanceof HttpRequest) {
      if (obj.decoderResult().isSuccess()) {
        handleRequest((HttpRequest) obj);
      } else {
        throw new RestServiceException("Malformed request received - " + obj, RestServiceErrorCode.MalformedRequest);
      }
    } else if (obj != null && obj instanceof HttpContent) {
      handleContent((HttpContent) obj);
    } else {
      throw new RestServiceException("HttpObject received is null or not of a known type",
          RestServiceErrorCode.MalformedRequest);
    }
  }

  /**
   * Handles a {@link HttpRequest}. If content is awaited, handles some state maintenance. Else handles the request
   * according to a predefined flow based on the uri.
   * @param httpRequest the {@link HttpRequest} that needs to be handled.
   * @throws Exception
   */
  private void handleRequest(HttpRequest httpRequest) throws Exception {
    writeCallbacksToVerify.clear();
    request =
        useMockNettyRequest ? new MockNettyRequest(httpRequest, ctx.channel(), nettyMetrics, Collections.emptySet())
            : new NettyRequest(httpRequest, ctx.channel(), nettyMetrics, Collections.emptySet());
    restResponseChannel = new NettyResponseChannel(ctx, nettyMetrics, PERFORMANCE_CONFIG, this.nettyConfig);
    restResponseChannel.setRequest(request);
    if (containerMetricsToInject != null) {
      request.getMetricsTracker().injectContainerMetrics(containerMetricsToInject);
    }
    restResponseChannel.setHeader(RestUtils.Headers.CONTENT_TYPE, "application/octet-stream");
    TestingUri uri = TestingUri.getTestingURI(request.getUri());
    switch (uri) {
      case Close:
        restResponseChannel.close();
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case CopyHeaders:
        copyHeaders(httpRequest);
        restResponseChannel.onResponseComplete(null);
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case ImmediateResponseComplete:
        int chunkCount = httpRequest.headers().getInt(CHUNK_COUNT_HEADER_NAME, -1);
        if (chunkCount > 0) {
          restResponseChannel.onResponseComplete(new RestServiceException(
              "Invalid value for header : [" + CHUNK_COUNT_HEADER_NAME + "]. Can only be 0 for [/" + uri + "]",
              RestServiceErrorCode.BadRequest));
        } else if (chunkCount == 0) {
          restResponseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH, 0);
        }
        restResponseChannel.onResponseComplete(null);
        assertEquals("ResponseStatus differs from default", ResponseStatus.Ok, restResponseChannel.getStatus());
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case FillWriteBuffer:
        WriteBufferWaterMark writeBufferWaterMark = new WriteBufferWaterMark(1, 2);
        ctx.channel().config().setWriteBufferWaterMark(writeBufferWaterMark);
        break;
      case ModifyResponseMetadataAfterWrite:
        restResponseChannel.write(ByteBuffer.wrap(new byte[0]), null);
        restResponseChannel.setHeader(RestUtils.Headers.CONTENT_TYPE, "application/octet-stream");
        break;
      case MultipleClose:
        restResponseChannel.onResponseComplete(null);
        assertFalse("Request channel is not closed", request.isOpen());
        restResponseChannel.close();
        restResponseChannel.close();
        break;
      case MultipleOnResponseComplete:
        restResponseChannel.onResponseComplete(null);
        assertFalse("Request channel is not closed", request.isOpen());
        restResponseChannel.onResponseComplete(null);
        break;
      case OnResponseCompleteWithRestException:
        onResponseCompleteWithRestException();
        break;
      case OnResponseCompleteWithNonRestException:
        onResponseCompleteWithNonRestException();
        break;
      case CopyHeadersAndOnResponseCompleteWithRestException:
        copyTrackingHeaders(httpRequest);
        onResponseCompleteWithRestException();
        break;
      case CopyHeadersAndOnResponseCompleteWithNonRestException:
        copyTrackingHeaders(httpRequest);
        onResponseCompleteWithNonRestException();
        break;
      case OnResponseCompleteWithEarlyClientTermination:
        restResponseChannel.onResponseComplete(Utils.convertToClientTerminationException(new Exception()));
        assertEquals("ResponseStatus does not reflect error", ResponseStatus.BadRequest,
            restResponseChannel.getStatus());
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case ResponseFailureMidway:
        ChannelWriteCallback callback = new ChannelWriteCallback();
        callback.setFuture(
            restResponseChannel.write(ByteBuffer.wrap(TestingUri.ResponseFailureMidway.toString().getBytes()),
                callback));
        writeCallbacksToVerify.add(callback);
        restResponseChannel.onResponseComplete(new Exception());
        // this should close the channel and the test will check for that.
        break;
      case ResponseFailureMidwayServiceUnavailable:
        callback = new ChannelWriteCallback();
        callback.setFuture(restResponseChannel.write(
            ByteBuffer.wrap(TestingUri.ResponseFailureMidwayServiceUnavailable.toString().getBytes()), callback));
        writeCallbacksToVerify.add(callback);
        restResponseChannel.onResponseComplete(
            new RestServiceException("service unavailable midway", RestServiceErrorCode.ServiceUnavailable));
        // this should close the channel and the test will check for that.
        break;
      case ResponseFailureMidwayHostLevelThrottled:
        callback = new ChannelWriteCallback();
        callback.setFuture(restResponseChannel.write(
            ByteBuffer.wrap(TestingUri.ResponseFailureMidwayHostLevelThrottled.toString().getBytes()), callback));
        writeCallbacksToVerify.add(callback);
        restResponseChannel.onResponseComplete(
            new RestServiceException("host level throttled midway", RestServiceErrorCode.HostLevelThrottled));
        // this should close the channel and the test will check for that.
        break;
      case ResponseWithContentLength:
        chunkCount = httpRequest.headers().getInt(CHUNK_COUNT_HEADER_NAME, -1);
        if (chunkCount == -1) {
          restResponseChannel.onResponseComplete(
              new RestServiceException("Request should contain header : [" + CHUNK_COUNT_HEADER_NAME + "]",
                  RestServiceErrorCode.BadRequest));
        } else {
          restResponseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH, chunkCount * CHUNK.length);
          if (chunkCount == 0) {
            // special case check
            callback = new ChannelWriteCallback();
            callback.setFuture(restResponseChannel.write(ByteBuffer.allocate(0), callback));
            writeCallbacksToVerify.add(callback);
          } else {
            for (int i = 0; i < chunkCount; i++) {
              callback = new ChannelWriteCallback();
              callback.setFuture(restResponseChannel.write(ByteBuffer.wrap(CHUNK), callback));
              writeCallbacksToVerify.add(callback);
            }
          }
          restResponseChannel.onResponseComplete(null);
        }
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case SetNullHeader:
        setNullHeaders();
        break;
      case SetRequest:
        setRequestTest();
        break;
      case SetStatus:
        restResponseChannel.setStatus(ResponseStatus.valueOf(httpRequest.headers().get(STATUS_HEADER_NAME)));
        restResponseChannel.onResponseComplete(null);
        assertFalse("Request channel is not closed", request.isOpen());
        break;
      case WriteAfterClose:
        restResponseChannel.close();
        assertFalse("Request channel is not closed", request.isOpen());
        callback = new ChannelWriteCallback();
        callback.setFuture(
            restResponseChannel.write(ByteBuffer.wrap(TestingUri.WriteAfterClose.toString().getBytes()), callback));
        writeCallbacksToVerify.add(callback);
        break;
      case WriteFailureWithThrowable:
        callback = new ChannelWriteCallback();
        callback.setFuture(
            restResponseChannel.write(ByteBuffer.wrap(TestingUri.WriteFailureWithThrowable.toString().getBytes()),
                callback));
        writeCallbacksToVerify.add(callback);
        break;
      case WriteMoreThanContentLength:
        chunkCount = httpRequest.headers().getInt(CHUNK_COUNT_HEADER_NAME, -1);
        if (chunkCount == -1) {
          restResponseChannel.onResponseComplete(
              new RestServiceException("Request should contain header : [" + CHUNK_COUNT_HEADER_NAME + "]",
                  RestServiceErrorCode.BadRequest));
        } else {
          restResponseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH, chunkCount * CHUNK.length);
          // write one more chunk than required.
          for (int i = 0; i <= chunkCount; i++) {
            callback = new ChannelWriteCallback();
            callback.setFuture(restResponseChannel.write(ByteBuffer.wrap(CHUNK), callback));
            writeCallbacksToVerify.add(callback);
          }
          restResponseChannel.onResponseComplete(null);
        }
        break;
      case SetFailureReasonInResponse:
        request.setArg(RestUtils.InternalKeys.SEND_FAILURE_REASON, Boolean.TRUE);
        restResponseChannel.onResponseComplete(
            new RestServiceException(TestingUri.SetFailureReasonInResponse.toString(),
                RestServiceErrorCode.InternalServerError));
        break;
      case SetFailureReasonInResponseWithException:
        request.setArg(RestUtils.InternalKeys.SEND_FAILURE_REASON, Boolean.TRUE);
        restResponseChannel.onResponseComplete(new Exception(TestingUri.SetFailureReasonInResponse.toString()));
        break;
      case SetFailureReasonInResponseWithNullMessage:
        request.setArg(RestUtils.InternalKeys.SEND_FAILURE_REASON, Boolean.TRUE);
        // TimeoutException() with no message simulates CompletableFuture.orTimeout() behavior
        restResponseChannel.onResponseComplete(new RestServiceException("outer message",
            new TimeoutException(), RestServiceErrorCode.ServiceUnavailable));
        break;
    }
  }

  /**
   * Forces the response to complete with a Rest Exception for testing purpose.
   * @throws RestServiceException
   */
  private void onResponseCompleteWithRestException() throws RestServiceException {
    String errorCodeStr = (String) request.getArgs().get(REST_SERVICE_ERROR_CODE_HEADER_NAME);
    boolean includeExceptionMessageInResponse =
        request.getArgs().containsKey(INCLUDE_EXCEPTION_MESSAGE_IN_RESPONSE_HEADER_NAME);
    RestServiceErrorCode errorCode = RestServiceErrorCode.valueOf(errorCodeStr);
    if (errorCode == RestServiceErrorCode.NotAllowed) {
      restResponseChannel.setHeader(RestUtils.Headers.ALLOW, METHOD_NOT_ALLOWED_ALLOW_HEADER_VALUE);
    }
    restResponseChannel.onResponseComplete(
        new RestServiceException(errorCodeStr, errorCode, includeExceptionMessageInResponse, false,
            Collections.emptyMap()));
    assertEquals("ResponseStatus does not reflect error", ResponseStatus.getResponseStatus(errorCode),
        restResponseChannel.getStatus());
    assertFalse("Request channel is not closed", request.isOpen());
  }

  /**
   * Forces the response to complete with a non Rest Exception for testing purpose.
   */
  private void onResponseCompleteWithNonRestException() {
    restResponseChannel.onResponseComplete(
        new RuntimeException(TestingUri.OnResponseCompleteWithNonRestException.toString()));
    assertEquals("ResponseStatus does not reflect error", ResponseStatus.InternalServerError,
        restResponseChannel.getStatus());
    assertFalse("Request channel is not closed", request.isOpen());
  }

  /**
   * Handles a {@link HttpContent}. Checks state and echoes back the content.
   * @param httpContent the {@link HttpContent} that needs to be handled.
   * @throws Exception
   */
  private void handleContent(HttpContent httpContent) throws Exception {
    if (request != null) {
      boolean isLast = httpContent instanceof LastHttpContent;
      ChannelWriteCallback callback = new ChannelWriteCallback(httpContent);
      // Retain it here since SimpleChannelInboundHandler would auto release it after the channelRead0.
      // And release it in the callback.
      callback.setFuture(restResponseChannel.write(httpContent.content().retain(), callback));
      writeCallbacksToVerify.add(callback);
      if (isLast) {
        restResponseChannel.onResponseComplete(null);
        assertFalse("Request channel is not closed", request.isOpen());
      }
    } else {
      throw new RestServiceException("Received data without a request", RestServiceErrorCode.InvalidRequestState);
    }
  }

  /**
   * Copies headers from request to response.
   * @param httpRequest the {@link HttpRequest} to copy headers from.
   * @throws RestServiceException
   */
  private void copyHeaders(HttpRequest httpRequest) throws RestServiceException {
    restResponseChannel.setStatus(ResponseStatus.Accepted);
    assertEquals("ResponseStatus differs from what was set", ResponseStatus.Accepted, restResponseChannel.getStatus());

    restResponseChannel.setHeader(RestUtils.Headers.CONTENT_TYPE,
        httpRequest.headers().get(HttpHeaderNames.CONTENT_TYPE));
    assertEquals("Value of [" + RestUtils.Headers.CONTENT_TYPE + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.CONTENT_TYPE),
        restResponseChannel.getHeader(HttpHeaderNames.CONTENT_TYPE.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.CONTENT_LENGTH,
        Long.parseLong(httpRequest.headers().get(HttpHeaderNames.CONTENT_LENGTH)));
    assertEquals("Value of [" + RestUtils.Headers.CONTENT_LENGTH + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.CONTENT_LENGTH),
        restResponseChannel.getHeader(HttpHeaderNames.CONTENT_LENGTH.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.LOCATION, httpRequest.headers().get(HttpHeaderNames.LOCATION));
    assertEquals("Value of [" + RestUtils.Headers.LOCATION + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.LOCATION),
        restResponseChannel.getHeader(HttpHeaderNames.LOCATION.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.LAST_MODIFIED,
        new Date(httpRequest.headers().getTimeMillis(HttpHeaderNames.LAST_MODIFIED)));
    assertEquals("Value of [" + RestUtils.Headers.LAST_MODIFIED + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.LAST_MODIFIED),
        restResponseChannel.getHeader(HttpHeaderNames.LAST_MODIFIED.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.EXPIRES,
        new Date(httpRequest.headers().getTimeMillis(HttpHeaderNames.EXPIRES)));
    assertEquals("Value of [" + RestUtils.Headers.EXPIRES + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.EXPIRES),
        restResponseChannel.getHeader(HttpHeaderNames.EXPIRES.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.CACHE_CONTROL,
        httpRequest.headers().get(HttpHeaderNames.CACHE_CONTROL));
    assertEquals("Value of [" + RestUtils.Headers.CACHE_CONTROL + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.CACHE_CONTROL),
        restResponseChannel.getHeader(HttpHeaderNames.CACHE_CONTROL.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.PRAGMA, httpRequest.headers().get(HttpHeaderNames.PRAGMA));
    assertEquals("Value of [" + RestUtils.Headers.PRAGMA + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.PRAGMA),
        restResponseChannel.getHeader(HttpHeaderNames.PRAGMA.toString()));

    restResponseChannel.setHeader(RestUtils.Headers.DATE,
        new Date(httpRequest.headers().getTimeMillis(HttpHeaderNames.DATE)));
    assertEquals("Value of [" + RestUtils.Headers.DATE + "] differs from what was set",
        httpRequest.headers().get(HttpHeaderNames.DATE),
        restResponseChannel.getHeader(HttpHeaderNames.DATE.toString()));

    restResponseChannel.setHeader(CUSTOM_HEADER_NAME, httpRequest.headers().get(CUSTOM_HEADER_NAME));
    assertEquals("Value of [" + CUSTOM_HEADER_NAME + "] differs from what was set",
        httpRequest.headers().get(CUSTOM_HEADER_NAME), restResponseChannel.getHeader(CUSTOM_HEADER_NAME));
  }

  /**
   * Copies tracking headers from request to response.
   * @param httpRequest the {@link HttpRequest} to copy headers from.
   */
  private void copyTrackingHeaders(HttpRequest httpRequest) throws RestServiceException {
    for (String header : RestUtils.TrackingHeaders.TRACKING_HEADERS) {
      restResponseChannel.setHeader(header, httpRequest.headers().get(header));
    }
  }

  /**
   * Tries to set null headers in the {@link NettyResponseChannel}. If the operation does not fail, reports an error.
   * @throws RestServiceException
   */
  private void setNullHeaders() throws RestServiceException {
    ResponseStatus status = ResponseStatus.Accepted;
    try {
      // headerName null.
      try {
        restResponseChannel.setHeader(null, "dummyHeaderValue");
        status = ResponseStatus.InternalServerError;
        fail("Call to setHeader with null values succeeded. It should have not");
      } catch (IllegalArgumentException e) {
        // expected. nothing to do.
      }

      // headerValue null.
      try {
        restResponseChannel.setHeader("dummyHeaderName", null);
        status = ResponseStatus.InternalServerError;
        fail("Call to setHeader with null values succeeded. It should have not");
      } catch (IllegalArgumentException e) {
        // expected. nothing to do.
      }

      // headerName and headerValue null.
      try {
        restResponseChannel.setHeader(null, null);
        status = ResponseStatus.InternalServerError;
        fail("Call to setHeader with null values succeeded. It should have not");
      } catch (IllegalArgumentException e) {
        // expected. nothing to do.
      }
    } finally {
      restResponseChannel.setStatus(status);
      restResponseChannel.onResponseComplete(null);
      assertFalse("Request channel is not closed", request.isOpen());
    }
  }

  /**
   * Tries different exception scenarios for {@link NettyResponseChannel#setRequest(NettyRequest)}.
   * @throws RestServiceException
   */
  private void setRequestTest() throws RestServiceException {
    ResponseStatus status = ResponseStatus.Accepted;
    restResponseChannel =
        new NettyResponseChannel(ctx, new NettyMetrics(new MetricRegistry()), PERFORMANCE_CONFIG, this.nettyConfig);
    try {
      try {
        restResponseChannel.setRequest(null);
        status = ResponseStatus.InternalServerError;
        fail("Tried to set null request yet no exception was thrown");
      } catch (IllegalArgumentException e) {
        // expected. Nothing to do.
      }

      restResponseChannel.setRequest(request);
      try {
        restResponseChannel.setRequest(request);
        status = ResponseStatus.InternalServerError;
        fail("Tried to reset request and no exception was thrown");
      } catch (IllegalStateException e) {
        // expected. Nothing to do.
      }
    } finally {
      restResponseChannel.setStatus(status);
      restResponseChannel.onResponseComplete(null);
      assertFalse("Request channel is not closed", request.isOpen());
    }
  }
}

/**
 * Mock {@link NettyRequest} to help rest request performance evaluation test
 */
class MockNettyRequest extends NettyRequest {
  static long inboundBytes = 0L;
  static long roundTripTime = 1L;
  static long timeToFirstByte = 1L;
  static RestRequestMetricsTracker mockTracker;

  MockNettyRequest(HttpRequest request, Channel channel, NettyMetrics metrics, Set<String> parameters)
      throws Exception {
    super(request, channel, metrics, parameters);
    mockTracker = Mockito.spy(new RestRequestMetricsTracker());
    when(mockTracker.getRoundTripTimeInMs()).thenReturn(roundTripTime);
    when(mockTracker.getTimeToFirstByteInMs()).thenReturn(timeToFirstByte);
    mockTracker.nioMetricsTracker.markRequestReceived();
  }

  @Override
  public long getBytesReceived() {
    return inboundBytes;
  }

  @Override
  public RestRequestMetricsTracker getMetricsTracker() {
    return mockTracker;
  }
}

/**
 * A {@link ChannelOutboundHandler} that throws exceptions on write.
 */
class ExceptionOutboundHandler extends ChannelOutboundHandlerAdapter {
  private final Exception exceptionToThrow;

  public ExceptionOutboundHandler(Exception exceptionToThrow) {
    this.exceptionToThrow = exceptionToThrow;
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
    throw exceptionToThrow;
  }
}

/**
 * Fails writes for one HTTP response status through the returned promise, matching an asynchronous network write
 * failure.
 */
class FailingResponseWriteHandler extends ChannelOutboundHandlerAdapter {
  private final HttpResponseStatus statusToFail;

  FailingResponseWriteHandler(HttpResponseStatus statusToFail) {
    this.statusToFail = statusToFail;
  }

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    if (msg instanceof HttpResponse && ((HttpResponse) msg).status().equals(statusToFail)) {
      ReferenceCountUtil.release(msg);
      promise.setFailure(new ClosedChannelException());
    } else {
      ctx.write(msg, promise);
    }
  }
}

/**
 * Fails the first streamed {@link HttpContent} write while allowing response metadata to complete.
 */
class FailingChunkContentWriteHandler extends ChannelOutboundHandlerAdapter {
  private boolean failed;

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    if (!failed && msg instanceof HttpContent && !(msg instanceof HttpResponse)) {
      failed = true;
      ReferenceCountUtil.release(msg);
      promise.setFailure(new ClosedChannelException());
    } else {
      ctx.write(msg, promise);
    }
  }
}

/**
 * A {@link ChannelOutboundHandler} that throws errors on write.
 */
class ErrorOutboundHandler extends ChannelOutboundHandlerAdapter {
  protected static String ERROR_MESSAGE = "@@randomErrorMessage@@";

  @Override
  public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    throw new Error(ERROR_MESSAGE);
  }
}

/**
 * Class that can be used to receive callbacks from {@link NettyResponseChannel}.
 * <p/>
 * On callback, stores the result and exception to be retrieved for later use.
 */
class ChannelWriteCallback implements Callback<Long> {
  /**
   * Contains the result of the operation for which this was set as callback.
   * If there was no result or if this was called before callback is received, it will be null
   */
  public Long result = null;
  /**
   * Stores any exception thrown by the operation for which this was set as callback.
   * If there was no exception or if this was called before callback is received, it will be null.
   */
  public Exception exception = null;
  private CountDownLatch callbackReceived = new CountDownLatch(1);
  private Future<Long> future;
  private HttpContent content;

  ChannelWriteCallback() {
    this(null);
  }

  ChannelWriteCallback(HttpContent content) {
    this.content = content;
  }

  @Override
  public void onCompletion(Long result, Exception exception) {
    if (content != null) {
      content.release();
    }
    this.result = result;
    this.exception = exception;
    callbackReceived.countDown();
  }

  /**
   * Set the {@link Future} associated with the write for which this object is a callback.
   * @param future the {@link Future} associated with the write for which this object is a callback.
   */
  void setFuture(Future<Long> future) {
    this.future = future;
  }

  /**
   * Compares the data obtained from the callback with the data obtained from future.
   * @throws InterruptedException
   * @throws TimeoutException
   */
  void compareWithFuture() throws InterruptedException, TimeoutException {
    Long futureResult = null;
    Exception futureException = null;
    try {
      futureResult = future.get(1, TimeUnit.MILLISECONDS);
    } catch (ExecutionException e) {
      futureException = e;
    }

    if (!callbackReceived.await(1, TimeUnit.MILLISECONDS)) {
      throw new IllegalStateException("Callback has not been invoked even though future.get() has returned");
    } else {
      if (futureException == null) {
        assertEquals("Future and callback results don't match", futureResult, result);
        assertNull("There should have been no exception in the callback", exception);
      } else {
        assertEquals("Future and callback exceptions don't match", Utils.getRootCause(exception).getMessage(),
            Utils.getRootCause(futureException).getMessage());
      }
    }
  }
}

/**
 * Mock class for ChannelHandlerContext used in channelInactiveTest.
 */
class MockChannelHandlerContext implements ChannelHandlerContext {
  private final Channel channel;

  MockChannelHandlerContext(Channel channel) {
    this.channel = channel;
  }

  @Override
  public Channel channel() {
    return channel;
  }

  @Override
  public EventExecutor executor() {
    return null;
  }

  @Override
  public String name() {
    return null;
  }

  @Override
  public ChannelHandler handler() {
    return null;
  }

  @Override
  public boolean isRemoved() {
    return false;
  }

  @Override
  public ChannelHandlerContext fireChannelRegistered() {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelUnregistered() {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelActive() {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelInactive() {
    return null;
  }

  @Override
  public ChannelHandlerContext fireExceptionCaught(Throwable cause) {
    return null;
  }

  @Override
  public ChannelHandlerContext fireUserEventTriggered(Object evt) {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelRead(Object msg) {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelReadComplete() {
    return null;
  }

  @Override
  public ChannelHandlerContext fireChannelWritabilityChanged() {
    return null;
  }

  @Override
  public ChannelFuture bind(SocketAddress localAddress) {
    return null;
  }

  @Override
  public ChannelFuture connect(SocketAddress remoteAddress) {
    return null;
  }

  @Override
  public ChannelFuture connect(SocketAddress remoteAddress, SocketAddress localAddress) {
    return null;
  }

  @Override
  public ChannelFuture disconnect() {
    return null;
  }

  @Override
  public ChannelFuture close() {
    return null;
  }

  @Override
  public ChannelFuture deregister() {
    return null;
  }

  @Override
  public ChannelFuture bind(SocketAddress localAddress, ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture connect(SocketAddress remoteAddress, ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture connect(SocketAddress remoteAddress, SocketAddress localAddress, ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture disconnect(ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture close(ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture deregister(ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelHandlerContext read() {
    return null;
  }

  @Override
  public ChannelFuture write(Object msg) {
    return null;
  }

  @Override
  public ChannelFuture write(Object msg, ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelHandlerContext flush() {
    return null;
  }

  @Override
  public ChannelFuture writeAndFlush(Object msg, ChannelPromise promise) {
    return null;
  }

  @Override
  public ChannelFuture writeAndFlush(Object msg) {
    return null;
  }

  @Override
  public ChannelPromise newPromise() {
    return null;
  }

  @Override
  public ChannelProgressivePromise newProgressivePromise() {
    return new DefaultChannelProgressivePromise(channel);
  }

  @Override
  public ChannelFuture newSucceededFuture() {
    return null;
  }

  @Override
  public ChannelFuture newFailedFuture(Throwable cause) {
    return null;
  }

  @Override
  public ChannelPromise voidPromise() {
    return null;
  }

  @Override
  public ChannelPipeline pipeline() {
    return channel.pipeline();
  }

  @Override
  public ByteBufAllocator alloc() {
    return null;
  }

  @Override
  public <T> Attribute<T> attr(AttributeKey<T> key) {
    return null;
  }

  @Override
  public <T> boolean hasAttr(AttributeKey<T> key) {
    return false;
  }
}
