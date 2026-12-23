/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.linkedin.kafka.cruisecontrol.executor.recovery;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;


/** Exercises bounded HTTP bodies before EOF and execution-local cancellation. */
public class AsyncRecoveryJsonClientTest {
  private HttpServer _server;
  private ExecutorService _serverThreads;
  private URI _endpoint;
  private final CountDownLatch _releaseResponse = new CountDownLatch(1);

  @Test
  public void testStartedPollerTerminatesOnCloseAndRejectsLateServerResponse() throws Exception {
    Set<Long> before = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());
    CountDownLatch arrived = new CountDownLatch(1);
    CountDownLatch responseAttempted = new CountDownLatch(1);
    _server.createContext("/metrics", exchange -> {
      arrived.countDown();
      awaitRelease();
      try {
        exchange.sendResponseHeaders(200, 2);
        try (var output = exchange.getResponseBody()) {
          output.write("{}".getBytes(StandardCharsets.UTF_8));
        }
      } catch (java.io.IOException disconnected) {
        // Closing the client may cancel the socket before the delayed response is written.
      } finally {
        exchange.close();
        responseAttempted.countDown();
      }
    });
    AtomicInteger callbacks = new AtomicInteger();
    try (AsyncRecoveryJsonClient client = client(body -> callbacks.incrementAndGet(), error -> callbacks.incrementAndGet())) {
      client.start();
      assertTrue(arrived.await(2, TimeUnit.SECONDS));
      var pending = client.fetchOnce();
      List<Thread> owned = Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> "recovery-json-poller".equals(thread.getName()) && !before.contains(thread.getId())).toList();
      assertEquals("start must create the real polling worker", 1, owned.size());
      client.close();
      assertTrue("close must settle the request callback", pending.isDone());
      TimeUnit.SECONDS.timedJoin(owned.get(0), 2);
      assertFalse("owned poller survived close", owned.get(0).isAlive());
      _releaseResponse.countDown();
      assertTrue(responseAttempted.await(2, TimeUnit.SECONDS));
      client.fetchOnce().get(1, TimeUnit.SECONDS);
      assertEquals(0, callbacks.get());
    }
  }

  /** Create a local streaming server for transport lifecycle checks. */
  @Before
  public void setUp() throws Exception {
    _server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    _serverThreads = Executors.newCachedThreadPool();
    _server.setExecutor(_serverThreads);
    _server.start();
    _endpoint = URI.create("http://127.0.0.1:" + _server.getAddress().getPort() + "/metrics");
  }

  /** Release pending responses and stop test-owned resources. */
  @After
  public void tearDown() {
    _releaseResponse.countDown();
    _server.stop(0);
    _serverThreads.shutdownNow();
  }

  @Test
  public void testRejectsUnrepresentablePollingAndTimeoutDurations() {
    Duration overflow = Duration.ofSeconds(Long.MAX_VALUE);
    assertThrows(IllegalArgumentException.class,
        () -> new AsyncRecoveryJsonClient(_endpoint, overflow, Duration.ofSeconds(5), body -> { }, error -> { }));
    assertThrows(IllegalArgumentException.class,
        () -> new AsyncRecoveryJsonClient(_endpoint, Duration.ofSeconds(2), overflow, body -> { }, error -> { }));
  }

  @Test
  public void testGetRejectsOversizedBodyBeforeConnectionCloses() throws Exception {
    oversizedResponse();
    AtomicReference<String> failure = new AtomicReference<>();
    AtomicInteger accepted = new AtomicInteger();
    try (AsyncRecoveryJsonClient client = client(body -> accepted.incrementAndGet(), failure::set)) {
      client.fetchOnce().get(2, TimeUnit.SECONDS);
      assertEquals("RESPONSE_TOO_LARGE", failure.get());
      assertEquals(0, accepted.get());
    }
  }

  @Test
  public void testPostRejectsOversizedBodyBeforeConnectionCloses() throws Exception {
    oversizedResponse();
    try (AsyncRecoveryJsonClient client = client(body -> { }, error -> { })) {
      assertThrows(ExecutionException.class, () -> client.post(_endpoint, "{}").get(2, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAcceptsUtf8GetAndPostResponses() throws Exception {
    String payload = "{\"state\":\"готово\"}";
    _server.createContext("/metrics", exchange -> {
      exchange.getRequestBody().close();
      byte[] bytes = payload.getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, bytes.length);
      try (var output = exchange.getResponseBody()) {
        output.write(bytes);
      }
    });
    AtomicReference<String> accepted = new AtomicReference<>();
    try (AsyncRecoveryJsonClient client = client(accepted::set, error -> fail(error))) {
      client.fetchOnce().get(2, TimeUnit.SECONDS);
      assertEquals(payload, accepted.get());
      assertEquals(payload, client.post(_endpoint, "{}").get(2, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testAcceptsExactlyTheByteLimit() throws Exception {
    _server.createContext("/metrics", exchange -> {
      exchange.getRequestBody().close();
      exchange.sendResponseHeaders(200, 1_048_576);
      try (var output = exchange.getResponseBody()) {
        output.write(new byte[1_048_576]);
      }
    });
    AtomicInteger acceptedBytes = new AtomicInteger();
    try (AsyncRecoveryJsonClient client = client(body -> acceptedBytes.set(body.length()), error -> fail(error))) {
      client.fetchOnce().get(2, TimeUnit.SECONDS);
      assertEquals(1_048_576, acceptedBytes.get());
      assertEquals(1_048_576, client.post(_endpoint, "{}").get(2, TimeUnit.SECONDS).length());
    }
  }

  @Test
  public void testTimeoutIncludesAnUnfinishedResponseBody() throws Exception {
    _server.createContext("/metrics", exchange -> {
      exchange.sendResponseHeaders(200, 0);
      try (var output = exchange.getResponseBody()) {
        output.write('{');
        output.flush();
        awaitRelease();
      }
    });
    AtomicReference<String> failure = new AtomicReference<>();
    try (AsyncRecoveryJsonClient client = new AsyncRecoveryJsonClient(_endpoint, Duration.ofSeconds(2),
        Duration.ofMillis(150), body -> fail("incomplete body accepted"), failure::set)) {
      client.fetchOnce().get(2, TimeUnit.SECONDS);
      assertEquals("HTTP_ERROR", failure.get());
      assertThrows(ExecutionException.class, () -> client.post(_endpoint, "{}").get(2, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testCloseCancelsPendingReadAndFencesLaterResponse() throws Exception {
    CountDownLatch requestArrived = new CountDownLatch(1);
    _server.createContext("/metrics", exchange -> {
      requestArrived.countDown();
      awaitRelease();
      exchange.sendResponseHeaders(200, 2);
      try (var output = exchange.getResponseBody()) {
        output.write("{}".getBytes(StandardCharsets.UTF_8));
      }
    });
    AtomicInteger callbacks = new AtomicInteger();
    try (AsyncRecoveryJsonClient client = client(body -> callbacks.incrementAndGet(), error -> callbacks.incrementAndGet())) {
      var pending = client.fetchOnce();
      assertTrue(requestArrived.await(2, TimeUnit.SECONDS));
      client.close();
      assertTrue(pending.isDone());
      assertEquals(0, callbacks.get());
      _releaseResponse.countDown();
      client.fetchOnce().get(1, TimeUnit.SECONDS);
      assertEquals(0, callbacks.get());
    }
  }

  private AsyncRecoveryJsonClient client(java.util.function.Consumer<String> body, java.util.function.Consumer<String> error) {
    return new AsyncRecoveryJsonClient(_endpoint, Duration.ofSeconds(2), Duration.ofSeconds(5), body, error);
  }

  private void oversizedResponse() {
    _server.createContext("/metrics", exchange -> {
      exchange.getRequestBody().close();
      exchange.sendResponseHeaders(200, 0);
      try (var output = exchange.getResponseBody()) {
        output.write(new byte[1_048_577]);
        output.flush();
        awaitRelease();
      }
    });
  }

  private void awaitRelease() {
    try {
      _releaseResponse.await(5, TimeUnit.SECONDS);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
