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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.github.tomakehurst.wiremock.junit.WireMockRule;
import java.nio.charset.StandardCharsets;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Rule;
import org.junit.Test;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.junit.Assert.*;


/** Checks HTTP I/O, immutable reads, source continuity and execution fences. */
public class AsyncRecoveryObservationProviderTest {
  private static final String PATH = "/api/load/v2/metrics/current";
  private static final String BARRIERS = "/api/load/v2/barriers";
  private static final String HASH = "9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586";
  @Rule
  public WireMockRule _server = new WireMockRule(0);
  private final AtomicLong _nanos = new AtomicLong();

  @Test
  public void testRepeatedHttpResponseDoesNotRenewFreshness() throws Exception {
    stub(fixture());
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertTrue(provider.latest().fresh(_nanos.get(), Duration.ofSeconds(6)));
      long advanced = provider.latest().advancedNanos();
      _nanos.set(Duration.ofSeconds(7).toNanos());
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals(advanced, provider.latest().advancedNanos());
      assertFalse(provider.latest().newSequence());
      assertFalse(provider.latest().fresh(_nanos.get(), Duration.ofSeconds(6)));
      assertEquals("SOURCE_SEQUENCE_REPEATED", provider.latest().problem());
    }
  }

  @Test
  public void testHttpFailureAndChangedPayloadKeepLastGoodObservation() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      var original = provider.latest().value();
      _server.stubFor(get(urlEqualTo(PATH)).willReturn(aResponse().withStatus(503)));
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals(original, provider.latest().value());
      assertEquals("HTTP_503", provider.latest().problem());
      frame.put("sourceElapsedNanos", 21_000_000_000L);
      stub(frame);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals("SOURCE_SEQUENCE_REUSED", provider.latest().problem());
      assertEquals(original, provider.latest().value());
    }
  }

  @Test
  public void testRegressionRemainsVisibleAfterFollowingFreshFrame() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      frame.put("snapshotSequence", 1);
      stub(frame);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      long resetGeneration = provider.latest().sourceGeneration();
      assertEquals(1, resetGeneration);
      assertEquals("SOURCE_RESET", provider.latest().problem());
      frame.put("snapshotSequence", 21);
      frame.put("sourceElapsedNanos", 21_000_000_000L);
      stub(frame);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals(resetGeneration, provider.latest().sourceGeneration());
      assertNull(provider.latest().problem());
    }
  }

  @Test
  public void testAdvancingEpochSequenceCannotReuseAnOlderClosedInterval() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      frame.put("snapshotSequence", 21);
      frame.put("sourceElapsedNanos", 21_000_000_000L);
      for (var epoch : frame.withArray("epochs")) {
        ((ObjectNode) epoch).put("sequence", epoch.get("sequence").asLong() + 2);
      }
      stub(frame);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals("SOURCE_RESET", provider.latest().problem());
      assertEquals(1, provider.latest().sourceGeneration());
    }
  }

  @Test
  public void testPayloadIntegrityFailureIsTerminalForThisExecution() throws Exception {
    ObjectNode original = fixture();
    stub(original);
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      ObjectNode changed = fixture();
      ((ObjectNode) changed.path("controlSettings").path("slo")).put("produceP99Ms", 3000);
      stub(changed);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertTrue(provider.latest().controlError());
      assertEquals("CONTROL_HASH_MISMATCH", provider.latest().problem());
      stub(original);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertTrue(provider.latest().controlError());
      assertFalse(provider.latest().fresh(_nanos.get(), Duration.ofSeconds(6)));
    }
  }

  @Test
  public void testSourceRestartResetsButForeignSessionIsNotAdopted() throws Exception {
    stub(fixture());
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      String restarted = fixture().toString().replace("source-instance-1", "source-instance-2");
      _server.stubFor(get(urlEqualTo(PATH)).willReturn(okJson(restarted)));
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals("SOURCE_RESET", provider.latest().problem());
      assertEquals(1, provider.latest().sourceGeneration());
      _server.stubFor(get(urlEqualTo(PATH)).willReturn(okJson(restarted.replace("load-session-1", "foreign"))));
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals("SESSION_MISMATCH", provider.latest().problem());
      assertEquals("load-session-1", provider.latest().value().loadSessionId());
    }
  }

  @Test
  public void testBlockedFetchDoesNotBlockReadsOrAllowConcurrentGet() throws Exception {
    stub(fixture());
    ExecutorService readers = Executors.newSingleThreadExecutor();
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      var before = provider.latest().value();
      _server.resetRequests();
      _server.stubFor(get(urlEqualTo(PATH)).willReturn(okJson(fixture().toString()).withFixedDelay(2000)));
      CompletableFuture<Void> blocked = provider.pollOnce();
      assertSame(blocked, provider.pollOnce());
      assertEquals(before, readers.submit(() -> provider.latest().value()).get(1, TimeUnit.SECONDS));
      provider.close();
      assertTrue(blocked.isDone());
      assertEquals(before, provider.latest().value());
      assertEquals("CLOSED", provider.latest().problem());
      _server.verify(lessThanOrExactly(1), getRequestedFor(urlEqualTo(PATH)));
    } finally {
      readers.shutdownNow();
    }
  }

  @Test
  public void testBarrierResponseMustMatchIdentityAndGeneration() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    _server.stubFor(post(urlEqualTo(BARRIERS)).willReturn(okJson(frame.get("barrier").toString())));
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      var barrier = provider.captureBarrier("load-session-1", "source-instance-1", 7).get(3, TimeUnit.SECONDS);
      assertEquals(7, barrier.actionGeneration());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> provider.captureBarrier("load-session-1", "source-instance-1", 8).get(3, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testDelayedBarrierFromAReplacedSourceIsRejected() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    _server.stubFor(post(urlEqualTo(BARRIERS)).willReturn(okJson(frame.get("barrier").toString()).withFixedDelay(1000)));
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      var oldBarrier = provider.captureBarrier("load-session-1", "source-instance-1", 7);
      _server.stubFor(get(urlEqualTo(PATH)).willReturn(okJson(frame.toString().replace("source-instance-1", "source-instance-2"))));
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals(1, provider.latest().sourceGeneration());
      assertThrows(java.util.concurrent.ExecutionException.class, () -> oldBarrier.get(3, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testPublishedBarrierMustAgreeWithAnInflightCaptureOfTheSameGeneration() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    ObjectNode response = ((ObjectNode) frame.get("barrier")).deepCopy();
    response.put("actionGeneration", 8);
    response.put("plannedAfterElapsedNanos", 20_500_000_000L);
    _server.stubFor(post(urlEqualTo(BARRIERS)).willReturn(okJson(response.toString()).withFixedDelay(1500)));
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      var pending = provider.captureBarrier("load-session-1", "source-instance-1", 8);
      frame.put("snapshotSequence", 21);
      frame.put("sourceElapsedNanos", 21_000_000_000L);
      ((ObjectNode) frame.get("barrier")).put("actionGeneration", 8).put("plannedAfterElapsedNanos", 20_250_000_000L);
      stub(frame);
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertEquals(8, provider.latest().value().barrier().actionGeneration());
      assertFalse("capture must still be in flight while its generation is published", pending.isDone());
      assertThrows(java.util.concurrent.ExecutionException.class, () -> pending.get(3, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testNewBarrierCannotMoveBehindTheLastObservedSourceTime() throws Exception {
    ObjectNode frame = fixture();
    stub(frame);
    ObjectNode response = ((ObjectNode) frame.get("barrier")).deepCopy();
    response.put("actionGeneration", 8);
    response.put("plannedAfterElapsedNanos", 1);
    _server.stubFor(post(urlEqualTo(BARRIERS)).willReturn(okJson(response.toString())));
    try (AsyncRecoveryObservationProvider provider = provider()) {
      provider.pollOnce().get(3, TimeUnit.SECONDS);
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> provider.captureBarrier("load-session-1", "source-instance-1", 8).get(3, TimeUnit.SECONDS));
    }
  }

  private AsyncRecoveryObservationProvider provider() {
    return new AsyncRecoveryObservationProvider(URI.create(_server.baseUrl() + PATH),
        URI.create(_server.baseUrl() + BARRIERS), "load-session-1", HASH,
        Duration.ofSeconds(2), Duration.ofSeconds(5), _nanos::get);
  }

  private void stub(ObjectNode frame) {
    _server.stubFor(get(urlEqualTo(PATH)).willReturn(okJson(frame.toString())));
  }

  private static ObjectNode fixture() throws Exception {
    try (var stream = AsyncRecoveryObservationProviderTest.class.getResourceAsStream("/coordinated-v2/protocol.json")) {
      return (ObjectNode) new ObjectMapper().readTree(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    }
  }
}
