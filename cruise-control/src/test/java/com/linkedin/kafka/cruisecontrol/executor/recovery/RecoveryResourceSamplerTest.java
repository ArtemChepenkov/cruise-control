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
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;


/** Resource diagnostics have their own freshness and never fabricate a healthy SLO. */
public class RecoveryResourceSamplerTest {
  private HttpServer _server;
  private final AtomicLong _nanos = new AtomicLong();
  private final AtomicLong _status = new AtomicLong(200);
  private final AtomicReference<String> _body = new AtomicReference<>();

  /** Start an independent loopback source for each diagnostic test. */
  @Before
  public void setUp() throws IOException {
    _server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    _server.createContext("/resources", exchange -> {
      byte[] body = _body.get().getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders((int) _status.get(), body.length);
      try (var stream = exchange.getResponseBody()) {
        stream.write(body);
      }
    });
    _server.start();
  }

  /** Stop the test source after all client requests are closed. */
  @After
  public void tearDown() {
    _server.stop(0);
  }

  @Test
  public void testNoEndpointIsUnknownWithoutStartingIo() throws Exception {
    try (var sampler = new RecoveryResourceSampler(null, "session", Duration.ofSeconds(2),
        Duration.ofSeconds(6), _nanos::get)) {
      sampler.start();
      sampler.pollOnce().get(1, TimeUnit.SECONDS);
      assertTrue(sampler.latest().samples().isEmpty());
      assertFalse(sampler.latest().complete());
      assertEquals("NOT_CONFIGURED", sampler.problem());
    }
  }

  @Test
  public void testIntervalsMustFitTheLocalMonotonicClockBeforeTransportIsCreated() {
    for (Duration invalid : new Duration[]{Duration.ZERO, Duration.ofSeconds(-1), Duration.ofSeconds(Long.MAX_VALUE)}) {
      assertThrows(IllegalArgumentException.class, () -> new RecoveryResourceSampler(null, "session", invalid,
          Duration.ofSeconds(6), _nanos::get));
      assertThrows(IllegalArgumentException.class, () -> new RecoveryResourceSampler(null, "session", Duration.ofSeconds(2),
          invalid, _nanos::get));
    }
  }

  @Test
  public void testVerifiedQuotaAndDuplicateResponsesDoNotRefreshSampleAge() throws Exception {
    _body.set(body("session", "source", 1, "CPU", "0.95", "1.0", "CPU_QUOTA"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      var sample = sampler.latest().samples().get(0);
      assertEquals(.95, sample.utilizationRatio(), 0);
      assertEquals(0, sample.receivedNanos());
      assertTrue(sampler.latest().complete());
      _nanos.set(Duration.ofSeconds(3).toNanos());
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals(0, sampler.latest().samples().get(0).receivedNanos());
      _nanos.set(Duration.ofSeconds(7).toNanos());
      assertNull(sampler.latest().samples().get(0).utilizationRatio());
      assertFalse(sampler.latest().samples().get(0).measured());
      assertFalse(sampler.latest().complete());
    }
  }

  @Test
  public void testKnownDenominatorIsRequiredAndCalibrationMustMatchResourceKind() throws Exception {
    _body.set(body("session", "source", 1, "CPU", "95", "100", "HOST_PERCENT"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertNull(sampler.latest().samples().get(0).utilizationRatio());
      assertFalse(sampler.latest().complete());
      _body.set(body("session", "source", 2, "NETWORK", "90", "100", "CALIBRATION:NETWORK:profile-a"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals(.9, sampler.latest().samples().get(0).utilizationRatio(), 0);
      _body.set(body("session", "source", 3, "DISK", "90", "100", "CALIBRATION:NETWORK:profile-a"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertNull(sampler.latest().samples().get(0).utilizationRatio());
    }
  }

  @Test
  public void testForeignSessionsAndSourceResetsCannotBecomeSecondSaturationSample() throws Exception {
    _body.set(body("session", "source", 1, "CPU", "0.95", "1", "CPU_QUOTA"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      _body.set(body("foreign", "source", 2, "CPU", "0.95", "1", "CPU_QUOTA"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals(1, sampler.latest().samples().get(0).sequence());
      assertEquals("FOREIGN_SESSION", sampler.problem());
      _body.set(body("session", "restarted", 1, "CPU", "0.95", "1", "CPU_QUOTA"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertTrue(sampler.latest().samples().isEmpty());
      assertEquals("SOURCE_RESET", sampler.problem());
      assertEquals(1, sampler.latest().sourceGeneration());
      _body.set(body("session", "restarted", 2, "CPU", "0.95", "1", "CPU_QUOTA"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals(2, sampler.latest().samples().get(0).sequence());
      assertTrue(sampler.latest().complete());
      assertEquals(1, sampler.latest().sourceGeneration());
    }
  }

  @Test
  public void testSequenceRegressionPersistsGenerationAcrossFreshAndExpiredSamples() throws Exception {
    _body.set(body("session", "source", 3, "CPU", "0.95", "1", "CPU_QUOTA"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      _body.set(body("session", "source", 1, "CPU", "0.95", "1", "CPU_QUOTA"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals("SEQUENCE_REGRESSION", sampler.problem());
      assertEquals(1, sampler.latest().sourceGeneration());
      _body.set(body("session", "source", 2, "CPU", "0.95", "1", "CPU_QUOTA"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertTrue(sampler.latest().complete());
      assertEquals(1, sampler.latest().sourceGeneration());
      _nanos.set(Duration.ofSeconds(7).toNanos());
      assertFalse(sampler.latest().complete());
      assertEquals(1, sampler.latest().sourceGeneration());
    }
  }

  @Test
  public void testAdvancedSequenceWithCachedSourceTimestampIsNotFresh() throws Exception {
    _body.set(body("session", "source", 1, "CPU", "0.95", "1", "CPU_QUOTA"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      _nanos.set(Duration.ofSeconds(3).toNanos());
      _body.set(body("session", "source", 2, "CPU", "0.95", "1", "CPU_QUOTA")
          .replace("00:00:02Z", "00:00:01Z"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals(1, sampler.latest().samples().get(0).sequence());
      assertEquals(0, sampler.latest().samples().get(0).receivedNanos());
    }
  }

  @Test
  public void testUnknownCapacityIsNotZeroAndMissingTypedFieldsAreRejected() throws Exception {
    String original = body("session", "source", 1, "CPU", "0.95", "null", "CPU_QUOTA");
    _body.set(original);
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertNull(sampler.latest().samples().get(0).utilizationRatio());
      assertFalse(sampler.latest().complete());
      _body.set(original.replace("\"capacity\":null,", ""));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals("INVALID_RESOURCE_PAYLOAD", sampler.problem());
      _body.set(original.replace("\"measured\":true", "\"measured\":false")
          .replace("\"capacityVerified\":true", "\"capacityVerified\":\"true\""));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals("INVALID_RESOURCE_PAYLOAD", sampler.problem());
      _body.set(original.replace("\"sequence\":1", "\"sequence\":1.0"));
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertEquals("INVALID_RESOURCE_PAYLOAD", sampler.problem());
    }
  }

  @Test
  public void testHttpFailurePreservesReceiptAgeUntilCacheExpires() throws Exception {
    _body.set(body("session", "source", 1, "CPU", "0.95", "1", "CPU_QUOTA"));
    try (var sampler = sampler()) {
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      _nanos.set(Duration.ofSeconds(3).toNanos());
      _status.set(503);
      sampler.pollOnce().get(10, TimeUnit.SECONDS);
      assertTrue(sampler.problem().contains("503"));
      assertEquals(0, sampler.latest().samples().get(0).receivedNanos());
      _nanos.set(Duration.ofSeconds(7).toNanos());
      assertNull(sampler.latest().samples().get(0).utilizationRatio());
      assertEquals("STALE_RESOURCE_SAMPLE", sampler.problem());
    }
  }

  private RecoveryResourceSampler sampler() {
    URI uri = URI.create("http://127.0.0.1:" + _server.getAddress().getPort() + "/resources");
    return new RecoveryResourceSampler(uri, "session", Duration.ofHours(1), Duration.ofSeconds(6), _nanos::get);
  }

  private static String body(String session, String source, int sequence, String kind, String usage,
      String capacity, String capacitySource) {
    return "{\"schemaVersion\":2,\"loadSessionId\":\"" + session + "\",\"sourceInstanceId\":\"" + source
        + "\",\"sequence\":" + sequence + ",\"sampledAt\":\"2026-11-29T00:00:0" + sequence
        + "Z\",\"complete\":true,\"samples\":[{\"brokerId\":1,\"kind\":\"" + kind + "\",\"usage\":" + usage
        + ",\"capacity\":" + capacity + ",\"capacitySource\":\"" + capacitySource
        + "\",\"capacityVerified\":true,\"measured\":true}]}";
  }
}
