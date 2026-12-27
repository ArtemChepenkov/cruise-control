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

package com.linkedin.kafka.cruisecontrol.executor;

import com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedSettings;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

import static org.junit.Assert.*;


/** Explicit V2 preparation never interprets a V1 response as a valid source. */
public class CoordinatedRequestCompatibilityTest {
  private static final String HASH = "9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586";

  @Test
  public void testStrictRequestRequiresOwnedModeSessionAndHash() {
    assertEquals(CoordinatedSettings.Mode.FIXED, new CoordinatedSettings.CoordinatedExecutionRequest(
        CoordinatedSettings.Mode.FIXED, "session", HASH).mode());
    assertThrows(IllegalArgumentException.class, () -> new CoordinatedSettings.CoordinatedExecutionRequest(
        CoordinatedSettings.Mode.STOCK, "session", HASH));
    assertThrows(IllegalArgumentException.class, () -> new CoordinatedSettings.CoordinatedExecutionRequest(
        CoordinatedSettings.Mode.COORDINATED, " ", HASH));
    assertThrows(IllegalArgumentException.class, () -> new CoordinatedSettings.CoordinatedExecutionRequest(
        CoordinatedSettings.Mode.COORDINATED, "session", "bad"));
  }

  @Test
  public void testPreflightRejectsLegacyAndForeignSourceBeforeReturningPreparedSettings() throws Exception {
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    AtomicReference<String> body = new AtomicReference<>("{\"schemaVersion\":1}");
    server.createContext("/metrics", exchange -> {
      byte[] payload = body.get().getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, payload.length);
      try (var output = exchange.getResponseBody()) {
        output.write(payload);
      }
    });
    server.start();
    try {
      URI metrics = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/metrics");
      URI barrier = metrics.resolve("/barriers");
      var request = new CoordinatedSettings.CoordinatedExecutionRequest(CoordinatedSettings.Mode.COORDINATED, "load-session-1", HASH);
      assertThrows(IllegalArgumentException.class, () -> request.prepare(metrics, barrier, Duration.ofSeconds(1), 6));
      try (var fixture = getClass().getResourceAsStream("/coordinated-v2/protocol.json")) {
        body.set(new String(fixture.readAllBytes(), StandardCharsets.UTF_8));
      }
      var prepared = request.prepare(metrics, barrier, Duration.ofSeconds(1), 6);
      assertEquals(request, prepared.request());
      assertEquals(HASH, prepared.observation().controlHash());
      body.set(body.get().replace("load-session-1", "foreign"));
      assertThrows(IllegalArgumentException.class, () -> request.prepare(metrics, barrier, Duration.ofSeconds(1), 6));
    } finally {
      server.stop(0);
    }
  }
}
