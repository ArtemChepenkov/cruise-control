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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;


/** Cross-build contract checks using the source generator's independently hashed fixture. */
public class CoordinatedObservationTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  public void testParsesSharedFixtureAndBarrier() throws IOException {
    JsonNode input = fixture();
    CoordinatedObservation result = CoordinatedObservation.parse(input);
    assertEquals("load-session-1", result.loadSessionId());
    assertEquals(20, result.snapshotSequence());
    assertEquals(97, result.slo().successful());
    assertEquals(3, result.slo().errors());
    assertEquals(Duration.ofSeconds(2), result.settings().observation().epoch());
    assertEquals(1_048_576, result.settings().throttle().initialBytesPerSecond());
    assertEquals(7, result.barrier().actionGeneration());
    assertEquals(result.barrier(), CoordinatedObservation.parseBarrier(input.get("barrier")));
    assertTrue(result.qualityFlags().isEmpty());
    assertTrue(result.producerDiagnostics().isEmpty());
    assertThrows(UnsupportedOperationException.class, () -> result.epochs().clear());
    assertThrows(UnsupportedOperationException.class, () -> result.slo().errorsByType().clear());
  }

  @Test
  public void testRejectsMissingAndCoercedFields() throws IOException {
    for (String key : new String[] {"schemaVersion", "loadSessionId", "snapshotSequence", "qualityFlags", "pending"}) {
      ObjectNode input = fixture();
      input.remove(key);
      assertThrows(key, IllegalArgumentException.class, () -> CoordinatedObservation.parse(input));
    }
    ObjectNode input = fixture();
    input.put("snapshotSequence", 20.5);
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(input));
    input.put("snapshotSequence", "20");
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(input));
    input.putNull("snapshotSequence");
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(input));
  }

  @Test
  public void testPayloadHashCannotHideChangedSettings() throws IOException {
    ObjectNode input = fixture();
    ((ObjectNode) input.at("/controlSettings/slo")).put("produceP99Ms", 1000);
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(input));
  }

  @Test
  public void testSettingsValidateBoundsAndNormalizedTypes() throws IOException {
    ObjectNode settings = (ObjectNode) fixture().get("controlSettings");
    CoordinatedSettings parsed = CoordinatedSettings.parse(settings);
    parsed.validate(6);
    assertThrows(IllegalArgumentException.class, () -> parsed.validate(1));
    ((ObjectNode) settings.at("/recovery/control/throttle")).put("initialBytesPerSecond", "1048576");
    ObjectNode invalidRate = settings;
    assertThrows(IllegalArgumentException.class, () -> CoordinatedSettings.parse(invalidRate));
    settings = (ObjectNode) fixture().get("controlSettings");
    ((ObjectNode) settings.at("/recovery/control/reaction")).put("shortEwma", "PT20S");
    ObjectNode invalid = settings;
    assertThrows(IllegalArgumentException.class, () -> CoordinatedSettings.parse(invalid));
  }

  @Test
  public void testAllErrorsKeepLatencyUnknown() throws IOException {
    ObjectNode input = fixture();
    ObjectNode slo = (ObjectNode) input.get("slo");
    slo.put("successful", 0).put("errors", 100);
    for (String field : new String[] {"p50Ms", "p95Ms", "p99Ms", "meanSuccessfulMs"}) {
      slo.putNull(field);
    }
    ((ObjectNode) input.get("rates")).put("successful", 0);
    input.putNull("barrier");
    input.putNull("postBarrierSlo");
    input.putArray("postBarrierEpochs");
    CoordinatedObservation result = CoordinatedObservation.parse(input);
    assertNull(result.slo().p99Ms());
    assertEquals(100, result.slo().errors());
    assertNotNull(result.settings());
    assertFalse(result.epochs().isEmpty());
  }

  @Test
  public void testRejectsImpossibleCountersAndForeignBarrier() throws IOException {
    ObjectNode input = fixture();
    ((ObjectNode) input.get("rates")).put("successful", 119);
    ObjectNode counters = input;
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(counters));
    input = fixture();
    ((ObjectNode) input.get("barrier")).put("sourceInstanceId", "foreign");
    ObjectNode foreign = input;
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(foreign));
  }

  @Test
  public void testRejectsDuplicateKeysAndTrailingDocuments() throws IOException {
    String document = fixture().toString();
    String duplicate = document.replace("\"snapshotSequence\":20", "\"snapshotSequence\":20,\"snapshotSequence\":21");
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(duplicate));
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parse(document + " {}"));
  }

  @Test
  public void testBarrierCountersCannotBeCoerced() throws IOException {
    ObjectNode barrier = (ObjectNode) fixture().get("barrier");
    barrier.put("actionGeneration", 7.5);
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parseBarrier(barrier));
    barrier.put("actionGeneration", "7");
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parseBarrier(barrier));
    barrier.putNull("actionGeneration");
    assertThrows(IllegalArgumentException.class, () -> CoordinatedObservation.parseBarrier(barrier));
  }

  private static ObjectNode fixture() throws IOException {
    try (var stream = CoordinatedObservationTest.class.getResourceAsStream("/coordinated-v2/protocol.json")) {
      assertNotNull(stream);
      return (ObjectNode) JSON.readTree(stream);
    }
  }
}
