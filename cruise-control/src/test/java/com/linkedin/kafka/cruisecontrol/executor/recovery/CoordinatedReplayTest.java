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
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.*;
import static org.junit.Assert.*;


/** Independent recorded inputs verify policy decisions; confirmations are inputs, never invented Kafka effects. */
@RunWith(Parameterized.class)
public class CoordinatedReplayTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private final JsonNode _trace;
  private final JsonNode _settings;

  public CoordinatedReplayTest(String name, JsonNode trace, JsonNode settings) {
    _trace = trace;
    _settings = settings;
  }

  /** @return explicit immutable inputs and independent expected outcomes for each replay */
  @Parameterized.Parameters(name = "{0}")
  public static Collection<Object[]> traces() throws Exception {
    try (InputStream stream = CoordinatedReplayTest.class.getResourceAsStream("/coordinated-v2/traces.json")) {
      assertNotNull("independent replay fixture is required", stream);
      JsonNode root = JSON.readTree(new String(stream.readAllBytes(), StandardCharsets.UTF_8));
      assertEquals(1, root.path("schemaVersion").intValue());
      List<Object[]> traces = new ArrayList<>();
      for (JsonNode trace : root.path("traces")) {
        traces.add(new Object[]{trace.path("name").textValue(), trace, root.path("controlSettings")});
      }
      assertTrue("all six replay boundaries must be represented", traces.size() >= 6);
      return traces;
    }
  }

  @Test
  public void testRecordedInputsAgainstProductionPolicy() throws Exception {
    State state = JSON.treeToValue(_trace.path("initialState"), State.class);
    CoordinatedRecoveryPolicy policy = new CoordinatedRecoveryPolicy();
    int index = 0;
    for (JsonNode event : _trace.path("events")) {
      Input input = input(event.path("input"));
      Transition transition = policy.evaluate(input, state);
      state = transition.state();
      String context = _trace.path("name").textValue() + " event " + index++;
      JsonNode expected = event.path("expected");
      Decision actual = transition.decision();
      assertEquals(context, expected.path("coordinate").textValue(), actual.coordinate().name());
      assertEquals(context, expected.path("reason").textValue(), actual.reason());
      assertEquals(context, expected.path("phase").textValue(), actual.phase().name());
      assertEquals(context, expected.path("rateBytesPerSecond").longValue(), actual.target().rateBytesPerSecond());
      assertEquals(context, expected.path("concurrency").intValue(), actual.target().concurrency());
      if (expected.has("healthyEpochs")) {
        assertEquals(context, expected.path("healthyEpochs").intValue(), state.healthyEpochs());
      }
      if (expected.has("startupExited")) {
        assertEquals(context, expected.path("startupExited").booleanValue(), state.startupExited());
      }
      if (expected.has("shortEwma")) {
        assertNotNull(context, state.shortEwma());
        assertEquals(context, expected.path("shortEwma").doubleValue(), state.shortEwma(), 1e-8);
      }
      if (expected.has("probeOutcome")) {
        assertNotNull(context, state.probe());
        assertEquals(context, expected.path("probeOutcome").textValue(), state.probe().outcome().name());
      }
      if (expected.has("qualityFlag")) {
        assertTrue(context, actual.qualityFlags().contains(expected.path("qualityFlag").textValue()));
      }
    }
    assertTrue("a trace must contain sequential transitions", index >= 2);
  }

  private Input input(JsonNode node) throws Exception {
    ObjectNode wire = node.path("observation").deepCopy();
    wire.set("controlSettings", _settings);
    CoordinatedObservation observation = CoordinatedObservation.parse(JSON.writeValueAsString(wire));
    long now = node.path("nowNanos").longValue();
    var cache = new RecoveryObservationProvider.CachedObservation(observation,
        node.path("receivedNanos").longValue(), node.path("advancedNanos").longValue(), node.path("newSequence").booleanValue(),
        node.hasNonNull("problem") ? node.path("problem").textValue() : null, node.path("sourceGeneration").longValue());
    return new Input(now, observation.settings(), cache,
        node.hasNonNull("progress") ? JSON.treeToValue(node.path("progress"), AsyncRecoveryProgressSampler.ProgressSnapshot.class) : null,
        new RecoveryResourceSampler.ResourceEvidence(List.of(), false), JSON.treeToValue(node.path("applied"), Limits.class),
        node.path("active").intValue(), node.path("pending").intValue(), JSON.treeToValue(node.path("safety"), Safety.class),
        node.path("actionInFlight").booleanValue(),
        node.hasNonNull("lastAction") ? JSON.treeToValue(node.path("lastAction"), Action.class) : null,
        barrier(node.path("observationBarrier")));
  }

  private static CoordinatedObservation.Barrier barrier(JsonNode node) {
    if (node.isMissingNode() || node.isNull()) {
      return null;
    }
    return new CoordinatedObservation.Barrier(node.path("loadSessionId").textValue(), node.path("sourceInstanceId").textValue(),
        node.path("actionGeneration").longValue(), node.path("plannedAfterElapsedNanos").longValue(),
        Instant.parse(node.path("capturedAt").textValue()));
  }
}
