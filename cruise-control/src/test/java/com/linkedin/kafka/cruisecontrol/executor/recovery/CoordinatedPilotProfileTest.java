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

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.Test;

import static org.junit.Assert.*;


/** Pilot input is immutable, explicit, bounded and separate from normal algorithm settings. */
public class CoordinatedPilotProfileTest {
  @Test
  public void testDisabledByDefaultAndCannotSilentlyConsumeAProfile() throws Exception {
    var config = new KafkaCruiseControlConfig(KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties());
    assertFalse(config.getBoolean(ExecutorConfig.RECOVERY_CONTROL_V2_PILOT_ENABLED_CONFIG));
    assertEquals("", config.getString(ExecutorConfig.RECOVERY_CONTROL_V2_PILOT_PROFILE_PATH_CONFIG));
    assertNull(CoordinatedPilotProfile.load(false, "", settings()));
    assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.load(false, "/missing.json", settings()));
  }

  @Test
  public void testEnabledProfileMustExistAndBeBoundedBeforeAcquisition() throws Exception {
    assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.load(true, "", settings()));
    assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.load(true, "/missing-pilot.json", settings()));
    Path file = Files.createTempFile("coordinated-pilot", ".json");
    try {
      Files.writeString(file, profile(), StandardCharsets.UTF_8);
      var value = CoordinatedPilotProfile.load(true, file.toString(), settings());
      assertEquals("task16-r1", value.revision());
      assertEquals("a".repeat(64), value.protocolSha256());
      Files.writeString(file, " ".repeat(65537));
      assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.load(true, file.toString(), settings()));
    } finally {
      Files.delete(file);
    }
  }

  @Test
  public void testRejectsMalformedAndUnknownPilotFields() throws Exception {
    String body = profile();
    for (String invalid : new String[] {
        body.replace("\"schemaVersion\":1", "\"schemaVersion\":2"),
        body.replace("ACTUATOR_PILOT", "COORDINATED"),
        body.replace("\"holdSeconds\":30", "\"holdSeconds\":0"),
        body.replace("\"holdSeconds\":30", "\"holdSeconds\":30.5"),
        body.replace("\"coordinate\":\"RATE\"", "\"coordinate\":\"FALLBACK\""),
        body.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"schemaVersion\":1"),
        body.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"unexpected\":true"),
        body.replace("a".repeat(64), "no-protocol-hash")}) {
      assertThrows(invalid, IllegalArgumentException.class, () -> CoordinatedPilotProfile.parse(invalid, settings()));
    }
  }

  @Test
  public void testRejectsInitialMismatchBoundsAndMixedCoordinates() throws Exception {
    String body = profile();
    assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.parse(body, null));
    for (String invalid : new String[] {
        body.replaceFirst("1048576", "2097152"),
        body.replace("4194304", "8388608"),
        body.replaceFirst("\"concurrency\":2", "\"concurrency\":1"),
        body.replace("\"rateBytesPerSecond\":2097152,\"concurrency\":2",
                     "\"rateBytesPerSecond\":2097152,\"concurrency\":3")}) {
      assertThrows(invalid, IllegalArgumentException.class, () -> CoordinatedPilotProfile.parse(invalid, settings()));
    }
    var normal = settings();
    var rateOnly = new CoordinatedSettings(normal.slo(), CoordinatedSettings.Mode.COORDINATED_RATE_ONLY,
        normal.throttle(), normal.concurrency(), normal.observation(), normal.reaction(), normal.progress());
    assertThrows(IllegalArgumentException.class, () -> CoordinatedPilotProfile.parse(body, rateOnly));
  }

  @Test
  public void testDeclaredStepsAreDetachedAndCannotBeChangedAfterLoad() throws Exception {
    var value = CoordinatedPilotProfile.parse(profile(), settings());
    assertEquals(4, value.steps().size());
    assertEquals(CoordinatedPolicyModel.Coordinate.RATE, value.coordinate());
    assertEquals(30, value.holdSeconds());
    assertThrows(UnsupportedOperationException.class, () -> value.steps().clear());
  }

  static CoordinatedSettings settings() throws Exception {
    try (var stream = CoordinatedPilotProfileTest.class.getResourceAsStream("/coordinated-v2/protocol.json")) {
      return CoordinatedObservation.parse(new String(stream.readAllBytes(), StandardCharsets.UTF_8)).settings();
    }
  }

  static String profile() {
    return "{\"schemaVersion\":1,\"kind\":\"ACTUATOR_PILOT\",\"revision\":\"task16-r1\",\"protocolSha256\":\""
        + "a".repeat(64) + "\",\"coordinate\":\"RATE\",\"holdSeconds\":30,\"steps\":["
        + "{\"rateBytesPerSecond\":1048576,\"concurrency\":2},"
        + "{\"rateBytesPerSecond\":2097152,\"concurrency\":2},"
        + "{\"rateBytesPerSecond\":4194304,\"concurrency\":2},"
        + "{\"rateBytesPerSecond\":1048576,\"concurrency\":2}]}";
  }
}
