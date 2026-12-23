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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Limits;


/** Immutable, explicit test input for actuator calibration; it is not an adaptive control mode. */
public record CoordinatedPilotProfile(int schemaVersion, String kind, String revision, String protocolSha256,
                                      Coordinate coordinate, int holdSeconds, List<Limits> steps) {
  private static final int MAX_PROFILE_BYTES = 65536;
  private static final long MIB = 1024L * 1024;

  public CoordinatedPilotProfile {
    require(schemaVersion == 1 && "ACTUATOR_PILOT".equals(kind), "Unsupported actuator pilot profile");
    require(revision != null && revision.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"), "Pilot revision is required");
    require(protocolSha256 != null && protocolSha256.matches("[0-9a-f]{64}"), "Pilot protocol SHA256 is required");
    require(coordinate == Coordinate.RATE || coordinate == Coordinate.CONCURRENCY, "Pilot changes one R/C coordinate");
    require(holdSeconds >= 1 && holdSeconds <= 300, "Pilot holdSeconds must be in 1..300");
    require(steps != null && steps.size() == 4 && steps.stream().allMatch(step -> step != null), "Pilot requires four steps");
    steps = List.copyOf(steps);
  }

  /**
   * Load once before acquiring the actuator; disabled normal executions never read a profile.
   * @param enabled explicit isolated-runtime opt-in, disabled by default
   * @param filename absolute path of the read-only, predeclared profile
   * @param settings normalized settings of the operation
   * @return detached profile, or null when the opt-in and path are both absent
   */
  public static CoordinatedPilotProfile load(boolean enabled, String filename, CoordinatedSettings settings) {
    if (!enabled) {
      require(filename == null || filename.isBlank(), "Pilot profile path requires explicit pilot enablement");
      return null;
    }
    require(filename != null && !filename.isBlank(), "Enabled pilot requires a profile path");
    Path file = Path.of(filename);
    require(file.isAbsolute(), "Pilot profile path must be absolute");
    try {
      require(Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS) && Files.size(file) <= MAX_PROFILE_BYTES,
          "Pilot profile must be a regular file no larger than 64 KiB");
      try (var input = Files.newInputStream(file)) {
        byte[] bytes = input.readNBytes(MAX_PROFILE_BYTES + 1);
        require(bytes.length <= MAX_PROFILE_BYTES, "Pilot profile exceeds 64 KiB");
        return parse(new String(bytes, StandardCharsets.UTF_8), settings);
      }
    } catch (IOException unavailable) {
      throw new IllegalArgumentException("Pilot profile is unavailable", unavailable);
    }
  }

  /** Strictly decode a detached input, preserving normal settings and bounds. */
  public static CoordinatedPilotProfile parse(String body, CoordinatedSettings settings) {
    require(body != null && body.length() <= MAX_PROFILE_BYTES, "Pilot profile is absent or oversized");
    var profile = CoordinatedJson.decode(CoordinatedJson.parse(body), CoordinatedPilotProfile.class);
    profile.validate(settings);
    return profile;
  }

  /** Verify operation bounds; pilot steps deliberately do not use adaptive slew rules. */
  public void validate(CoordinatedSettings settings) {
    if (settings == null) {
      throw new IllegalArgumentException("Actuator pilot requires operation settings");
    }
    require(settings.mode() == CoordinatedSettings.Mode.COORDINATED,
        "Actuator pilot requires explicit COORDINATED settings");
    Limits initial = new Limits(settings.throttle().initialBytesPerSecond(), settings.concurrency().initial());
    require(steps.get(0).equals(initial), "Pilot first step must equal the operation's initial R/C");
    long[] rates = {MIB, 2 * MIB, 4 * MIB, MIB};
    int[] concurrency = {1, 2, 3, 1};
    for (int index = 0; index < steps.size(); index++) {
      Limits step = steps.get(index);
      require(step.rateBytesPerSecond() >= settings.throttle().minBytesPerSecond()
          && step.rateBytesPerSecond() <= settings.throttle().maxBytesPerSecond()
          && step.concurrency() >= settings.concurrency().min() && step.concurrency() <= settings.concurrency().max(),
          "Pilot target is outside the operation bounds");
      require(coordinate == Coordinate.RATE
          ? step.rateBytesPerSecond() == rates[index] && step.concurrency() == initial.concurrency()
          : step.rateBytesPerSecond() == initial.rateBytesPerSecond() && step.concurrency() == concurrency[index],
          "Pilot must follow R 1/2/4/1 MiB/s or C 1/2/3/1 with the other coordinate fixed");
    }
  }

  long holdNanos() {
    return TimeUnit.SECONDS.toNanos(holdSeconds);
  }

  String reason(int index) {
    return "ACTUATOR_PILOT_" + coordinate.name() + "_STEP_" + index;
  }

  private static void require(boolean condition, String reason) {
    if (!condition) {
      throw new IllegalArgumentException(reason);
    }
  }
}
