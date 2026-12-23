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
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Immutable observations; freshness and statistical adequacy are evaluated by the consumer. */
public record CoordinatedObservation(
    int schemaVersion,
    String loadSessionId,
    String sourceInstanceId,
    long snapshotSequence,
    Instant generatedAt,
    long sourceElapsedNanos,
    String controlHash,
    CoordinatedSettings settings,
    Aggregates slo,
    List<Epoch> epochs,
    Rates rates,
    Pending pending,
    Barrier barrier,
    Aggregates postBarrierSlo,
    List<Epoch> postBarrierEpochs,
    Map<String, Double> producerDiagnostics,
    List<String> qualityFlags) {
  public CoordinatedObservation {
    require(schemaVersion == 2, "observation schemaVersion must be 2");
    require(nonBlank(loadSessionId) && nonBlank(sourceInstanceId), "session and source must not be blank");
    require(snapshotSequence >= 0 && sourceElapsedNanos >= 0 && generatedAt != null,
        "snapshotSequence, sourceElapsedNanos and generatedAt are required");
    require(controlHash != null && controlHash.matches("[0-9a-f]{64}"),
        "controlHash must contain 64 lowercase hexadecimal characters");
    require(settings != null, "settings are required");
    settings.validate(Integer.MAX_VALUE);
    if (slo == null || rates == null || pending == null) {
      throw new IllegalArgumentException("slo, rates and pending are required");
    }
    epochs = epochTail(epochs, sourceElapsedNanos, "epochs");
    postBarrierEpochs = epochTail(postBarrierEpochs, sourceElapsedNanos, "postBarrierEpochs");
    require(slo.completed() <= rates.completed() && slo.successful() <= rates.successful()
        && slo.errors() <= rates.completed() - rates.successful(),
        "slo counters must not exceed cumulative rates counters");
    require(pending.oldestAgeNanos() == null || pending.oldestAgeNanos() <= sourceElapsedNanos,
        "pending age must not exceed source elapsed time");
    if (barrier == null) {
      require(postBarrierSlo == null && postBarrierEpochs.isEmpty(),
          "post-barrier observations require a barrier");
    } else {
      require(barrier.loadSessionId().equals(loadSessionId)
          && barrier.sourceInstanceId().equals(sourceInstanceId)
          && barrier.plannedAfterElapsedNanos() <= sourceElapsedNanos,
          "barrier must belong to the snapshot session and source time");
      require(postBarrierSlo != null, "postBarrierSlo is required after a barrier");
      require(postBarrierSlo.completed() <= slo.completed()
          && postBarrierSlo.successful() <= slo.successful()
          && postBarrierSlo.errors() <= slo.errors(),
          "postBarrierSlo must be a subset of the global slo window");
    }
    producerDiagnostics = producerDiagnostics == null ? Map.of() : Map.copyOf(producerDiagnostics);
    producerDiagnostics.forEach((key, value) -> require(nonBlank(key)
        && value != null && Double.isFinite(value) && value >= 0,
        "producerDiagnostics must contain named finite non-negative values"));
    qualityFlags = qualityFlags == null ? List.of() : List.copyOf(qualityFlags);
    require(qualityFlags.stream().allMatch(CoordinatedObservation::nonBlank),
        "qualityFlags must contain non-blank names");
  }

  /** Source-local planned-time boundary captured after a confirmed control action. */
  public record Barrier(String loadSessionId, String sourceInstanceId, long actionGeneration,
      long plannedAfterElapsedNanos, Instant capturedAt) {
    public Barrier {
      require(nonBlank(loadSessionId) && nonBlank(sourceInstanceId), "barrier session and source are required");
      require(actionGeneration >= 0 && plannedAfterElapsedNanos >= 0 && capturedAt != null,
          "barrier generation, source elapsed time and capture UTC are required");
    }
  }

  /** Exact version-two JSON envelope before decoding its normalized controlSettings. */
  private record Wire(int schemaVersion, String loadSessionId, String sourceInstanceId, long snapshotSequence,
      Instant generatedAt, long sourceElapsedNanos, String controlHash, JsonNode controlSettings,
      Aggregates slo, List<Epoch> epochs, Rates rates, Pending pending, Barrier barrier,
      Aggregates postBarrierSlo, List<Epoch> postBarrierEpochs, Map<String, Double> producerDiagnostics,
      List<String> qualityFlags) { }

  /**
   * Parse JSON with duplicate/trailing-token checks before tree conversion loses that information.
   * @param json the raw source response
   * @return validated source observations
   */
  public static CoordinatedObservation parse(String json) {
    return parse(CoordinatedJson.parse(json));
  }

  /**
   * Decode normalized source observations and verify the payload's declared hash.
   * @param json the complete version-two snapshot
   * @return immutable observations with validated settings
   */
  public static CoordinatedObservation parse(JsonNode json) {
    CoordinatedJson.object(json, "snapshot");
    for (String name : new String[] {"loadSessionId", "sourceInstanceId", "controlHash"}) {
      CoordinatedJson.text(CoordinatedJson.child(json, name), name);
    }
    JsonNode flags = CoordinatedJson.child(json, "qualityFlags");
    require(flags.isArray(), "qualityFlags must be an array");
    flags.forEach(value -> CoordinatedJson.text(value, "qualityFlags item"));
    JsonNode settingsNode = CoordinatedJson.child(json, "controlSettings");
    CoordinatedSettings settings = CoordinatedSettings.parse(settingsNode);
    String computed = CoordinatedJson.controlHash(settingsNode);
    if (!computed.equals(json.get("controlHash").textValue())) {
      throw new IntegrityException("controlHash does not match the normalized payload");
    }
    if (json.hasNonNull("barrier")) {
      parseBarrier(json.get("barrier"));
    }
    Wire wire = CoordinatedJson.decode(json, Wire.class);
    return new CoordinatedObservation(wire.schemaVersion(), wire.loadSessionId(), wire.sourceInstanceId(),
        wire.snapshotSequence(), wire.generatedAt(), wire.sourceElapsedNanos(), wire.controlHash(), settings,
        wire.slo(), wire.epochs(), wire.rates(), wire.pending(), wire.barrier(), wire.postBarrierSlo(),
        wire.postBarrierEpochs(), wire.producerDiagnostics(), wire.qualityFlags());
  }

  /**
   * Decode the raw capture response without allowing duplicate keys or trailing documents.
   * @param json the barrier response
   * @return a validated source-local boundary
   */
  public static Barrier parseBarrier(String json) {
    return parseBarrier(CoordinatedJson.parse(json));
  }

  /**
   * Decode a barrier response; execution/session matching is checked by its owner.
   * @param json the barrier response object
   * @return a validated boundary
   */
  public static Barrier parseBarrier(JsonNode json) {
    CoordinatedJson.object(json, "barrier");
    CoordinatedJson.text(CoordinatedJson.child(json, "loadSessionId"), "loadSessionId");
    CoordinatedJson.text(CoordinatedJson.child(json, "sourceInstanceId"), "sourceInstanceId");
    return CoordinatedJson.decode(json, Barrier.class);
  }

  /** Successful-completion latency and all-completion error counters. */
  public record Aggregates(
      long completed,
      long successful,
      long errors,
      Double p50Ms,
      Double p95Ms,
      Double p99Ms,
      Double meanSuccessfulMs,
      Map<String, Long> errorsByType) {
    public Aggregates {
      require(completed >= 0 && successful >= 0 && successful <= completed
          && errors == completed - successful,
          "successful + errors must equal non-negative completed");
      require(finiteNonNegative(p50Ms) && finiteNonNegative(p95Ms) && finiteNonNegative(p99Ms)
          && finiteNonNegative(meanSuccessfulMs), "latencies must be finite and non-negative or null");
      require(successful != 0 || (p50Ms == null && p95Ms == null && p99Ms == null && meanSuccessfulMs == null),
          "latencies must be null without successful completions");
      require(ordered(p50Ms, p95Ms) && ordered(p95Ms, p99Ms) && ordered(p50Ms, p99Ms),
          "percentiles must be ordered");
      errorsByType = errorsByType == null ? Map.of() : Map.copyOf(errorsByType);
      long classified = 0;
      for (var entry : errorsByType.entrySet()) {
        require(nonBlank(entry.getKey()) && entry.getValue() != null && entry.getValue() >= 0,
            "errorsByType must contain named non-negative counts");
        require(entry.getValue() <= errors - classified, "errorsByType must not exceed errors");
        classified += entry.getValue();
      }
    }
  }

  /** Closed non-overlapping source observation interval. */
  public record Epoch(
      long sequence,
      long startElapsedNanos,
      long endElapsedNanos,
      Aggregates aggregates,
      long newlyOverdue) {
    public Epoch {
      require(sequence >= 0 && startElapsedNanos >= 0 && endElapsedNanos > startElapsedNanos,
          "epoch must have a non-negative sequence and ordered elapsed boundaries");
      require(aggregates != null && newlyOverdue >= 0, "epoch aggregates and non-negative newlyOverdue are required");
    }
  }

  /** Cumulative counters and observed rates; absent samples are not healthy zeros. */
  public record Rates(
      long planned,
      long actuallySubmitted,
      long completed,
      long successful,
      double offeredRps,
      double submittedRps,
      double completedRps,
      double successfulRps) {
    public Rates {
      require(planned >= actuallySubmitted && actuallySubmitted >= completed
          && completed >= successful && successful >= 0,
          "counters must satisfy planned >= actuallySubmitted >= completed >= successful >= 0");
      require(finiteNonNegative(offeredRps) && finiteNonNegative(submittedRps)
          && finiteNonNegative(completedRps) && finiteNonNegative(successfulRps),
          "rates must be finite and non-negative");
    }
  }

  /** Active request count and oldest source-local age. */
  public record Pending(long count, Long oldestAgeNanos) {
    public Pending {
      require(count >= 0, "pending count must be non-negative");
      require(count == 0 ? oldestAgeNanos == null : oldestAgeNanos != null && oldestAgeNanos >= 0,
          "pending oldestAgeNanos must be null only when count is zero");
    }
  }

  private static List<Epoch> epochTail(List<Epoch> tail, long sourceElapsedNanos, String name) {
    require(tail != null, name + " must not be null");
    List<Epoch> copy = List.copyOf(tail);
    long previousSequence = -1;
    long previousEnd = 0;
    for (Epoch epoch : copy) {
      require(epoch.sequence() > previousSequence && epoch.startElapsedNanos() >= previousEnd
          && epoch.endElapsedNanos() <= sourceElapsedNanos,
          name + " must have increasing sequences and non-overlapping source intervals");
      previousSequence = epoch.sequence();
      previousEnd = epoch.endElapsedNanos();
    }
    return copy;
  }

  private static boolean nonBlank(String value) {
    return value != null && !value.isBlank();
  }

  private static boolean finiteNonNegative(Double value) {
    return value == null || Double.isFinite(value) && value >= 0;
  }

  private static boolean ordered(Double left, Double right) {
    return left == null || right == null || left <= right;
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }

  /** A declared settings hash contradicts its payload; this execution must not adopt it. */
  public static final class IntegrityException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    private IntegrityException(String message) {
      super(message);
    }
  }
}
