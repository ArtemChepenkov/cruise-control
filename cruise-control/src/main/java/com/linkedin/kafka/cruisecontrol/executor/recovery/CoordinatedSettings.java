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
import java.net.URI;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Explicit version-two controls; rates are bytes/second and concurrency counts movement tasks. */
public record CoordinatedSettings(
    Slo slo,
    Mode mode,
    Throttle throttle,
    Concurrency concurrency,
    Observation observation,
    Reaction reaction,
    Progress progress) {
  private static final String ROOT = "recovery.control.";

  public enum Mode { COORDINATED, COORDINATED_RATE_ONLY, FIXED, STOCK, LEGACY_AIMD }

  /** Explicit opt-in; boolean-only requests continue to select the legacy path. */
  public record CoordinatedExecutionRequest(Mode mode, String loadSessionId, String controlHash) {
    public CoordinatedExecutionRequest {
      require(mode == Mode.COORDINATED || mode == Mode.COORDINATED_RATE_ONLY || mode == Mode.FIXED,
          "explicit V2 mode must be coordinated or fixed");
      require(loadSessionId != null && !loadSessionId.isBlank(), "load session is required");
      require(controlHash != null && controlHash.matches("[0-9a-f]{64}"), "control hash must be lowercase SHA-256");
    }

    /**
     * Fetch and pin settings before execution; no Kafka writes or runtime cache freshness are implied.
     * @param observations the V2 source endpoint
     * @param barriers the corresponding source-local barrier endpoint
     * @param timeout the complete HTTP/preflight deadline
     * @param hardMax the immutable cluster movement cap
     * @return immutable settings/source evidence for the execution request
     */
    public PreparedCoordinatedRequest prepare(URI observations, URI barriers, Duration timeout, int hardMax) {
      long nanos = positiveDuration(timeout, "preflight timeout");
      try (var provider = new AsyncRecoveryObservationProvider(observations, barriers, loadSessionId, controlHash,
          Duration.ofSeconds(2), timeout, System::nanoTime)) {
        provider.pollOnce().get(nanos, TimeUnit.NANOSECONDS);
        var cached = provider.latest();
        require(cached.value() != null && !cached.controlError(),
            "metrics schemaVersion 2 preflight failed: " + cached.problem());
        cached.value().settings().validate(hardMax);
        return new PreparedCoordinatedRequest(this, cached.value());
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new IllegalArgumentException("metrics schemaVersion 2 preflight interrupted", interrupted);
      } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException unavailable) {
        throw new IllegalArgumentException("metrics schemaVersion 2 preflight failed", unavailable);
      }
    }
  }

  /** A prepared payload pins configuration only; the coordinator uses its own live observation provider. */
  public record PreparedCoordinatedRequest(CoordinatedExecutionRequest request, CoordinatedObservation observation) {
    public PreparedCoordinatedRequest {
      Objects.requireNonNull(request);
      Objects.requireNonNull(observation);
      require(request.loadSessionId().equals(observation.loadSessionId()) && request.controlHash().equals(observation.controlHash()),
          "prepared source session/hash must match the explicit request");
      require(request.mode() == observation.settings().mode(), "prepared control mode must match the explicit request");
    }
  }

  /** Replication rate limits and steps, in bytes per second. */
  public record Throttle(long initialBytesPerSecond, long minBytesPerSecond,
      long maxBytesPerSecond, long fallbackBytesPerSecond, long additiveStepBytesPerSecond,
      double startupMultiplier, double decreaseFactor,
      long maxIncreaseStepBytesPerSecond, long maxDecreaseStepBytesPerSecond) { }

  /** Admission bounds and probe timing for inter-broker movement tasks. */
  public record Concurrency(int initial, int min, int max, int step, Duration period,
      Duration probeWindow, int minProgressSamples, double minGainRatio,
      double maxOfferedRpsChangeRatio, double saturationRatio, int saturationSamples) { }

  /** Source intervals, sample adequacy and retention limits. */
  public record Observation(Duration fastPeriod, Duration epoch, Duration sloWindow,
      long minSuccessfulSamples, long minEpochSamples, Duration maxSnapshotAge,
      int maxRetainedEpochs, int maxRetainedBarriers) { }

  /** Healthy margins, early-signal thresholds and settling intervals. */
  public record Reaction(double healthyRatio, int healthyEpochs, Duration shortEwma,
      Duration longEwma, double trendRatio, int trendEpochs, int earlyErrorCount,
      int minErrorEpochCompletions, int newlyOverdueCount, Duration settleTime,
      Duration minIncreaseInterval, boolean startupEnabled, boolean earlySignalsEnabled) { }

  /** Measured backlog progress thresholds, not guaranteed throughput. */
  public record Progress(long minBytesPerSecond, Duration stalledFor) { }

  /** User-quality limits and optional experiment-evaluation budgets. */
  public record Slo(double produceP99Ms, double maxErrorRate, Duration maxViolationTime,
      double maxViolationAreaMsSeconds) { }

  /** Normalized wire fields inside recovery.control. */
  private record Control(Mode mode, Throttle throttle, Concurrency concurrency, Observation observation,
      Reaction reaction, Progress progress) { }

  /**
   * Parse fully normalized source settings without importing platform classes or filling defaults.
   * @param controlSettings the source's slo/recovery settings object
   * @return validated local settings
   */
  public static CoordinatedSettings parse(JsonNode controlSettings) {
    JsonNode settings = CoordinatedJson.object(controlSettings, "controlSettings");
    Slo slo = CoordinatedJson.decode(CoordinatedJson.child(settings, "slo"), Slo.class);
    JsonNode control = CoordinatedJson.child(CoordinatedJson.child(settings, "recovery"), "control");
    CoordinatedJson.text(CoordinatedJson.child(control, "mode"), "mode");
    Control parsed = CoordinatedJson.decode(control, Control.class);
    CoordinatedSettings result = new CoordinatedSettings(slo, parsed.mode(), parsed.throttle(), parsed.concurrency(),
        parsed.observation(), parsed.reaction(), parsed.progress());
    result.validate(Integer.MAX_VALUE);
    return result;
  }

  /**
   * Validate settings against the operation's hard global cap.
   * @param hardMax the maximum permitted cluster movement count
   */
  public void validate(int hardMax) {
    require(slo != null, "slo is required");
    require(Double.isFinite(slo.produceP99Ms()) && slo.produceP99Ms() > 0, "slo.produceP99Ms must be finite and positive");
    require(Double.isFinite(slo.maxErrorRate()) && slo.maxErrorRate() >= 0 && slo.maxErrorRate() <= 1,
        "slo.maxErrorRate must be finite and between zero and one");
    positiveDuration(slo.maxViolationTime(), "slo.maxViolationTime");
    require(Double.isFinite(slo.maxViolationAreaMsSeconds()) && slo.maxViolationAreaMsSeconds() >= 0,
        "slo.maxViolationAreaMsSeconds must be finite and non-negative");
    require(mode != null, ROOT + "mode is required");
    require(throttle != null, ROOT + "throttle is required");
    require(concurrency != null, ROOT + "concurrency is required");
    require(observation != null, ROOT + "observation is required");
    require(reaction != null, ROOT + "reaction is required");
    require(progress != null, ROOT + "progress is required");
    validateThrottle();
    validateConcurrency(hardMax);
    validateObservation();
    validateReaction();
    positive(progress.minBytesPerSecond(), ROOT + "progress.minBytesPerSecond");
    positiveDuration(progress.stalledFor(), ROOT + "progress.stalledFor");
  }

  private void validateThrottle() {
    String path = ROOT + "throttle.";
    positive(throttle.minBytesPerSecond(), path + "minBytesPerSecond");
    require(throttle.maxBytesPerSecond() >= throttle.minBytesPerSecond(),
        path + "maxBytesPerSecond must be at least minBytesPerSecond");
    require(inRateBounds(throttle.initialBytesPerSecond()),
        path + "initialBytesPerSecond must be between minBytesPerSecond and maxBytesPerSecond");
    require(inRateBounds(throttle.fallbackBytesPerSecond()),
        path + "fallbackBytesPerSecond must be between minBytesPerSecond and maxBytesPerSecond");
    positive(throttle.additiveStepBytesPerSecond(), path + "additiveStepBytesPerSecond");
    positive(throttle.maxIncreaseStepBytesPerSecond(), path + "maxIncreaseStepBytesPerSecond");
    positive(throttle.maxDecreaseStepBytesPerSecond(), path + "maxDecreaseStepBytesPerSecond");
    require(Double.isFinite(throttle.startupMultiplier()) && throttle.startupMultiplier() > 1,
        path + "startupMultiplier must be finite and greater than 1");
    require(Double.isFinite(throttle.decreaseFactor())
        && throttle.decreaseFactor() > 0 && throttle.decreaseFactor() < 1,
        path + "decreaseFactor must be finite and between 0 and 1");
  }

  private void validateConcurrency(int hardMax) {
    String path = ROOT + "concurrency.";
    positive(hardMax, path + "hardMax");
    positive(concurrency.min(), path + "min");
    require(concurrency.max() >= concurrency.min() && concurrency.max() <= hardMax,
        path + "max must be between min and the hard cluster limit");
    require(concurrency.initial() >= concurrency.min() && concurrency.initial() <= concurrency.max(),
        path + "initial must be between min and max");
    require(concurrency.step() == 1, path + "step must equal 1 for coordinated-v2");
    positiveDuration(concurrency.period(), path + "period");
    positiveDuration(concurrency.probeWindow(), path + "probeWindow");
    require(concurrency.minProgressSamples() >= 3, path + "minProgressSamples must be at least 3");
    positiveFinite(concurrency.minGainRatio(), path + "minGainRatio");
    positiveFinite(concurrency.maxOfferedRpsChangeRatio(), path + "maxOfferedRpsChangeRatio");
    unitRatio(concurrency.saturationRatio(), path + "saturationRatio");
    positive(concurrency.saturationSamples(), path + "saturationSamples");
    if (mode == Mode.COORDINATED_RATE_ONLY) {
      require(concurrency.min() == concurrency.initial() && concurrency.max() == concurrency.initial(),
          path + "min and max must equal initial for COORDINATED_RATE_ONLY");
    }
  }

  private void validateObservation() {
    String path = ROOT + "observation.";
    positiveDuration(observation.fastPeriod(), path + "fastPeriod");
    long epochNanos = positiveDuration(observation.epoch(), path + "epoch");
    long windowNanos = positiveDuration(observation.sloWindow(), path + "sloWindow");
    positiveDuration(observation.maxSnapshotAge(), path + "maxSnapshotAge");
    positive(observation.minSuccessfulSamples(), path + "minSuccessfulSamples");
    positive(observation.minEpochSamples(), path + "minEpochSamples");
    long minimumEpochs = (windowNanos - 1) / epochNanos + 1;
    require(observation.maxRetainedEpochs() > 0 && observation.maxRetainedEpochs() >= minimumEpochs,
        path + "maxRetainedEpochs must retain the full sloWindow");
    positive(observation.maxRetainedBarriers(), path + "maxRetainedBarriers");
  }

  private void validateReaction() {
    String path = ROOT + "reaction.";
    unitRatio(reaction.healthyRatio(), path + "healthyRatio");
    positive(reaction.healthyEpochs(), path + "healthyEpochs");
    positiveDuration(reaction.shortEwma(), path + "shortEwma");
    positiveDuration(reaction.longEwma(), path + "longEwma");
    require(reaction.shortEwma().compareTo(reaction.longEwma()) < 0,
        path + "shortEwma must be less than longEwma");
    require(Double.isFinite(reaction.trendRatio()) && reaction.trendRatio() > 1,
        path + "trendRatio must be finite and greater than 1");
    positive(reaction.trendEpochs(), path + "trendEpochs");
    positive(reaction.earlyErrorCount(), path + "earlyErrorCount");
    positive(reaction.minErrorEpochCompletions(), path + "minErrorEpochCompletions");
    positive(reaction.newlyOverdueCount(), path + "newlyOverdueCount");
    positiveDuration(reaction.settleTime(), path + "settleTime");
    positiveDuration(reaction.minIncreaseInterval(), path + "minIncreaseInterval");
  }

  private boolean inRateBounds(long value) {
    return value >= throttle.minBytesPerSecond() && value <= throttle.maxBytesPerSecond();
  }

  static long positiveDuration(Duration value, String path) {
    if (value == null || value.isZero() || value.isNegative()) {
      throw new IllegalArgumentException(path + " must be positive");
    }
    try {
      return value.toNanos();
    } catch (ArithmeticException exception) {
      throw new IllegalArgumentException(path + " must fit in monotonic nanoseconds", exception);
    }
  }

  private static void positive(long value, String path) {
    require(value > 0, path + " must be positive");
  }

  private static void positiveFinite(double value, String path) {
    require(Double.isFinite(value) && value > 0, path + " must be finite and positive");
  }

  private static void unitRatio(double value, String path) {
    require(Double.isFinite(value) && value > 0 && value <= 1,
        path + " must be finite and between 0 and 1");
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
