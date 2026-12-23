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

import java.util.List;
import java.util.Map;
import java.util.Objects;


/** Detached policy inputs and results; no type in this model owns an external client. */
public final class CoordinatedPolicyModel {
  private CoordinatedPolicyModel() { }

  public enum Phase {
    OBSERVING, STARTUP, TRACKING, BACKING_OFF, EVALUATING_ACTION, CONSTRAINT_CONFLICT,
    METRICS_STALE, CONTROL_ERROR, STOPPING, STOPPED
  }

  public enum AdmissionState { WITHIN_LIMIT, DRAINING_TO_LIMIT }

  public enum ActionStatus { REQUESTED, APPLYING, CONFIRMED, PARTIAL, FAILED, SUPERSEDED }

  public enum Coordinate { NONE, RATE, CONCURRENCY, FALLBACK, STOP }

  public enum ProbeOutcome { RUNNING, USEFUL, NO_GAIN, DEGRADED, INCOMPARABLE, SUPERSEDED }

  /** Positive configured limits; rate is per participating broker, not total cluster traffic. */
  public record Limits(long rateBytesPerSecond, int concurrency) {
    public Limits {
      require(rateBytesPerSecond > 0 && concurrency > 0, "limits must be positive");
    }
  }

  /** Borrowed execution safety facts, evaluated before ordinary rate decisions. */
  public record Safety(boolean stopRequested, boolean ownershipValid, boolean minIsrStop, Integer admissionCeiling) {
    public Safety {
      require(admissionCeiling == null || admissionCeiling > 0, "admission ceiling must be positive or unknown");
    }
  }

  /** A confirmed profile and source-local observations are separate inputs. */
  public record Input(long nowNanos, CoordinatedSettings settings,
                      RecoveryObservationProvider.CachedObservation observation,
                      AsyncRecoveryProgressSampler.ProgressSnapshot progress,
                      RecoveryResourceSampler.ResourceEvidence resources, Limits applied, int active, int pending,
                      Safety safety, boolean actionInFlight, Action lastAction,
                      CoordinatedObservation.Barrier observationBarrier) {
    public Input {
      Objects.requireNonNull(settings);
      Objects.requireNonNull(safety);
      require(active >= 0 && pending >= 0, "movement counts must be non-negative");
    }
  }

  /** Source-local consumption frontier; a repeated HTTP response cannot advance it. */
  public record SourceCursor(String sessionId, String sourceInstanceId, long sourceGeneration,
                             long snapshotSequence, long epochSequence, long epochEndNanos) { }

  /** Confirmation times belong to the coordinator; barrier times belong to the source. */
  public record ActionMemory(long generation, CoordinatedObservation.Barrier barrier, boolean adjusted,
                             Long lastConfirmedNanos, Long lastIncreaseNanos, Long lastConcurrencyNanos) { }

  /** Reserved measured-progress history; estimated bytes never become a measured zero. */
  public record ProgressMemory(Long sampledNanos, Long lowSinceNanos, String taskGroupId,
                               List<ProgressPoint> history, boolean measured) {
    public ProgressMemory {
      history = List.copyOf(history);
    }

    /** Preserve the initial unknown-progress constructor. */
    public ProgressMemory(Long sampledNanos, Long lowSinceNanos, String taskGroupId) {
      this(sampledNanos, lowSinceNanos, taskGroupId, List.of(), false);
    }
  }

  /** A distinct local monotonic measurement, retained only while compatible and measured. */
  public record ProgressPoint(long sampledNanos, double netBytesPerSecond, String taskGroupId, Limits applied) { }

  /** Baseline is frozen on proposal; startedNanos becomes confirmation time once appliedGeneration is known. */
  public record Probe(int previousC, int targetC, long startedNanos, double baselineMedian, double baselineOfferedRps,
                      String taskGroupId, ProbeOutcome outcome, Long appliedGeneration, long sourceGeneration) { }

  /** Last rate increase's optional measured-effect evidence, never an assumed zero gain. */
  public record RateEffect(long targetRate, double baselineMedian, double baselineOfferedRps, String taskGroupId,
                           Long confirmedNanos, long sourceGeneration, boolean evaluated, Boolean useful) { }

  /** A rejected increase cannot be retried under the same measured load and remaining task group. */
  public record ProbeBlock(int previousC, int targetC, String taskGroupId, double offeredRps, Long changedAfterEpoch) { }

  /** Per-resource capacity identity and sample frontier prevent repeated GETs from manufacturing saturation. */
  public record ResourceCursor(long sequence, long receivedNanos, String capacitySource, int saturationStreak) { }

  /** Optional diagnostics have independent continuity, never client SLO freshness. */
  public record ResourceMemory(long sourceGeneration, Map<String, ResourceCursor> cursors) {
    public ResourceMemory {
      cursors = Map.copyOf(cursors);
    }
  }

  /** Immutable continuation, including the EWMA warm-up and independently consumed source epochs. */
  public record State(Phase phase, AdmissionState admissionState, boolean startupExited, int healthyEpochs,
                      int trendEpochs, Double shortEwma, Double longEwma, Long ewmaEndNanos,
                      SourceCursor source, ActionMemory action, ProgressMemory progress,
                      Probe probe, RateEffect rateEffect, ProbeBlock probeBlock, ResourceMemory resources,
                      Long startedNanos, boolean recovering) {
    public State {
      Objects.requireNonNull(phase);
      Objects.requireNonNull(admissionState);
      Objects.requireNonNull(source);
      Objects.requireNonNull(action);
      Objects.requireNonNull(progress);
      Objects.requireNonNull(resources);
    }

    /** Preserve the rate-only continuation constructor while the additional histories are initially unknown. */
    public State(Phase phase, AdmissionState admissionState, boolean startupExited, int healthyEpochs,
                 int trendEpochs, Double shortEwma, Double longEwma, Long ewmaEndNanos,
                 SourceCursor source, ActionMemory action, ProgressMemory progress) {
      this(phase, admissionState, startupExited, healthyEpochs, trendEpochs, shortEwma, longEwma, ewmaEndNanos,
          source, action, progress, null, null, null, new ResourceMemory(-1, Map.of()), null, false);
    }

    /** @return a new execution without invented observations or confirmation timestamps */
    public static State initial() {
      return new State(Phase.OBSERVING, AdmissionState.WITHIN_LIMIT, false, 0, 0, null, null, null,
          new SourceCursor(null, null, -1, -1, -1, -1), new ActionMemory(-1, null, false, null, null, null),
          new ProgressMemory(null, null, null));
    }
  }

  /** Policy proposal only; the coordinator creates and applies the corresponding action. */
  public record Decision(Coordinate coordinate, Limits target, String reason, Phase phase, List<String> qualityFlags,
                         long evidenceSequence, long actionGeneration, long sourceGeneration) {
    public Decision {
      Objects.requireNonNull(coordinate);
      Objects.requireNonNull(target);
      Objects.requireNonNull(phase);
      require(reason != null && !reason.isBlank(), "decision reason is required");
      qualityFlags = List.copyOf(qualityFlags);
    }
  }

  /** One pure state transition, with no configuration mutation. */
  public record Transition(State state, Decision decision) { }

  /** Signed measured progress uses execution-local elapsed time, not source or UTC subtraction. */
  public record Progress(Long remainingBytes, Double netBytesPerSecond, boolean measured,
                         long sampledElapsedNanos, String taskGroupId) { }

  /** A state/effect event is not a control write and has its own immutable journal identity. */
  public record Effect(long eventSequence, Coordinate coordinate, Long actionGeneration, String outcome,
                       long observedElapsedNanos, Double baselineMedian, String taskGroupId) {
    public Effect {
      require(eventSequence >= 0 && observedElapsedNanos >= 0, "effect sequence/time must be non-negative");
      require(coordinate != null && outcome != null && !outcome.isBlank(), "effect coordinate/outcome are required");
      require(actionGeneration == null || actionGeneration >= 0, "effect generation must be known or non-negative");
      require(baselineMedian == null || Double.isFinite(baselineMedian), "effect baseline must be finite or unknown");
      require(taskGroupId == null || !taskGroupId.isBlank(), "effect task group must be non-blank or unknown");
    }
  }

  /** Per-execution Admin API attempts, not wire requests or independently verified application. */
  public record ConfigWrites(long invocationAttempts, long resourceOperations, long configOperations,
                             long synchronousFailures, long asyncCompletedBatches, long asyncFailedBatches) {
    public ConfigWrites {
      require(invocationAttempts >= 0 && resourceOperations >= invocationAttempts && configOperations >= resourceOperations,
          "config write operation counts must cover nonempty invocations");
      require(invocationAttempts != 0 || resourceOperations == 0 && configOperations == 0,
          "zero config write attempts cannot contain resource operations");
      require(synchronousFailures >= 0 && asyncCompletedBatches >= 0 && asyncFailedBatches >= 0
          && synchronousFailures <= invocationAttempts && asyncCompletedBatches <= invocationAttempts - synchronousFailures
          && asyncFailedBatches <= invocationAttempts - synchronousFailures - asyncCompletedBatches,
          "config write outcomes must not exceed invocation attempts");
    }
  }

  /** Additive wire status: confirmed actions remain immutable while barriers/effects advance separately. */
  public record Status(int schemaVersion, String executionId, Phase phase, AdmissionState admissionState,
                       Limits requested, Limits applied, int activeMovements, int pendingMovements,
                       Action lastAction, Progress progress, List<String> qualityFlags, List<String> warnings,
                       CoordinatedObservation.Barrier observationBarrier, String lastDecisionReason, List<Effect> effects,
                       ConfigWrites configWrites) {
    public Status(int schemaVersion, String executionId, Phase phase, AdmissionState admissionState,
                  Limits requested, Limits applied, int activeMovements, int pendingMovements,
                  Action lastAction, Progress progress, List<String> qualityFlags, List<String> warnings,
                  CoordinatedObservation.Barrier observationBarrier, String lastDecisionReason, List<Effect> effects) {
      this(schemaVersion, executionId, phase, admissionState, requested, applied, activeMovements, pendingMovements,
          lastAction, progress, qualityFlags, warnings, observationBarrier, lastDecisionReason, effects, null);
    }

    public Status {
      require(schemaVersion == 2 && executionId != null && !executionId.isBlank(), "V2 status execution identity is required");
      require(phase != null && admissionState != null && requested != null, "status phase/admission/requested profile are required");
      require(activeMovements >= 0 && pendingMovements >= 0, "movement counts must be non-negative");
      require(lastAction == null || executionId.equals(lastAction.executionId()), "status action must belong to its execution");
      require(lastAction == null || lastAction.status() != ActionStatus.PARTIAL
          || lastAction.coordinate() != Coordinate.RATE && lastAction.coordinate() != Coordinate.FALLBACK || applied == null,
          "a partial rate profile cannot publish unified applied limits");
      qualityFlags = List.copyOf(qualityFlags);
      warnings = List.copyOf(warnings);
      effects = effects == null ? List.of() : List.copyOf(effects);
      require(effects.size() <= 64, "effect tail is bounded to 64 entries");
      long previous = -1;
      for (Effect effect : effects) {
        require(effect.eventSequence() > previous, "effect sequences must increase strictly");
        previous = effect.eventSequence();
      }
    }
  }

  /** Local mirror of the action journal contract; absent event times remain null. */
  public record Action(String executionId, long decisionNumber, long actionGeneration, Coordinate coordinate,
                       Limits before, Limits target, String reason, ActionStatus status, long decidedElapsedNanos,
                       Long applyStartedElapsedNanos, Long confirmedElapsedNanos, CoordinatedObservation.Barrier barrier,
                       Map<Integer, String> brokerStatuses) {
    public Action {
      require(executionId != null && !executionId.isBlank() && reason != null && !reason.isBlank(),
          "action execution identity and reason are required");
      require(decisionNumber >= 0 && actionGeneration >= 0 && decidedElapsedNanos >= 0,
          "action counters and decision time must be non-negative");
      Objects.requireNonNull(coordinate);
      Objects.requireNonNull(target);
      Objects.requireNonNull(status);
      require(applyStartedElapsedNanos == null || applyStartedElapsedNanos >= decidedElapsedNanos,
          "apply must not precede decision");
      require(confirmedElapsedNanos == null || applyStartedElapsedNanos != null && confirmedElapsedNanos >= applyStartedElapsedNanos,
          "confirmation requires an ordered apply time");
      require(status != ActionStatus.CONFIRMED || confirmedElapsedNanos != null, "confirmed action needs confirmation time");
      require(barrier == null || barrier.actionGeneration() == actionGeneration, "action barrier generation must match");
      brokerStatuses = Map.copyOf(brokerStatuses);
      brokerStatuses.forEach((broker, value) -> require(broker >= 0 && value != null && !value.isBlank(),
          "broker status must contain a valid ID and description"));
    }
  }

  private static void require(boolean condition, String message) {
    if (!condition) {
      throw new IllegalArgumentException(message);
    }
  }
}
