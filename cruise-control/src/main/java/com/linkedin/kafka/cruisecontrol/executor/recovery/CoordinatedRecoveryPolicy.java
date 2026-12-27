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

import java.util.ArrayList;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Action;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ActionMemory;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ActionStatus;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.AdmissionState;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Decision;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Input;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Limits;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Phase;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.SourceCursor;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.State;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Transition;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Probe;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ProbeBlock;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ProbeOutcome;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ProgressMemory;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ProgressPoint;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.RateEffect;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ResourceCursor;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ResourceMemory;


/** Pure rate policy: external application, timers and barrier capture belong to the coordinator. */
public final class CoordinatedRecoveryPolicy {
  /**
   * Evaluate one immutable input without querying Kafka, HTTP or the system clock.
   * @param input detached observations and confirmed execution facts
   * @param state the continuation returned by the previous evaluation
   * @return the next continuation and at most one proposed action
   */
  public Transition evaluate(Input input, State state) {
    Objects.requireNonNull(input);
    Objects.requireNonNull(state);
    Draft next = new Draft(input, state);
    if (input.safety().stopRequested() || input.safety().minIsrStop()) {
      return next.result(state.phase() == Phase.STOPPING || state.phase() == Phase.STOPPED ? Coordinate.NONE : Coordinate.STOP,
          next.limits(), "SAFETY_STOP", Phase.STOPPING);
    }
    if (state.phase() == Phase.STOPPING || state.phase() == Phase.STOPPED) {
      return next.hold("STOPPING", state.phase());
    }
    if (input.settings().mode() != CoordinatedSettings.Mode.COORDINATED
        && input.settings().mode() != CoordinatedSettings.Mode.COORDINATED_RATE_ONLY
        && input.settings().mode() != CoordinatedSettings.Mode.FIXED) {
      return next.hold("NON_COORDINATED_MODE", Phase.OBSERVING);
    }
    if (state.phase() == Phase.CONTROL_ERROR || !input.safety().ownershipValid() || input.applied() == null
        || input.observation() != null && input.observation().controlError()) {
      return next.hold("CONTROL_INTEGRITY_LOST", Phase.CONTROL_ERROR);
    }
    Action action = input.lastAction();
    if (action != null && (action.status() == ActionStatus.PARTIAL || action.status() == ActionStatus.FAILED)) {
      next._flags.add("ACTION_PARTIALLY_APPLIED");
      return next.hold("ACTION_NOT_CONFIRMED", Phase.CONTROL_ERROR);
    }
    if (input.settings().mode() == CoordinatedSettings.Mode.FIXED) {
      if (input.observation() != null && input.observation().value() != null
          && !input.settings().equals(input.observation().value().settings())) {
        return next.hold("CONTROL_SETTINGS_CHANGED", Phase.CONTROL_ERROR);
      }
      if (input.safety().admissionCeiling() != null && input.applied().concurrency() > input.safety().admissionCeiling()) {
        return next.result(Coordinate.STOP, next.limits(), "FIXED_SAFETY_ADMISSION_STOP", Phase.STOPPING);
      }
      return input.actionInFlight() ? next.hold("ACTION_IN_FLIGHT", Phase.EVALUATING_ACTION)
          : next.hold("FIXED_LIMITS", Phase.TRACKING);
    }
    next.independentEvidence();
    if (input.safety().admissionCeiling() != null && input.applied().concurrency() > input.safety().admissionCeiling()) {
      next.invalidateProbe(ProbeOutcome.SUPERSEDED);
      next._startupExited = true;
      return input.actionInFlight() ? next.hold("ACTION_IN_FLIGHT", Phase.EVALUATING_ACTION)
          : next.result(Coordinate.CONCURRENCY, new Limits(input.applied().rateBytesPerSecond(), input.safety().admissionCeiling()),
              "SAFETY_ADMISSION_CEILING", Phase.BACKING_OFF);
    }
    boolean noObservation = input.observation() == null || input.observation().value() == null;
    if (noObservation && input.nowNanos() - next._startedNanos <= input.settings().observation().maxSnapshotAge().toNanos()) {
      next._healthy = 0;
      next._trend = 0;
      return next.hold("AWAITING_OBSERVATIONS", Phase.OBSERVING);
    }
    if (input.observation() == null || !input.observation().fresh(input.nowNanos(), input.settings().observation().maxSnapshotAge())) {
      next._flags.add("METRICS_STALE");
      next._healthy = 0;
      next._trend = 0;
      next._startupExited = true;
      next._recovering = true;
      next.invalidateProbe(ProbeOutcome.SUPERSEDED);
      next._rateEffect = null;
      Limits fallback = new Limits(input.settings().throttle().fallbackBytesPerSecond(), next.minConcurrency());
      return !input.actionInFlight() && !fallback.equals(input.applied())
          ? next.result(Coordinate.FALLBACK, fallback, "METRICS_STALE", Phase.METRICS_STALE)
          : next.hold("METRICS_STALE", Phase.METRICS_STALE);
    }

    CoordinatedObservation observation = input.observation().value();
    if (!input.settings().equals(observation.settings())) {
      return next.hold("CONTROL_SETTINGS_CHANGED", Phase.CONTROL_ERROR);
    }
    next._flags.addAll(observation.qualityFlags());
    next.confirm(action, observation);
    boolean reset = next.sourceChanged(observation);
    boolean newSnapshot = reset || observation.snapshotSequence() > next._source.snapshotSequence();
    boolean cohortRequired = next._action.adjusted();
    boolean confirmedProfile = next._action.generation() >= 0;
    boolean cohortMatches = barrierMatches(next._action.barrier(), observation.barrier())
        && barrierBelongs(next._action.barrier(), observation);
    List<CoordinatedObservation.Epoch> epochs = confirmedProfile
        ? cohortMatches ? observation.postBarrierEpochs() : List.of() : observation.epochs();
    if (reset) {
      next.resetSource(observation, epochs);
    }
    next.rearmProbe(observation);
    boolean trustworthy = observation.qualityFlags().stream().noneMatch(flag ->
        "OBSERVATION_BUFFER_OVERFLOW".equals(flag) || "EPOCH_HISTORY_GAP".equals(flag) || "LATE_OBSERVATIONS".equals(flag));
    String early = newSnapshot ? next.consume(observation, epochs, trustworthy) : null;
    boolean newEpoch = next._newEpoch;
    boolean settled = elapsed(input.nowNanos(), next._action.lastConfirmedNanos(), input.settings().reaction().settleTime().toNanos());
    CoordinatedObservation.Aggregates protectionWindow = cohortRequired
        ? cohortMatches ? observation.postBarrierSlo() : null : observation.slo();
    boolean rollingTrustworthy = !observation.qualityFlags().contains("OBSERVATION_BUFFER_OVERFLOW");
    String violation = newSnapshot && (!cohortRequired || newEpoch && settled) && rollingTrustworthy
        ? violation(protectionWindow, input.settings()) : null;
    String protection = violation == null ? early : violation;
    if (protection != null) {
      next._startupExited = true;
      next._healthy = 0;
      next.invalidateProbe(ProbeOutcome.SUPERSEDED);
    }
    if (input.actionInFlight()) {
      return next.hold("ACTION_IN_FLIGHT", Phase.EVALUATING_ACTION);
    }
    if (protection != null) {
      long target = decreasedRate(input.applied().rateBytesPerSecond(), input.settings().throttle().minBytesPerSecond(),
          input.settings().throttle().maxDecreaseStepBytesPerSecond(), input.settings().throttle().decreaseFactor());
      if (target < input.applied().rateBytesPerSecond()) {
        return next.result(Coordinate.RATE, new Limits(target, input.applied().concurrency()), protection, Phase.BACKING_OFF);
      }
      Transition rollback = next.rollbackProbe();
      if (rollback != null) {
        return rollback;
      }
      if (violation != null && settled && next.concurrencyPeriodElapsed()
          && input.settings().mode() == CoordinatedSettings.Mode.COORDINATED && input.applied().concurrency() > next.minConcurrency()) {
        return next.result(Coordinate.CONCURRENCY, new Limits(target, input.applied().concurrency() - 1),
            "SLO_CONCURRENCY_BACKOFF", Phase.BACKING_OFF);
      }
      return input.applied().concurrency() <= next.minConcurrency() && input.active() <= next.minConcurrency() && violation != null
          ? next.hold("MINIMUM_CONSTRAINT_CONFLICT", Phase.CONSTRAINT_CONFLICT) : next.hold("RATE_AT_MINIMUM", Phase.BACKING_OFF);
    }
    Transition probe = next.evaluateProbe(observation);
    if (probe != null) {
      return probe;
    }
    if (confirmedProfile && (!cohortMatches || !settled)) {
      return next.hold(cohortMatches ? "AWAITING_EFFECT" : "AWAITING_BARRIER_COHORT", Phase.EVALUATING_ACTION);
    }
    if (input.observation().problem() != null) {
      next._flags.add(input.observation().problem());
      return next.hold("MISSING_UPDATE", Phase.OBSERVING);
    }

    boolean adequate = adequate(observation.slo(), input.settings())
        && (!confirmedProfile || adequate(observation.postBarrierSlo(), input.settings()));
    boolean headroom = healthy(observation.slo(), input.settings())
        && (!confirmedProfile || healthy(observation.postBarrierSlo(), input.settings()));
    boolean growthQuality = observation.qualityFlags().isEmpty();
    boolean unfinished = input.active() > 0 || input.pending() > 0;
    boolean increaseInterval = elapsed(input.nowNanos(), next._action.lastIncreaseNanos(),
        input.settings().reaction().minIncreaseInterval().toNanos());
    boolean canGrow = newEpoch && next._healthy >= input.settings().reaction().healthyEpochs()
        && adequate && headroom && growthQuality && settled && increaseInterval && unfinished;
    if (next._recovering) {
      if (newEpoch && next._healthy >= input.settings().reaction().healthyEpochs() && adequate && headroom && growthQuality && settled) {
        next._recovering = false;
        return next.hold("METRICS_RECOVERED", Phase.TRACKING);
      }
      return next.hold("METRICS_RECOVERING", Phase.OBSERVING);
    }
    Phase phase = adequate ? next._startupExited ? Phase.TRACKING : Phase.STARTUP : Phase.OBSERVING;
    if (!canGrow) {
      if (!adequate) {
        next._flags.add("INSUFFICIENT_OBSERVATIONS");
      }
      return next.hold("OBSERVING", phase);
    }
    if (next.awaitRateEffect(observation)) {
      return next.hold("EVALUATING_RATE_EFFECT", Phase.EVALUATING_ACTION);
    }
    if (next.canProbe()) {
      return next.launchProbe(observation);
    }
    long current = input.applied().rateBytesPerSecond();
    long target = next._startupExited
        ? increasedRate(current, input.settings().throttle().maxBytesPerSecond(),
            Math.min(input.settings().throttle().additiveStepBytesPerSecond(), input.settings().throttle().maxIncreaseStepBytesPerSecond()))
        : startupRate(current, input.settings().throttle().maxBytesPerSecond(), input.settings().throttle().maxIncreaseStepBytesPerSecond(),
            input.settings().throttle().startupMultiplier());
    return target > current
        ? next.result(Coordinate.RATE, new Limits(target, input.applied().concurrency()),
            next._startupExited ? "TRACKING_INCREASE" : "STARTUP_INCREASE", phase)
        : next.hold("RATE_AT_MAXIMUM", phase);
  }

  static long startupRate(long current, long max, long maxStep, double multiplier) {
    return Math.min(increasedRate(current, max, maxStep), (long) Math.floor(current * multiplier));
  }

  static long decreasedRate(long current, long min, long maxStep, double beta) {
    return Math.max(min, Math.max(current - Math.min(current, maxStep), (long) Math.floor(current * beta)));
  }

  static double updateEwma(double previous, double sample, long deltaNanos, long tauNanos) {
    double alpha = -Math.expm1(-(double) deltaNanos / tauNanos);
    return previous + alpha * (sample - previous);
  }

  private static long increasedRate(long current, long max, long step) {
    return current >= max ? max : current + Math.min(step, max - current);
  }

  private static double median(List<Double> values) {
    List<Double> sorted = values.stream().sorted().toList();
    int middle = sorted.size() / 2;
    return sorted.size() % 2 == 1 ? sorted.get(middle) : sorted.get(middle - 1) / 2 + sorted.get(middle) / 2;
  }

  private static boolean elapsed(long now, Long since, long period) {
    return since == null || now >= since && now - since >= period;
  }

  private static boolean adequate(CoordinatedObservation.Aggregates aggregates, CoordinatedSettings settings) {
    return aggregates != null && aggregates.successful() >= settings.observation().minSuccessfulSamples() && aggregates.p99Ms() != null;
  }

  private static boolean healthy(CoordinatedObservation.Aggregates aggregates, CoordinatedSettings settings) {
    return aggregates != null && aggregates.completed() > 0 && aggregates.p99Ms() != null
        && aggregates.p99Ms() <= settings.slo().produceP99Ms() * settings.reaction().healthyRatio()
        && (double) aggregates.errors() / aggregates.completed() <= settings.slo().maxErrorRate() * settings.reaction().healthyRatio();
  }

  private static String violation(CoordinatedObservation.Aggregates aggregates, CoordinatedSettings settings) {
    if (aggregates == null) {
      return null;
    }
    if (aggregates.completed() >= settings.reaction().minErrorEpochCompletions()
        && (double) aggregates.errors() / aggregates.completed() > settings.slo().maxErrorRate()) {
      return "SLO_ERRORS";
    }
    return adequate(aggregates, settings) && aggregates.p99Ms() > settings.slo().produceP99Ms() ? "SLO_LATENCY" : null;
  }

  private static boolean barrierMatches(CoordinatedObservation.Barrier expected, CoordinatedObservation.Barrier observed) {
    return expected != null && expected.equals(observed);
  }

  private static boolean barrierBelongs(CoordinatedObservation.Barrier barrier, CoordinatedObservation observation) {
    return barrier != null && barrier.loadSessionId().equals(observation.loadSessionId())
        && barrier.sourceInstanceId().equals(observation.sourceInstanceId());
  }

  /** Mutable evaluation-local scratch only; the published continuation is immutable. */
  private static final class Draft {
    private static final int MAX_PROGRESS_POINTS = 256;
    private final Input _input;
    private final List<String> _flags = new ArrayList<>();
    private boolean _startupExited;
    private int _healthy;
    private int _trend;
    private Double _shortEwma;
    private Double _longEwma;
    private Long _ewmaEnd;
    private SourceCursor _source;
    private ActionMemory _action;
    private boolean _newEpoch;
    private ProgressMemory _progress;
    private ResourceMemory _resources;
    private Probe _probe;
    private RateEffect _rateEffect;
    private ProbeBlock _probeBlock;
    private boolean _recovering;
    private final long _startedNanos;
    private boolean _resourceSaturated;

    private Draft(Input input, State state) {
      _input = input;
      _startupExited = state.startupExited() || !input.settings().reaction().startupEnabled();
      _healthy = state.healthyEpochs();
      _trend = state.trendEpochs();
      _shortEwma = state.shortEwma();
      _longEwma = state.longEwma();
      _ewmaEnd = state.ewmaEndNanos();
      _source = state.source();
      _action = state.action();
      _progress = state.progress();
      _resources = state.resources();
      _probe = state.probe();
      _rateEffect = state.rateEffect();
      _probeBlock = state.probeBlock();
      _recovering = state.recovering();
      _startedNanos = state.startedNanos() == null ? input.nowNanos() : state.startedNanos();
    }

    private void independentEvidence() {
      updateProgress();
      updateResources();
    }

    private void updateProgress() {
      var sample = _input.progress();
      long maxAge = _input.settings().observation().maxSnapshotAge().toNanos();
      boolean valid = sample != null && sample.measured() && sample.remainingBytes() != null && sample.netBytesPerSecond() != null
          && Double.isFinite(sample.netBytesPerSecond()) && sample.taskGroupId() != null
          && _input.nowNanos() >= sample.sampledNanos() && _input.nowNanos() - sample.sampledNanos() <= maxAge;
      if (!valid) {
        _progress = new ProgressMemory(sample == null ? null : sample.sampledNanos(), null,
            sample == null ? null : sample.taskGroupId(), List.of(), false);
        return;
      }
      boolean compatible = _progress.measured() && Objects.equals(_progress.taskGroupId(), sample.taskGroupId())
          && _progress.sampledNanos() != null && sample.sampledNanos() >= _progress.sampledNanos()
          && sample.sampledNanos() - _progress.sampledNanos() <= maxAge;
      List<ProgressPoint> points = new ArrayList<>(compatible ? _progress.history() : List.of());
      Long lowSince = compatible ? _progress.lowSinceNanos() : null;
      if (!compatible || sample.sampledNanos() > _progress.sampledNanos()) {
        Action latest = _input.lastAction();
        boolean afterConfirmation = !_input.actionInFlight() && (latest == null
            || latest.status() == ActionStatus.CONFIRMED && sample.sampledNanos() > latest.confirmedElapsedNanos()
                && _progress.sampledNanos() != null && _progress.sampledNanos() >= latest.confirmedElapsedNanos());
        points.add(new ProgressPoint(sample.sampledNanos(), sample.netBytesPerSecond(), sample.taskGroupId(),
            afterConfirmation ? _input.applied() : null));
        if (sample.remainingBytes() > 0 && sample.netBytesPerSecond() < _input.settings().progress().minBytesPerSecond()) {
          if (lowSince == null) {
            lowSince = sample.sampledNanos();
          }
        } else {
          lowSince = null;
        }
      }
      long retention = Math.max(_input.settings().concurrency().probeWindow().toNanos(), _input.settings().progress().stalledFor().toNanos());
      points.removeIf(point -> _input.nowNanos() - point.sampledNanos() > retention);
      if (points.size() > MAX_PROGRESS_POINTS) {
        points = new ArrayList<>(points.subList(points.size() - MAX_PROGRESS_POINTS, points.size()));
      }
      _progress = new ProgressMemory(sample.sampledNanos(), lowSince, sample.taskGroupId(), points, true);
      if (lowSince != null && sample.sampledNanos() - lowSince >= _input.settings().progress().stalledFor().toNanos()) {
        _flags.add("PROGRESS_STALLED");
      }
    }

    private void updateResources() {
      var evidence = _input.resources();
      if (evidence == null) {
        _resources = new ResourceMemory(-1, Map.of());
        return;
      }
      Map<String, ResourceCursor> cursors = new HashMap<>();
      for (var sample : evidence.samples()) {
        String key = sample.brokerId() + ":" + sample.kind();
        ResourceCursor previous = evidence.sourceGeneration() == _resources.sourceGeneration() ? _resources.cursors().get(key) : null;
        boolean known = sample.measured() && sample.utilizationRatio() != null && Double.isFinite(sample.utilizationRatio())
            && sample.capacitySource() != null && _input.nowNanos() >= sample.receivedNanos()
            && _input.nowNanos() - sample.receivedNanos() <= _input.settings().observation().maxSnapshotAge().toNanos();
        boolean compatible = previous != null && Objects.equals(previous.capacitySource(), sample.capacitySource());
        boolean advanced = compatible && sample.sequence() > previous.sequence() && sample.receivedNanos() > previous.receivedNanos();
        int streak = !known ? 0 : compatible && !advanced ? previous.saturationStreak()
            : sample.utilizationRatio() >= _input.settings().concurrency().saturationRatio()
                ? compatible ? previous.saturationStreak() + 1 : 1 : 0;
        cursors.put(key, new ResourceCursor(sample.sequence(), sample.receivedNanos(), sample.capacitySource(), streak));
        _resourceSaturated |= streak >= _input.settings().concurrency().saturationSamples();
      }
      _resources = new ResourceMemory(evidence.sourceGeneration(), cursors);
      if (_resourceSaturated) {
        _flags.add("RESOURCE_SATURATED");
      }
    }

    private int minConcurrency() {
      return _input.safety().admissionCeiling() == null ? _input.settings().concurrency().min()
          : Math.min(_input.settings().concurrency().min(), _input.safety().admissionCeiling());
    }

    private boolean concurrencyPeriodElapsed() {
      Long since = _action.lastConcurrencyNanos();
      if (since == null) {
        since = _startedNanos;
      }
      return elapsed(_input.nowNanos(), since, _input.settings().concurrency().period().toNanos());
    }

    private List<Double> progressBetween(long after, long through) {
      return _progress.history().stream().filter(point -> point.sampledNanos() > after && point.sampledNanos() <= through)
          .filter(point -> _input.applied().equals(point.applied()))
          .map(ProgressPoint::netBytesPerSecond).toList();
    }

    private List<Double> baseline() {
      return progressBetween(_input.nowNanos() - _input.settings().concurrency().probeWindow().toNanos(), _input.nowNanos());
    }

    private boolean comparable(String group, double offered, long sourceGeneration, CoordinatedObservation observation) {
      return _progress.measured() && Objects.equals(_progress.taskGroupId(), group)
          && _input.observation().sourceGeneration() == sourceGeneration
          && !materialLoadChange(offered, observation.rates().offeredRps());
    }

    private boolean materialLoadChange(double before, double after) {
      return before == 0 ? after != 0
          : Math.abs(after - before) / before > _input.settings().concurrency().maxOfferedRpsChangeRatio();
    }

    private void invalidateProbe(ProbeOutcome outcome) {
      if (_probe != null && _probe.outcome() == ProbeOutcome.RUNNING) {
        _probe = new Probe(_probe.previousC(), _probe.targetC(), _probe.startedNanos(), _probe.baselineMedian(), _probe.baselineOfferedRps(),
            _probe.taskGroupId(), outcome, _probe.appliedGeneration(), _probe.sourceGeneration());
        _probeBlock = new ProbeBlock(_probe.previousC(), _probe.targetC(), _probe.taskGroupId(), _probe.baselineOfferedRps(), null);
      }
    }

    private void rearmProbe(CoordinatedObservation observation) {
      if (_probeBlock == null) {
        return;
      }
      boolean changed = !Objects.equals(_probeBlock.taskGroupId(), _progress.taskGroupId())
          || materialLoadChange(_probeBlock.offeredRps(), observation.rates().offeredRps());
      if (!changed) {
        _probeBlock = new ProbeBlock(_probeBlock.previousC(), _probeBlock.targetC(), _probeBlock.taskGroupId(), _probeBlock.offeredRps(), null);
      } else if (_probeBlock.changedAfterEpoch() == null) {
        _probeBlock = new ProbeBlock(_probeBlock.previousC(), _probeBlock.targetC(), _probeBlock.taskGroupId(),
            _probeBlock.offeredRps(), _source.epochSequence());
        _healthy = 0;
      } else if (_healthy >= _input.settings().reaction().healthyEpochs()) {
        _probeBlock = null;
      }
    }

    private Transition rollbackProbe() {
      if (_probe == null || _probe.outcome() == ProbeOutcome.RUNNING || _probe.outcome() == ProbeOutcome.USEFUL
          || _input.applied().concurrency() <= _probe.previousC()) {
        return null;
      }
      return result(Coordinate.CONCURRENCY, new Limits(_input.applied().rateBytesPerSecond(), _probe.previousC()),
          "PROBE_" + _probe.outcome(), Phase.BACKING_OFF);
    }

    private Transition evaluateProbe(CoordinatedObservation observation) {
      if (_probe == null || _probe.outcome() != ProbeOutcome.RUNNING) {
        return rollbackProbe();
      }
      if (_probe.appliedGeneration() == null) {
        return hold("AWAITING_PROBE_CONFIRMATION", Phase.EVALUATING_ACTION);
      }
      if (!comparable(_probe.taskGroupId(), _probe.baselineOfferedRps(), _probe.sourceGeneration(), observation)) {
        invalidateProbe(ProbeOutcome.INCOMPARABLE);
        return rollbackProbe();
      }
      if (!elapsed(_input.nowNanos(), _probe.startedNanos(), _input.settings().concurrency().probeWindow().toNanos())) {
        return hold("EVALUATING_CONCURRENCY_PROBE", Phase.EVALUATING_ACTION);
      }
      List<Double> after = progressBetween(_probe.startedNanos(), _input.nowNanos());
      ProbeOutcome outcome;
      if (after.size() < _input.settings().concurrency().minProgressSamples() || _probe.baselineMedian() <= 0) {
        outcome = ProbeOutcome.INCOMPARABLE;
      } else if (!observation.qualityFlags().isEmpty() || !adequate(observation.slo(), _input.settings())
          || !barrierMatches(_action.barrier(), observation.barrier()) || !adequate(observation.postBarrierSlo(), _input.settings())) {
        outcome = ProbeOutcome.INCOMPARABLE;
      } else if (!healthy(observation.slo(), _input.settings()) || !healthy(observation.postBarrierSlo(), _input.settings())) {
        outcome = ProbeOutcome.DEGRADED;
      } else {
        double gain = (median(after) - _probe.baselineMedian()) / _probe.baselineMedian();
        outcome = gain >= _input.settings().concurrency().minGainRatio() ? ProbeOutcome.USEFUL : ProbeOutcome.NO_GAIN;
      }
      if (outcome == ProbeOutcome.USEFUL) {
        _probe = new Probe(_probe.previousC(), _probe.targetC(), _probe.startedNanos(), _probe.baselineMedian(), _probe.baselineOfferedRps(),
            _probe.taskGroupId(), outcome, _probe.appliedGeneration(), _probe.sourceGeneration());
        return hold("PROBE_USEFUL", Phase.TRACKING);
      }
      invalidateProbe(outcome);
      return rollbackProbe();
    }

    private boolean awaitRateEffect(CoordinatedObservation observation) {
      if (_rateEffect == null || _rateEffect.evaluated() || _rateEffect.confirmedNanos() == null) {
        return false;
      }
      List<Double> after = progressBetween(_rateEffect.confirmedNanos(), _input.nowNanos());
      Boolean useful = null;
      boolean comparable = comparable(_rateEffect.taskGroupId(), _rateEffect.baselineOfferedRps(),
          _rateEffect.sourceGeneration(), observation) && _rateEffect.baselineMedian() > 0;
      if (comparable && after.size() >= _input.settings().concurrency().minProgressSamples()) {
        useful = (median(after) - _rateEffect.baselineMedian()) / _rateEffect.baselineMedian()
            >= _input.settings().concurrency().minGainRatio();
      } else if (comparable && !elapsed(_input.nowNanos(), _rateEffect.confirmedNanos(),
          _input.settings().concurrency().probeWindow().toNanos())) {
        return true;
      }
      _rateEffect = new RateEffect(_rateEffect.targetRate(), _rateEffect.baselineMedian(), _rateEffect.baselineOfferedRps(),
          _rateEffect.taskGroupId(), _rateEffect.confirmedNanos(), _rateEffect.sourceGeneration(), true, useful);
      if (useful == null) {
        _flags.add("RATE_EFFECT_UNKNOWN");
      }
      return false;
    }

    private boolean canProbe() {
      boolean noRateGain = _rateEffect != null && _rateEffect.evaluated() && Boolean.FALSE.equals(_rateEffect.useful());
      boolean repeatedRejectedProbe = _probeBlock != null && _input.applied().concurrency() == _probeBlock.previousC()
          && _input.applied().concurrency() + 1 == _probeBlock.targetC();
      return _input.settings().mode() == CoordinatedSettings.Mode.COORDINATED && !repeatedRejectedProbe && !_resourceSaturated
          && _input.active() >= _input.applied().concurrency() && _input.pending() > 0
          && _input.applied().concurrency() < _input.settings().concurrency().max()
          && (_input.safety().admissionCeiling() == null || _input.applied().concurrency() < _input.safety().admissionCeiling())
          && concurrencyPeriodElapsed() && _progress.measured() && baseline().size() >= _input.settings().concurrency().minProgressSamples()
          && (_input.applied().rateBytesPerSecond() >= _input.settings().throttle().maxBytesPerSecond() || noRateGain);
    }

    private Transition launchProbe(CoordinatedObservation observation) {
      _probe = new Probe(_input.applied().concurrency(), _input.applied().concurrency() + 1, _input.nowNanos(), median(baseline()),
          observation.rates().offeredRps(), _progress.taskGroupId(), ProbeOutcome.RUNNING, null, _input.observation().sourceGeneration());
      return result(Coordinate.CONCURRENCY, new Limits(_input.applied().rateBytesPerSecond(), _probe.targetC()),
          "CONCURRENCY_PROBE", Phase.EVALUATING_ACTION);
    }

    private boolean sourceChanged(CoordinatedObservation observation) {
      return !Objects.equals(_source.sessionId(), observation.loadSessionId())
          || !Objects.equals(_source.sourceInstanceId(), observation.sourceInstanceId())
          || _source.sourceGeneration() != _input.observation().sourceGeneration()
          || observation.snapshotSequence() < _source.snapshotSequence();
    }

    private void resetSource(CoordinatedObservation observation, List<CoordinatedObservation.Epoch> epochs) {
      boolean restart = _source.sessionId() != null;
      long frontier = restart && !epochs.isEmpty() ? epochs.get(epochs.size() - 1).sequence() - 1 : -1;
      _source = new SourceCursor(observation.loadSessionId(), observation.sourceInstanceId(), _input.observation().sourceGeneration(),
          -1, frontier, -1);
      _healthy = 0;
      _trend = 0;
      _shortEwma = null;
      _longEwma = null;
      _ewmaEnd = null;
      if (restart) {
        _startupExited = true;
        invalidateProbe(ProbeOutcome.INCOMPARABLE);
        _rateEffect = null;
        if (!barrierBelongs(_action.barrier(), observation)) {
          _action = new ActionMemory(_action.generation(), null, _action.adjusted(), _action.lastConfirmedNanos(),
              _action.lastIncreaseNanos(), _action.lastConcurrencyNanos());
        }
        _flags.add("SOURCE_REINITIALIZED");
      }
    }

    private void confirm(Action latest, CoordinatedObservation observation) {
      if (latest != null && latest.status() == ActionStatus.CONFIRMED && latest.actionGeneration() > _action.generation()) {
        Long increased = latest.before() != null && latest.target().rateBytesPerSecond() > latest.before().rateBytesPerSecond()
            ? latest.confirmedElapsedNanos() : _action.lastIncreaseNanos();
        boolean cChanged = latest.before() != null && latest.target().concurrency() != latest.before().concurrency();
        Long concurrency = latest.coordinate() == Coordinate.CONCURRENCY || latest.before() == null || cChanged
            ? latest.confirmedElapsedNanos() : _action.lastConcurrencyNanos();
        _action = new ActionMemory(latest.actionGeneration(), null, _action.adjusted() || latest.before() != null,
            latest.confirmedElapsedNanos(), increased, concurrency);
        _healthy = 0;
        _trend = 0;
        if (_probe != null && _probe.outcome() == ProbeOutcome.RUNNING && latest.coordinate() == Coordinate.CONCURRENCY
            && latest.target().concurrency() == _probe.targetC()) {
          _probe = new Probe(_probe.previousC(), _probe.targetC(), latest.confirmedElapsedNanos(), _probe.baselineMedian(),
              _probe.baselineOfferedRps(), _probe.taskGroupId(), _probe.outcome(), latest.actionGeneration(), _probe.sourceGeneration());
        }
        if (latest.coordinate() == Coordinate.CONCURRENCY) {
          _rateEffect = null;
        } else if (_rateEffect != null && latest.target().rateBytesPerSecond() == _rateEffect.targetRate()) {
          _rateEffect = new RateEffect(_rateEffect.targetRate(), _rateEffect.baselineMedian(), _rateEffect.baselineOfferedRps(),
              _rateEffect.taskGroupId(), latest.confirmedElapsedNanos(), _rateEffect.sourceGeneration(), false, null);
        }
      }
      CoordinatedObservation.Barrier barrier = _input.observationBarrier();
      if (barrier == null && latest != null) {
        barrier = latest.barrier();
      }
      if (barrier != null && barrier.actionGeneration() == _action.generation() && barrierBelongs(barrier, observation)) {
        _action = new ActionMemory(_action.generation(), barrier, _action.adjusted(), _action.lastConfirmedNanos(),
            _action.lastIncreaseNanos(), _action.lastConcurrencyNanos());
      }
    }

    private String consume(CoordinatedObservation observation, List<CoordinatedObservation.Epoch> epochs, boolean trustworthy) {
      String early = null;
      long lastSequence = _source.epochSequence();
      long lastEnd = _source.epochEndNanos();
      CoordinatedSettings settings = _input.settings();
      for (CoordinatedObservation.Epoch epoch : epochs) {
        if (epoch.sequence() <= lastSequence) {
          continue;
        }
        if (lastEnd >= 0 && epoch.startElapsedNanos() < lastEnd || _ewmaEnd != null && epoch.endElapsedNanos() <= _ewmaEnd) {
          _healthy = 0;
          _trend = 0;
          _shortEwma = null;
          _longEwma = null;
          _ewmaEnd = null;
          _startupExited = true;
          _flags.add("SOURCE_EPOCH_REGRESSION");
          lastSequence = epoch.sequence();
          continue;
        }
        _newEpoch = true;
        if (lastEnd >= 0 && epoch.startElapsedNanos() != lastEnd) {
          _healthy = 0;
          _trend = 0;
        }
        CoordinatedObservation.Aggregates aggregates = epoch.aggregates();
        boolean suitable = trustworthy && aggregates.successful() >= settings.observation().minEpochSamples();
        _healthy = suitable && healthy(aggregates, settings) ? _healthy + 1 : 0;
        if (suitable && aggregates.meanSuccessfulMs() != null) {
          double mean = aggregates.meanSuccessfulMs();
          _shortEwma = _shortEwma == null ? mean : updateEwma(_shortEwma, mean, epoch.endElapsedNanos() - _ewmaEnd,
              settings.reaction().shortEwma().toNanos());
          _longEwma = _longEwma == null ? mean : updateEwma(_longEwma, mean, epoch.endElapsedNanos() - _ewmaEnd,
              settings.reaction().longEwma().toNanos());
          _ewmaEnd = epoch.endElapsedNanos();
          _trend = _longEwma > 0 && _shortEwma / _longEwma > settings.reaction().trendRatio() ? _trend + 1 : 0;
        } else {
          _trend = 0;
        }
        if (settings.reaction().earlySignalsEnabled()) {
          if (epoch.newlyOverdue() >= settings.reaction().newlyOverdueCount()) {
            early = "NEWLY_OVERDUE";
          } else if (aggregates.completed() >= settings.reaction().minErrorEpochCompletions()
              && aggregates.errors() >= settings.reaction().earlyErrorCount()
              && (double) aggregates.errors() / aggregates.completed() > settings.slo().maxErrorRate() && early == null) {
            early = "EARLY_ERRORS";
          } else if (_trend >= settings.reaction().trendEpochs() && early == null) {
            early = "LATENCY_TREND";
          }
        }
        lastSequence = epoch.sequence();
        lastEnd = epoch.endElapsedNanos();
      }
      _source = new SourceCursor(observation.loadSessionId(), observation.sourceInstanceId(), _input.observation().sourceGeneration(),
          observation.snapshotSequence(), lastSequence, lastEnd);
      return early;
    }

    private Limits limits() {
      return _input.applied() == null
          ? new Limits(_input.settings().throttle().initialBytesPerSecond(), _input.settings().concurrency().initial()) : _input.applied();
    }

    private Transition hold(String reason, Phase phase) {
      return result(Coordinate.NONE, limits(), reason, phase);
    }

    private Transition result(Coordinate coordinate, Limits target, String reason, Phase phase) {
      AdmissionState admission = _input.active() > limits().concurrency() ? AdmissionState.DRAINING_TO_LIMIT : AdmissionState.WITHIN_LIMIT;
      if (coordinate == Coordinate.RATE && target.rateBytesPerSecond() > limits().rateBytesPerSecond()) {
        List<Double> before = baseline();
        _rateEffect = _progress.measured() && before.size() >= _input.settings().concurrency().minProgressSamples()
            ? new RateEffect(target.rateBytesPerSecond(), median(before), _input.observation().value().rates().offeredRps(),
                _progress.taskGroupId(), null, _input.observation().sourceGeneration(), false, null) : null;
      } else if (coordinate == Coordinate.RATE || coordinate == Coordinate.FALLBACK) {
        _rateEffect = null;
      }
      State state = new State(phase, admission, _startupExited, _healthy, _trend, _shortEwma, _longEwma, _ewmaEnd,
          _source, _action, _progress, _probe, _rateEffect, _probeBlock, _resources, _startedNanos, _recovering);
      return new Transition(state, new Decision(coordinate, target, reason, phase, _flags.stream().distinct().toList(),
          _source.snapshotSequence(), _action.generation(), _source.sourceGeneration()));
    }
  }
}
