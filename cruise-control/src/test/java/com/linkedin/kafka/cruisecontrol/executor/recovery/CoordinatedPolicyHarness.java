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
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Action;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ActionStatus;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Decision;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Input;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Limits;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Safety;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.State;


/** Builds source facts and feeds the production policy; it does not reproduce any decision rule. */
final class CoordinatedPolicyHarness {
  private final CoordinatedRecoveryPolicy _policy = new CoordinatedRecoveryPolicy();
  private CoordinatedSettings _settings;
  private State _state = State.initial();
  private Decision _decision;
  private Limits _applied;
  private Action _lastAction;
  private CoordinatedObservation.Barrier _barrier;
  private long _nowNanos = 20_000_000_000L;
  private long _sourceElapsedNanos = _nowNanos;
  private long _receivedNanos = _nowNanos;
  private long _snapshotSequence;
  private long _generation;
  private long _sourceGeneration;
  private long _rollingSuccesses = 100;
  private double _p99 = 1000;
  private long _errors;
  private boolean _nullP99;
  private boolean _hideBarrier;
  private int _active = 2;
  private int _pending = 10;
  private boolean _inFlight;
  private boolean _stop;
  private boolean _ownership = true;
  private String _problem;
  private String _sourceId = "source";
  private List<String> _quality = List.of();
  private double _offeredRps = 100;
  private AsyncRecoveryProgressSampler.ProgressSnapshot _progress;
  private final ArrayDeque<Double> _progressQueue = new ArrayDeque<>();
  private boolean _progressMeasured;
  private String _progressGroup;
  private RecoveryResourceSampler.ResourceEvidence _resources = new RecoveryResourceSampler.ResourceEvidence(List.of(), false);
  private final List<CoordinatedObservation.Epoch> _epochs = new ArrayList<>();
  private final List<CoordinatedObservation.Epoch> _postEpochs = new ArrayList<>();

  private CoordinatedPolicyHarness(CoordinatedSettings settings) {
    _settings = settings;
    _applied = new Limits(settings.throttle().initialBytesPerSecond(), settings.concurrency().initial());
  }

  static CoordinatedPolicyHarness pilot() {
    try (var resource = CoordinatedPolicyHarness.class.getResourceAsStream("/coordinated-v2/protocol.json")) {
      if (resource == null) {
        throw new IllegalStateException("missing shared protocol fixture");
      }
      CoordinatedSettings template = CoordinatedObservation.parse(new String(resource.readAllBytes(), StandardCharsets.UTF_8)).settings();
      var c = template.concurrency();
      var fixed = new CoordinatedSettings.Concurrency(c.initial(), c.initial(), c.initial(), c.step(), c.period(), c.probeWindow(),
          c.minProgressSamples(), c.minGainRatio(), c.maxOfferedRpsChangeRatio(), c.saturationRatio(), c.saturationSamples());
      return new CoordinatedPolicyHarness(new CoordinatedSettings(template.slo(), CoordinatedSettings.Mode.COORDINATED_RATE_ONLY,
          template.throttle(), fixed, template.observation(), template.reaction(), template.progress()));
    } catch (IOException exception) {
      throw new UncheckedIOException(exception);
    }
  }

  CoordinatedPolicyHarness rate(long bytes) {
    _applied = new Limits(bytes, _applied.concurrency());
    return this;
  }

  CoordinatedPolicyHarness advanceMillis(long millis) {
    _nowNanos += millis * 1_000_000;
    return this;
  }

  CoordinatedPolicyHarness freshEpoch(long sequence, double p99Ms, long successes, long errors, long newlyOverdue) {
    var aggregates = aggregate(successes, errors, p99Ms);
    var epoch = new CoordinatedObservation.Epoch(sequence, _nowNanos - 2_000_000_000L, _nowNanos, aggregates, newlyOverdue);
    _epochs.add(epoch);
    if (_barrier != null) {
      _postEpochs.add(epoch);
    }
    if (_epochs.size() > 64) {
      _epochs.remove(0);
    }
    _p99 = p99Ms;
    _errors = errors;
    if (successes == 0) {
      _rollingSuccesses = 0;
    }
    return snapshotOnly();
  }

  CoordinatedPolicyHarness snapshotOnly() {
    _snapshotSequence++;
    _sourceElapsedNanos = _nowNanos;
    _receivedNanos = _nowNanos;
    return this;
  }

  CoordinatedPolicyHarness rollingSuccesses(long successes) {
    _rollingSuccesses = successes;
    return this;
  }

  CoordinatedPolicyHarness nullP99(boolean value) {
    _nullP99 = value;
    return this;
  }

  CoordinatedPolicyHarness hideBarrier(boolean value) {
    _hideBarrier = value;
    return this;
  }

  CoordinatedPolicyHarness sourceGeneration(long value) {
    _sourceGeneration = value;
    return this;
  }

  CoordinatedPolicyHarness mode(CoordinatedSettings.Mode mode) {
    var c = _settings.concurrency();
    var concurrency = mode == CoordinatedSettings.Mode.COORDINATED
        ? new CoordinatedSettings.Concurrency(c.initial(), 1, 6, c.step(), c.period(), c.probeWindow(), c.minProgressSamples(),
            c.minGainRatio(), c.maxOfferedRpsChangeRatio(), c.saturationRatio(), c.saturationSamples()) : c;
    _settings = new CoordinatedSettings(_settings.slo(), mode, _settings.throttle(), concurrency,
        _settings.observation(), _settings.reaction(), _settings.progress());
    return this;
  }

  CoordinatedPolicyHarness concurrency(int value) {
    _applied = new Limits(_applied.rateBytesPerSecond(), value);
    if (_settings.mode() == CoordinatedSettings.Mode.COORDINATED_RATE_ONLY) {
      var c = _settings.concurrency();
      var fixed = new CoordinatedSettings.Concurrency(value, value, value, c.step(), c.period(), c.probeWindow(), c.minProgressSamples(),
          c.minGainRatio(), c.maxOfferedRpsChangeRatio(), c.saturationRatio(), c.saturationSamples());
      _settings = new CoordinatedSettings(_settings.slo(), _settings.mode(), _settings.throttle(), fixed,
          _settings.observation(), _settings.reaction(), _settings.progress());
    }
    return this;
  }

  CoordinatedPolicyHarness activeAndPending(int active, int pending) {
    _active = active;
    _pending = pending;
    return this;
  }

  CoordinatedPolicyHarness progressSamples(List<Double> values, boolean measured, String taskGroupId) {
    _progressQueue.clear();
    _progressQueue.addAll(values);
    _progressMeasured = measured;
    _progressGroup = taskGroupId;
    return this;
  }

  CoordinatedPolicyHarness offeredRps(double value) {
    _offeredRps = value;
    return this;
  }

  CoordinatedPolicyHarness snapshotAgeMillis(long value) {
    _receivedNanos = _nowNanos - value * 1_000_000;
    return this;
  }

  CoordinatedPolicyHarness missingUpdate(boolean value) {
    _problem = value ? "HTTP_ERROR" : null;
    return this;
  }

  CoordinatedPolicyHarness safetyStop(boolean value) {
    _stop = value;
    return this;
  }

  CoordinatedPolicyHarness resource(long sequence, Double ratio, String capacitySource, long generation) {
    return resource(sequence, ratio, capacitySource, generation, _nowNanos);
  }

  CoordinatedPolicyHarness resource(long sequence, Double ratio, String capacitySource, long generation, long receivedNanos) {
    _resources = new RecoveryResourceSampler.ResourceEvidence(List.of(new RecoveryResourceSampler.ResourceSample(1, "CPU", ratio,
        capacitySource, sequence, receivedNanos, ratio != null)), ratio != null, generation);
    return this;
  }

  CoordinatedPolicyHarness startup(boolean value) {
    var r = _settings.reaction();
    var reaction = new CoordinatedSettings.Reaction(r.healthyRatio(), r.healthyEpochs(), r.shortEwma(), r.longEwma(), r.trendRatio(),
        r.trendEpochs(), r.earlyErrorCount(), r.minErrorEpochCompletions(), r.newlyOverdueCount(), r.settleTime(),
        r.minIncreaseInterval(), value, r.earlySignalsEnabled());
    _settings = new CoordinatedSettings(_settings.slo(), _settings.mode(), _settings.throttle(), _settings.concurrency(),
        _settings.observation(), reaction, _settings.progress());
    return this;
  }

  CoordinatedPolicyHarness quality(String flag) {
    _quality = List.of(flag);
    return this;
  }

  CoordinatedPolicyHarness sourceInstance(String id) {
    _sourceId = id;
    _sourceGeneration++;
    _barrier = null;
    _epochs.clear();
    _postEpochs.clear();
    return this;
  }

  CoordinatedPolicyHarness recaptureBarrier() {
    _barrier = new CoordinatedObservation.Barrier("session", _sourceId, _generation, _sourceElapsedNanos,
        Instant.EPOCH.plusNanos(_sourceElapsedNanos));
    _postEpochs.clear();
    return this;
  }

  CoordinatedPolicyHarness regressedEpoch(long sequence) {
    _epochs.clear();
    _epochs.add(new CoordinatedObservation.Epoch(sequence, _sourceElapsedNanos - 5_000_000_000L,
        _sourceElapsedNanos - 3_000_000_000L, aggregate(100, 0, 10), 0));
    return snapshotOnly();
  }

  CoordinatedPolicyHarness earlySignals(boolean value) {
    var r = _settings.reaction();
    var reaction = new CoordinatedSettings.Reaction(r.healthyRatio(), r.healthyEpochs(), r.shortEwma(), r.longEwma(), r.trendRatio(),
        r.trendEpochs(), r.earlyErrorCount(), r.minErrorEpochCompletions(), r.newlyOverdueCount(), r.settleTime(),
        r.minIncreaseInterval(), r.startupEnabled(), value);
    _settings = new CoordinatedSettings(_settings.slo(), _settings.mode(), _settings.throttle(), _settings.concurrency(),
        _settings.observation(), reaction, _settings.progress());
    return this;
  }

  CoordinatedPolicyHarness blocked(String condition) {
    switch (condition) {
      case "NO_WORK" -> {
        _active = 0;
        _pending = 0;
      }
      case "IN_FLIGHT" -> {
        _inFlight = true;
      }
      case "MISSING_UPDATE" -> {
        _problem = "HTTP_ERROR";
      }
      case "STOP" -> {
        _stop = true;
      }
      case "CONTROL_ERROR" -> {
        _problem = "CONTROL_HASH_MISMATCH";
      }
      case "UNKNOWN_APPLIED" -> {
        _applied = null;
      }
      default -> throw new IllegalArgumentException(condition);
    }
    return this;
  }

  Input input() {
    return new Input(_nowNanos, _settings, new RecoveryObservationProvider.CachedObservation(observation(), _receivedNanos,
        _receivedNanos, true, _problem, _sourceGeneration), _progress, _resources,
        _applied, _active, _pending, new Safety(_stop, _ownership, false, null), _inFlight, _lastAction, _hideBarrier ? null : _barrier);
  }

  CoordinatedObservation observation() {
    var cohort = cohort();
    long successes = Math.max(_rollingSuccesses, cohort.successful());
    long errors = Math.max(_errors, cohort.errors());
    var window = aggregate(successes, errors, _p99);
    if (_nullP99) {
      window = new CoordinatedObservation.Aggregates(window.completed(), successes, errors, null, null, null, null, Map.of());
    }
    var rates = new CoordinatedObservation.Rates(1_000_000_000, 1_000_000_000, 1_000_000_000, 500_000_000, _offeredRps, 100, 100, 100);
    return new CoordinatedObservation(2, "session", _sourceId, _snapshotSequence, Instant.EPOCH.plusNanos(_sourceElapsedNanos),
        _sourceElapsedNanos, "0".repeat(64), _settings, window, _epochs, rates, new CoordinatedObservation.Pending(0, null),
        _hideBarrier ? null : _barrier, _barrier == null || _hideBarrier ? null : cohort,
        _barrier == null || _hideBarrier ? List.of() : _postEpochs, Map.of(), _quality);
  }

  Decision tick() {
    if (!_progressQueue.isEmpty()) {
      _progress = new AsyncRecoveryProgressSampler.ProgressSnapshot(1024L * 1024 * 1024, _progressQueue.removeFirst(),
          _progressMeasured, _nowNanos, _progressGroup, _active, _pending);
    }
    var transition = _policy.evaluate(input(), _state);
    _state = transition.state();
    _decision = transition.decision();
    return _decision;
  }

  void confirmDecision() {
    if (_decision == null || _decision.coordinate() == Coordinate.NONE) {
      throw new IllegalStateException("only an actual proposed action can be confirmed");
    }
    _generation++;
    _sourceElapsedNanos = _nowNanos;
    _barrier = new CoordinatedObservation.Barrier("session", _sourceId, _generation, _sourceElapsedNanos,
        Instant.EPOCH.plusNanos(_sourceElapsedNanos));
    _lastAction = new Action("execution", _generation, _generation, _decision.coordinate(), _applied, _decision.target(),
        _decision.reason(), ActionStatus.CONFIRMED, _nowNanos, _nowNanos, _nowNanos, _barrier, Map.of());
    _applied = _decision.target();
    _postEpochs.clear();
    _inFlight = false;
  }

  void confirmInitialProfile() {
    _generation = 0;
    _sourceElapsedNanos = _nowNanos;
    recaptureBarrier();
    _lastAction = new Action("execution", 0, 0, Coordinate.FALLBACK, null, _applied, "INITIAL_PROFILE", ActionStatus.CONFIRMED,
        _nowNanos, _nowNanos, _nowNanos, _barrier, Map.of());
  }

  State state() {
    return _state;
  }

  Decision decision() {
    return _decision;
  }

  private CoordinatedObservation.Aggregates cohort() {
    long successes = 0;
    long errors = 0;
    double maxP99 = 0;
    for (var epoch : _postEpochs) {
      successes += epoch.aggregates().successful();
      errors += epoch.aggregates().errors();
      if (epoch.aggregates().p99Ms() != null) {
        maxP99 = Math.max(maxP99, epoch.aggregates().p99Ms());
      }
    }
    return aggregate(successes, errors, maxP99);
  }

  private static CoordinatedObservation.Aggregates aggregate(long successes, long errors, double latency) {
    Double value = successes == 0 ? null : latency;
    return new CoordinatedObservation.Aggregates(successes + errors, successes, errors, value, value, value, value, Map.of());
  }
}
