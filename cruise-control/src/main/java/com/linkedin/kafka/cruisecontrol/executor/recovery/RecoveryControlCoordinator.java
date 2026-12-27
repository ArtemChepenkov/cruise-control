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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.IntConsumer;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.*;


/** One state writer; timer and I/O callbacks only fill bounded, coalescing message slots. */
public final class RecoveryControlCoordinator implements AutoCloseable {
  private static final long STARTUP_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(15);
  private static final long BARRIER_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(5);
  private final RecoveryObservationProvider _provider;
  private final AsyncRecoveryProgressSampler _progress;
  private final RecoveryResourceSampler _resources;
  private final RecoveryActuator _actuator;
  private final LongSupplier _nanos;
  private final Runnable _requestExecutionStop;
  private final IntConsumer _admissionConfirmed;
  private final boolean _scheduled;
  private final CoordinatedPilotProfile _pilot;
  private final CoordinatedRecoveryPolicy _policy = new CoordinatedRecoveryPolicy();
  private final ThreadPoolExecutor _actor;
  private final ScheduledExecutorService _timer;
  private final AtomicReference<Status> _status = new AtomicReference<>();
  private final AtomicReference<Start> _startSlot = new AtomicReference<>();
  private final AtomicReference<AsyncRecoveryProgressSampler.TaskSnapshot> _taskSlot = new AtomicReference<>();
  private final AtomicReference<Safety> _safety = new AtomicReference<>(new Safety(false, true, false, null));
  private final AtomicReference<LeaseResult> _leaseSlot = new AtomicReference<>();
  private final AtomicReference<ApplyResult> _applySlot = new AtomicReference<>();
  private final AtomicReference<BarrierResult> _barrierSlot = new AtomicReference<>();
  private final AtomicReference<Throwable> _restoreFailure = new AtomicReference<>();
  private final AtomicBoolean _restoreCompleted = new AtomicBoolean();
  private final AtomicBoolean _wakeQueued = new AtomicBoolean();
  private final AtomicBoolean _tickPending = new AtomicBoolean();
  private final AtomicBoolean _stopRequested = new AtomicBoolean();
  private final AtomicBoolean _startRequested = new AtomicBoolean();
  private final Object _stopGate = new Object();
  private String _cleanupVeto;
  private final CompletableFuture<Void> _ready = new CompletableFuture<>();
  private final CompletableFuture<Void> _stopped = new CompletableFuture<>();
  private final ConcurrentLinkedQueue<CompletableFuture<Void>> _testTicks = new ConcurrentLinkedQueue<>();
  private final ArrayDeque<Effect> _effects = new ArrayDeque<>();
  private final ArrayDeque<String> _warnings = new ArrayDeque<>();
  private volatile boolean _closed;
  private String _executionId;
  private CoordinatedSettings _settings;
  private State _state = State.initial();
  private Limits _requested;
  private Limits _applied;
  private Action _lastAction;
  private Action _confirmedAction;
  private RecoveryControlLease _lease;
  private AsyncRecoveryProgressSampler.TaskSnapshot _tasks;
  private Phase _phase = Phase.OBSERVING;
  private String _lastDecisionReason;
  private List<String> _quality = List.of();
  private volatile String _terminalError;
  private long _startedNanos;
  private long _generation;
  private long _decisionNumber;
  private long _eventSequence;
  private boolean _actionInFlight;
  private boolean _initialSent;
  private boolean _stopping;
  private CoordinatedObservation.Barrier _barrier;
  private BarrierKey _barrierWanted;
  private BarrierCall _barrierCall;
  private int _barrierAttempts;
  private long _barrierCallNumber;
  private long _retryAfter;
  private String _pilotSourceInstance;
  private long _pilotSourceGeneration;
  private boolean _pilotComplete;

  /** Construct an execution-scoped coordinator with an independent periodic tick. */
  public RecoveryControlCoordinator(RecoveryObservationProvider provider, AsyncRecoveryProgressSampler progress,
                                    RecoveryResourceSampler resources, RecoveryActuator actuator, LongSupplier nanos,
                                    Runnable requestExecutionStop) {
    this(provider, progress, resources, actuator, nanos, requestExecutionStop, true);
  }

  /** Construct with an admission callback which wakes the Executor only after config confirmation. */
  public RecoveryControlCoordinator(RecoveryObservationProvider provider, AsyncRecoveryProgressSampler progress,
                                    RecoveryResourceSampler resources, RecoveryActuator actuator, LongSupplier nanos,
                                    Runnable requestExecutionStop, IntConsumer admissionConfirmed) {
    this(provider, progress, resources, actuator, nanos, requestExecutionStop, admissionConfirmed, null, true);
  }

  /** Construct an explicitly isolated actuator pilot; ordinary constructors retain the adaptive policy. */
  public RecoveryControlCoordinator(RecoveryObservationProvider provider, AsyncRecoveryProgressSampler progress,
                                    RecoveryResourceSampler resources, RecoveryActuator actuator, LongSupplier nanos,
                                    Runnable requestExecutionStop, IntConsumer admissionConfirmed, CoordinatedPilotProfile pilot) {
    this(provider, progress, resources, actuator, nanos, requestExecutionStop, admissionConfirmed, pilot, true);
  }

  RecoveryControlCoordinator(RecoveryObservationProvider provider, AsyncRecoveryProgressSampler progress,
                            RecoveryResourceSampler resources, RecoveryActuator actuator, LongSupplier nanos,
                            Runnable requestExecutionStop, boolean scheduled) {
    this(provider, progress, resources, actuator, nanos, requestExecutionStop, cap -> { }, null, scheduled);
  }

  RecoveryControlCoordinator(RecoveryObservationProvider provider, AsyncRecoveryProgressSampler progress,
                            RecoveryResourceSampler resources, RecoveryActuator actuator, LongSupplier nanos,
                            Runnable requestExecutionStop, IntConsumer admissionConfirmed, CoordinatedPilotProfile pilot, boolean scheduled) {
    _provider = Objects.requireNonNull(provider);
    _progress = Objects.requireNonNull(progress);
    _resources = Objects.requireNonNull(resources);
    _actuator = Objects.requireNonNull(actuator);
    _nanos = Objects.requireNonNull(nanos);
    _requestExecutionStop = Objects.requireNonNull(requestExecutionStop);
    _admissionConfirmed = Objects.requireNonNull(admissionConfirmed);
    _scheduled = scheduled;
    _pilot = pilot;
    _actor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1), runnable -> {
      Thread thread = new Thread(runnable, "coordinated-recovery-control");
      thread.setDaemon(true);
      return thread;
    });
    _timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
      Thread thread = new Thread(runnable, "coordinated-recovery-timer");
      thread.setDaemon(true);
      return thread;
    });
  }

  /**
   * Begin acquisition and a current-source check before initial R/C dispatch.
   * @param executionId the actuator's execution token
   * @param settings immutable normalized settings already pinned by preflight
   * @return initial settings confirmation, without claiming a measured traffic effect
   */
  public CompletableFuture<Void> start(String executionId, CoordinatedSettings settings) {
    if (executionId == null || executionId.isBlank() || settings == null) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("execution ID and settings are required"));
    }
    if (_closed || !_startRequested.compareAndSet(false, true)) {
      return CompletableFuture.failedFuture(new IllegalStateException("coordinator already started or stopped"));
    }
    _startSlot.set(new Start(executionId, settings));
    wake();
    return _ready;
  }

  /**
   * Publish detached pending/active geometry; repeated wakeups keep only the latest immutable snapshot.
   * @param tasks all remaining movements of the current plan
   */
  public void publishTasks(AsyncRecoveryProgressSampler.TaskSnapshot tasks) {
    if (!_closed) {
      _taskSlot.set(Objects.requireNonNull(tasks));
      wake();
    }
  }

  /**
   * Safety/stop is retained even when ordinary ticks are coalesced.
   * @param safety current safety facts; stop and ownership loss are sticky
   */
  public void onSafety(Safety safety) {
    Objects.requireNonNull(safety);
    _safety.updateAndGet(old -> new Safety(old.stopRequested() || safety.stopRequested(),
        old.ownershipValid() && safety.ownershipValid(), old.minIsrStop() || safety.minIsrStop(), safety.admissionCeiling()));
    if (safety.stopRequested() || safety.minIsrStop() || !safety.ownershipValid()) {
      _actuator.lease().thenAccept(RecoveryControlLease::close);
    }
    requestTick();
  }

  /** @return the immutable cached status without I/O or actor locks */
  public Status status() {
    return _status.get();
  }

  /** @return whether the operation failed, independently of verified terminal cleanup */
  public boolean failed() {
    return _terminalError != null;
  }

  /**
   * Fence commands immediately, then asynchronously restore before terminating the actuator.
   * @return verified cleanup or an explicit failure which keeps ownership reserved
   */
  public CompletableFuture<Void> stop() {
    synchronized (_stopGate) {
      _stopRequested.set(true);
    }
    _actuator.lease().thenAccept(RecoveryControlLease::close);
    wake();
    return _stopped;
  }

  /**
   * Retain controls when movement cancellation cannot be verified; no restore is dispatched.
   * @param reason the failed cancellation/settlement verification
   * @return an exceptional cleanup future; the owner reservation remains held
   */
  public CompletableFuture<Void> failCleanup(String reason) {
    if (reason == null || reason.isBlank()) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("cleanup failure reason is required"));
    }
    synchronized (_stopGate) {
      if (_stopRequested.get()) {
        return CompletableFuture.failedFuture(new IllegalStateException("cleanup is already in progress"));
      }
      _cleanupVeto = reason;
      _stopRequested.set(true);
    }
    _actuator.lease().thenAccept(RecoveryControlLease::close);
    wake();
    return _stopped;
  }

  CompletableFuture<Void> tickForTest() {
    CompletableFuture<Void> result = new CompletableFuture<>();
    if (_closed) {
      result.complete(null);
    } else {
      _testTicks.add(result);
      if (_closed && _testTicks.remove(result)) {
        result.complete(null);
      } else {
        requestTick();
      }
    }
    return result;
  }

  private void requestTick() {
    _tickPending.set(true);
    wake();
  }

  private void wake() {
    if (_closed || !_wakeQueued.compareAndSet(false, true)) {
      return;
    }
    try {
      _actor.execute(this::drain);
    } catch (RejectedExecutionException rejected) {
      _wakeQueued.set(false);
      if (!_closed) {
        _ready.completeExceptionally(rejected);
        _stopped.completeExceptionally(rejected);
      }
    }
  }

  private void drain() {
    do {
      List<CompletableFuture<Void>> testTicks = new ArrayList<>();
      for (CompletableFuture<Void> waiter; (waiter = _testTicks.poll()) != null;) {
        testTicks.add(waiter);
      }
      try {
        Start start = _startSlot.getAndSet(null);
        if (start != null) {
          begin(start);
        }
        LeaseResult lease = _leaseSlot.getAndSet(null);
        if (lease != null) {
          if (lease.error() == null) {
            _lease = lease.lease();
          } else if (!_stopping) {
            fail("CONTROL_ACQUISITION_FAILED: " + lease.error());
          }
        }
        if (_stopRequested.get() && !_stopping) {
          beginStop();
        }
        ApplyResult apply = _applySlot.getAndSet(null);
        if (apply != null) {
          applied(apply);
        }
        BarrierResult barrier = _barrierSlot.getAndSet(null);
        if (barrier != null) {
          captured(barrier);
        }
        if (_restoreCompleted.getAndSet(false)) {
          restored(_restoreFailure.get());
        }
        var tasks = _taskSlot.getAndSet(null);
        if (tasks != null && !_stopping) {
          _tasks = tasks;
          _progress.publishTasks(tasks);
        }
        boolean tickPending = _tickPending.getAndSet(false);
        if ((tickPending || !testTicks.isEmpty()) && !_stopping && _settings != null) {
          tick();
        }
        publish();
      } catch (RuntimeException failure) {
        fail("COORDINATOR_ERROR: " + failure);
        publish();
      }
      testTicks.forEach(waiter -> waiter.complete(null));
      if (_closed) {
        for (CompletableFuture<Void> waiter; (waiter = _testTicks.poll()) != null;) {
          waiter.complete(null);
        }
      }
      _wakeQueued.set(false);
    } while (!_closed && pending() && _wakeQueued.compareAndSet(false, true));
  }

  private boolean pending() {
    return _startSlot.get() != null || _leaseSlot.get() != null || _applySlot.get() != null || _barrierSlot.get() != null
        || _restoreCompleted.get() || _taskSlot.get() != null || _tickPending.get() || !_testTicks.isEmpty()
        || _stopRequested.get() && !_stopping;
  }

  private void begin(Start start) {
    _executionId = start.executionId();
    _settings = start.settings();
    if (_pilot != null) {
      _pilot.validate(_settings);
      _quality = List.of("ACTUATOR_PILOT");
    }
    _requested = new Limits(_settings.throttle().initialBytesPerSecond(), _settings.concurrency().initial());
    _startedNanos = _nanos.getAsLong();
    var initialTasks = _taskSlot.getAndSet(null);
    if (initialTasks != null) {
      _tasks = initialTasks;
    }
    if (_tasks != null) {
      _progress.publishTasks(_tasks);
    }
    _provider.start();
    _progress.start();
    _resources.start();
    _actuator.lease().whenComplete((lease, error) -> {
      _leaseSlot.set(new LeaseResult(lease, error));
      requestTick();
    });
    if (_scheduled) {
      _timer.scheduleAtFixedRate(this::requestTick, _settings.observation().fastPeriod().toNanos(),
          _settings.observation().fastPeriod().toNanos(), TimeUnit.NANOSECONDS);
      _timer.schedule(this::requestTick, STARTUP_TIMEOUT_NANOS + 1, TimeUnit.NANOSECONDS);
    }
    _tickPending.set(true);
  }

  private void tick() {
    if (_terminalError != null) {
      return;
    }
    long now = _nanos.getAsLong();
    Safety safety = _safety.get();
    if (safety.stopRequested() || safety.minIsrStop()
        || _settings.mode() == CoordinatedSettings.Mode.FIXED && safety.admissionCeiling() != null
            && _requested.concurrency() > safety.admissionCeiling()) {
      _phase = Phase.STOPPING;
      _lastDecisionReason = "SAFETY_STOP";
      _ready.completeExceptionally(new IllegalStateException("Safety stop before initial confirmation"));
      if (_lease != null) {
        _lease.close();
      }
      _requestExecutionStop.run();
      return;
    }
    if (!safety.ownershipValid()) {
      fail("CONTROL_INTEGRITY_LOST");
      return;
    }
    RecoveryObservationProvider.CachedObservation observation = _provider.latest();
    if (_applied == null && !_initialSent) {
      if (_lease != null && observation != null && observation.fresh(now, _settings.observation().maxSnapshotAge())) {
        if (!_settings.equals(observation.value().settings())) {
          fail("CONTROL_SETTINGS_CHANGED");
        } else {
          if (_pilot != null) {
            if (safety.admissionCeiling() != null && _requested.concurrency() > safety.admissionCeiling()) {
              fail("ACTUATOR_PILOT_SAFETY_CONSTRAINT");
              return;
            }
            _pilotSourceInstance = observation.value().sourceInstanceId();
            _pilotSourceGeneration = observation.sourceGeneration();
          }
          _initialSent = true;
          dispatch(Coordinate.FALLBACK, _requested, _pilot == null ? "INITIAL_PROFILE" : _pilot.reason(0), null);
        }
      } else if (now - _startedNanos > STARTUP_TIMEOUT_NANOS || observation != null && observation.controlError()) {
        fail("INITIAL_OBSERVATION_UNAVAILABLE");
      }
      return;
    }
    if (_applied == null) {
      _phase = Phase.EVALUATING_ACTION;
      return;
    }
    requestBarrier(observation);
    if (_pilot != null) {
      tickPilot(observation, now, safety);
      return;
    }
    State before = _state;
    int active = active();
    int pending = _tasks == null ? 0 : _tasks.movements().size() - active;
    Input input = new Input(now, _settings, observation, _progress.latest(), _resources.latest(), _applied,
        active, pending, safety, _actionInFlight, _lastAction, _barrier);
    Transition transition = _policy.evaluate(input, _state);
    _state = transition.state();
    Decision decision = transition.decision();
    _phase = decision.phase();
    _quality = decision.qualityFlags();
    _lastDecisionReason = decision.reason();
    effects(before, _state);
    if (decision.coordinate() == Coordinate.STOP) {
      if (_lease != null) {
        _lease.close();
      }
      _requestExecutionStop.run();
    } else if (_phase == Phase.CONTROL_ERROR) {
      fail(decision.reason());
    } else if (decision.coordinate() != Coordinate.NONE && !_actionInFlight) {
      dispatch(decision.coordinate(), decision.target(), decision.reason(), _applied);
    }
  }

  private void tickPilot(RecoveryObservationProvider.CachedObservation observation, long now, Safety safety) {
    _quality = List.of("ACTUATOR_PILOT");
    if (observation == null || !observation.fresh(now, _settings.observation().maxSnapshotAge())
        || observation.problem() != null && !"SOURCE_SEQUENCE_REPEATED".equals(observation.problem())) {
      fail("ACTUATOR_PILOT_SOURCE_UNAVAILABLE");
      return;
    }
    var value = observation.value();
    if (!_settings.equals(value.settings())) {
      fail("ACTUATOR_PILOT_SOURCE_SETTINGS_CHANGED");
      return;
    }
    if (!_pilotSourceInstance.equals(value.sourceInstanceId()) || _pilotSourceGeneration != observation.sourceGeneration()) {
      fail("ACTUATOR_PILOT_SOURCE_RESET");
      return;
    }
    var quality = new ArrayList<String>();
    quality.add("ACTUATOR_PILOT");
    quality.addAll(value.qualityFlags());
    _quality = List.copyOf(quality);
    if (safety.admissionCeiling() != null && _applied.concurrency() > safety.admissionCeiling()) {
      fail("ACTUATOR_PILOT_SAFETY_CONSTRAINT");
      return;
    }
    if (_actionInFlight) {
      _phase = Phase.EVALUATING_ACTION;
      _lastDecisionReason = "ACTUATOR_PILOT_ACTION_IN_FLIGHT";
      return;
    }
    // The cursor is derived only from a CONFIRMED action, never from dispatch.
    long generation = _confirmedAction == null ? 0 : _confirmedAction.actionGeneration();
    if (generation < 1 || generation > _pilot.steps().size() || _confirmedAction.confirmedElapsedNanos() == null) {
      fail("ACTUATOR_PILOT_ACTION_UNCONFIRMED");
      return;
    }
    int step = (int) generation - 1;
    if (!_pilot.steps().get(step).equals(_applied) || !_pilot.reason(step).equals(_confirmedAction.reason())) {
      fail("ACTUATOR_PILOT_PROFILE_MISMATCH");
      return;
    }
    if (_barrier == null || _barrier.actionGeneration() != generation
        || !_barrier.sourceInstanceId().equals(value.sourceInstanceId())
        || !_barrier.loadSessionId().equals(value.loadSessionId()) || value.sourceElapsedNanos() < _barrier.plannedAfterElapsedNanos()) {
      _phase = Phase.EVALUATING_ACTION;
      _lastDecisionReason = "ACTUATOR_PILOT_AWAITING_BARRIER";
      return;
    }
    long confirmed = _confirmedAction.confirmedElapsedNanos();
    if (now < confirmed) {
      fail("ACTUATOR_PILOT_CLOCK_REGRESSION");
      return;
    }
    _phase = Phase.OBSERVING;
    if (now - confirmed < _pilot.holdNanos()) {
      _lastDecisionReason = "ACTUATOR_PILOT_HOLD_STEP_" + step;
      return;
    }
    if (step == _pilot.steps().size() - 1) {
      _lastDecisionReason = "ACTUATOR_PILOT_COMPLETE";
      if (!_pilotComplete) {
        _pilotComplete = true;
        effect(Coordinate.NONE, generation, "ACTUATOR_PILOT_COMPLETE", null, group());
      }
      return;
    }
    Limits next = _pilot.steps().get(step + 1);
    if (safety.admissionCeiling() != null && next.concurrency() > safety.admissionCeiling()) {
      fail("ACTUATOR_PILOT_SAFETY_CONSTRAINT");
      return;
    }
    dispatch(_pilot.coordinate(), next, _pilot.reason(step + 1), _applied);
  }

  private void dispatch(Coordinate coordinate, Limits target, String reason, Limits before) {
    Safety safety = _safety.get();
    if (_stopRequested.get() || _stopping || _terminalError != null
        || safety.stopRequested() || safety.minIsrStop() || !safety.ownershipValid()) {
      return;
    }
    _generation++;
    _decisionNumber++;
    _requested = target;
    _actionInFlight = true;
    if (before == null) {
      _phase = Phase.EVALUATING_ACTION;
    }
    long now = _nanos.getAsLong();
    _lastAction = new Action(_executionId, _decisionNumber, _generation, coordinate, before, target, reason,
        ActionStatus.APPLYING, now, now, null, null, Map.of());
    Action action = _lastAction;
    var command = new RecoveryActuator.ActionCommand(_executionId, _generation, coordinate, target);
    _actuator.apply(command).whenComplete((result, error) -> {
      if (!_closed) {
        _applySlot.set(new ApplyResult(action, result, error));
        wake();
      }
    });
  }

  private void applied(ApplyResult completion) {
    if (_lastAction == null || completion.action().actionGeneration() != _lastAction.actionGeneration()) {
      return;
    }
    _actionInFlight = false;
    if (_stopping || _stopRequested.get() || _terminalError != null) {
      return;
    }
    var result = completion.result();
    if (completion.error() != null || result == null || result.status() != ActionStatus.CONFIRMED) {
      ActionStatus status = result == null ? ActionStatus.FAILED : result.status();
      _lastAction = action(completion.action(), status, null, result == null ? Map.of() : result.perBroker());
      _applied = null;
      fail("ACTION_NOT_CONFIRMED: " + (result == null ? completion.error() : result.error()));
      return;
    }
    Limits previouslyApplied = _applied;
    _applied = result.confirmedLimits();
    _lastAction = action(completion.action(), ActionStatus.CONFIRMED, result.confirmedNanos(), result.perBroker());
    _confirmedAction = _lastAction;
    if (previouslyApplied == null || previouslyApplied.concurrency() != _applied.concurrency()) {
      _admissionConfirmed.accept(_applied.concurrency());
    }
    _barrier = null;
    _barrierWanted = null;
    _phase = Phase.OBSERVING;
    requestBarrier(_provider.latest());
    publish();
    _ready.complete(null);
    _tickPending.set(true);
  }

  private static Action action(Action requested, ActionStatus status, Long confirmed, Map<Integer, String> brokers) {
    return new Action(requested.executionId(), requested.decisionNumber(), requested.actionGeneration(), requested.coordinate(),
        requested.before(), requested.target(), requested.reason(), status, requested.decidedElapsedNanos(),
        requested.applyStartedElapsedNanos(), confirmed, null, brokers);
  }

  private void requestBarrier(RecoveryObservationProvider.CachedObservation cached) {
    if (_confirmedAction == null || _stopping || !barrierSourceReady(cached)) {
      return;
    }
    var value = cached.value();
    BarrierKey wanted = new BarrierKey(_confirmedAction.actionGeneration(), cached.sourceGeneration(), value.sourceInstanceId());
    if (!wanted.equals(_barrierWanted)) {
      _barrierWanted = wanted;
      _barrier = null;
      _barrierAttempts = 0;
      _retryAfter = 0;
    }
    if (_barrierCall != null) {
      if (_nanos.getAsLong() - _barrierCall.startedNanos() > BARRIER_TIMEOUT_NANOS) {
        _barrierCall.future().cancel(true);
      }
      return;
    }
    if (_barrier != null || _nanos.getAsLong() < _retryAfter || _terminalError != null) {
      return;
    }
    _barrierAttempts++;
    long number = ++_barrierCallNumber;
    CompletableFuture<CoordinatedObservation.Barrier> future = _provider.captureBarrier(value.loadSessionId(), wanted.source(), wanted.generation());
    _barrierCall = new BarrierCall(number, wanted, _nanos.getAsLong(), future);
    future.whenComplete((barrier, error) -> {
      if (!_closed) {
        _barrierSlot.set(new BarrierResult(number, wanted, barrier, error));
        wake();
      }
    });
  }

  private boolean barrierSourceReady(RecoveryObservationProvider.CachedObservation cached) {
    return cached != null && cached.fresh(_nanos.getAsLong(), _settings.observation().maxSnapshotAge())
        && (cached.problem() == null || "SOURCE_RESET".equals(cached.problem())
            || "SOURCE_SEQUENCE_REPEATED".equals(cached.problem()));
  }

  private void captured(BarrierResult result) {
    if (_barrierCall == null || result.callNumber() != _barrierCall.number()) {
      return;
    }
    _barrierCall = null;
    var current = _provider.latest();
    boolean sourceReady = barrierSourceReady(current);
    boolean matchesSource = current != null && current.value() != null
        && current.sourceGeneration() == result.key().sourceGeneration()
        && current.value().sourceInstanceId().equals(result.key().source());
    if (_stopping || _terminalError != null || !sourceReady || !result.key().equals(_barrierWanted) || !matchesSource
        || _confirmedAction == null || _confirmedAction.actionGeneration() != result.key().generation()) {
      if (!sourceReady) {
        _barrierAttempts = 0;
        _retryAfter = 0;
      }
      _tickPending.set(true);
      return;
    }
    if (result.error() == null) {
      _barrier = result.barrier();
      effect(Coordinate.NONE, _confirmedAction.actionGeneration(), "BARRIER_CAPTURED", null, group());
      _tickPending.set(true);
    } else if (_barrierAttempts >= 3) {
      fail("BARRIER_UNAVAILABLE: " + result.error());
    } else {
      warn("BARRIER_UNAVAILABLE");
      long delay = RecoveryActuator.RETRY_BACKOFF_MILLIS.get(_barrierAttempts - 1);
      _retryAfter = _nanos.getAsLong() + TimeUnit.MILLISECONDS.toNanos(delay);
      _timer.schedule(this::requestTick, delay, TimeUnit.MILLISECONDS);
    }
  }

  private void effects(State before, State after) {
    Probe probe = after.probe();
    if (probe != null && probe.outcome() != ProbeOutcome.RUNNING
        && (before.probe() == null || before.probe().outcome() != probe.outcome())) {
      effect(Coordinate.CONCURRENCY, probe.appliedGeneration(), probe.outcome().name(), probe.baselineMedian(), probe.taskGroupId());
    }
    RateEffect rate = after.rateEffect();
    if (rate != null && rate.evaluated() && (before.rateEffect() == null || !before.rateEffect().evaluated())) {
      effect(Coordinate.RATE, after.action().generation(), rate.useful() == null ? "UNKNOWN" : rate.useful() ? "USEFUL" : "NO_GAIN",
          rate.baselineMedian(), rate.taskGroupId());
    }
  }

  private void effect(Coordinate coordinate, Long generation, String outcome, Double baseline, String group) {
    _effects.addLast(new Effect(++_eventSequence, coordinate, generation, outcome, _nanos.getAsLong(), baseline, group));
    while (_effects.size() > 64) {
      _effects.removeFirst();
    }
  }

  private String group() {
    var progress = _progress.latest();
    return progress == null ? null : progress.taskGroupId();
  }

  private void beginStop() {
    _stopping = true;
    _phase = Phase.STOPPING;
    supersedeApplyingAction();
    _provider.close();
    _progress.close();
    _resources.close();
    if (_barrierCall != null) {
      _barrierCall.future().cancel(true);
    }
    _barrier = null;
    String veto;
    synchronized (_stopGate) {
      veto = _cleanupVeto;
    }
    if (veto != null) {
      _terminalError = "CLEANUP_BLOCKED: " + veto;
      _lastDecisionReason = _terminalError;
      warn(_terminalError);
      _actuator.close();
      _phase = Phase.CONTROL_ERROR;
      publish();
      _closed = true;
      _timer.shutdownNow();
      _actor.shutdown();
      IllegalStateException failure = new IllegalStateException(_terminalError);
      _ready.completeExceptionally(failure);
      _stopped.completeExceptionally(failure);
      return;
    }
    _actuator.lease().thenCompose(_actuator::restore).whenComplete((restored, error) -> {
      _restoreFailure.set(error);
      _restoreCompleted.set(true);
      wake();
    });
    _ready.completeExceptionally(new CancellationException("execution stopped before initial confirmation"));
  }

  private void restored(Throwable error) {
    _actuator.close();
    _phase = error == null ? Phase.STOPPED : Phase.CONTROL_ERROR;
    _applied = null;
    if (error != null) {
      _terminalError = "CLEANUP_FAILED: " + error;
      warn(_terminalError);
    }
    publish();
    _closed = true;
    _timer.shutdownNow();
    _actor.shutdown();
    if (error == null) {
      _stopped.complete(null);
    } else {
      _stopped.completeExceptionally(error);
    }
  }

  private void fail(String error) {
    if (_terminalError == null) {
      _terminalError = error;
      _phase = Phase.CONTROL_ERROR;
      _lastDecisionReason = error;
      supersedeApplyingAction();
      warn(error);
      if (_lease != null) {
        _lease.close();
      }
      _ready.completeExceptionally(new IllegalStateException(error));
      _requestExecutionStop.run();
    }
  }

  private void supersedeApplyingAction() {
    if (_lastAction != null && _lastAction.status() == ActionStatus.APPLYING) {
      _lastAction = action(_lastAction, ActionStatus.SUPERSEDED, null, Map.of());
      _applied = null;
    }
  }

  private void warn(String warning) {
    if (!_warnings.contains(warning)) {
      _warnings.addLast(warning);
      while (_warnings.size() > 32) {
        _warnings.removeFirst();
      }
    }
  }

  private int active() {
    return _tasks == null ? 0 : (int) _tasks.movements().stream().filter(AsyncRecoveryProgressSampler.Movement::active).count();
  }

  private void publish() {
    if (_settings == null) {
      return;
    }
    var sample = _progress.latest();
    Progress progress = null;
    if (sample != null) {
      long age = _nanos.getAsLong() - sample.sampledNanos();
      boolean fresh = age >= 0 && age <= _settings.observation().maxSnapshotAge().toNanos();
      progress = new Progress(fresh ? sample.remainingBytes() : null, fresh ? sample.netBytesPerSecond() : null,
          fresh && sample.measured(), sample.sampledNanos(), sample.taskGroupId());
    }
    int active = active();
    int pending = _tasks == null ? 0 : _tasks.movements().size() - active;
    AdmissionState admission = _applied != null && active > _applied.concurrency() ? AdmissionState.DRAINING_TO_LIMIT : AdmissionState.WITHIN_LIMIT;
    _status.set(new Status(2, _executionId, _phase, admission, _requested, _applied, active, pending,
        _lastAction, progress, _quality, new ArrayList<>(_warnings), _barrier, _lastDecisionReason, new ArrayList<>(_effects),
        _actuator.configWrites()));
  }

  @Override
  public void close() {
    stop();
  }

  private record Start(String executionId, CoordinatedSettings settings) { }
  private record LeaseResult(RecoveryControlLease lease, Throwable error) { }
  private record ApplyResult(Action action, RecoveryActuator.ActionResult result, Throwable error) { }
  private record BarrierKey(long generation, long sourceGeneration, String source) { }
  private record BarrierCall(long number, BarrierKey key, long startedNanos, CompletableFuture<CoordinatedObservation.Barrier> future) { }
  private record BarrierResult(long callNumber, BarrierKey key, CoordinatedObservation.Barrier barrier, Throwable error) { }
}
