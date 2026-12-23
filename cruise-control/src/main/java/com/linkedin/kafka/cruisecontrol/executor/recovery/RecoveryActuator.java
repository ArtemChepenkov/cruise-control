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

import com.linkedin.kafka.cruisecontrol.executor.concurrency.ExecutionConcurrencyManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ActionStatus;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Limits;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.Ownership;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingKey;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingKind;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingValue;


/** One bounded actor owns dispatch, verification and cleanup; no callback dispatches another write. */
public final class RecoveryActuator implements AutoCloseable {
  public static final List<Long> RETRY_BACKOFF_MILLIS = List.of(250L, 500L);
  private static final int MAX_RESTORE_READ_ATTEMPTS = 8;
  private static final long RESTORE_READ_BACKOFF_MILLIS = 250;
  private static final String LEADER_RATE = "leader.replication.throttled.rate";
  private static final String FOLLOWER_RATE = "follower.replication.throttled.rate";
  private static final String LEADER_REPLICAS = "leader.replication.throttled.replicas";
  private static final String FOLLOWER_REPLICAS = "follower.replication.throttled.replicas";
  private final Object _gate = new Object();
  private final Backend _backend;
  private final RecoveryControlLease _lease;
  private final long _timeoutNanos;
  private final LongSupplier _nanos;
  private final ThreadPoolExecutor _actor;
  private final CompletableFuture<RecoveryControlLease> _ready = new CompletableFuture<>();
  private final Set<CompletableFuture<?>> _auxiliary = ConcurrentHashMap.newKeySet();
  private Submission _pending;
  private Submission _running;
  private Submission _lastSubmitted;
  private boolean _pumpScheduled;
  private volatile boolean _closed;
  private AppliedSnapshot _restoredSnapshot;

  /** Capture the complete original state on the actor before permitting any writes. */
  public RecoveryActuator(String executionId, Backend backend, Duration timeout, LongSupplier nanos) {
    _backend = Objects.requireNonNull(backend);
    _nanos = Objects.requireNonNull(nanos);
    _timeoutNanos = CoordinatedSettings.positiveDuration(timeout, "actuator timeout");
    _lease = RecoveryControlLease.acquire(executionId, backend.ownershipKey());
    _actor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16), runnable -> {
      Thread thread = new Thread(runnable, "recovery-actuator");
      thread.setDaemon(true);
      return thread;
    });
    _actor.execute(() -> {
      try {
        ControlSnapshot snapshot = await(_backend.read(timeout), deadline());
        if (!snapshot.complete()) {
          throw new IllegalStateException("complete original controls are required before acquisition");
        }
        _lease.capture(snapshot.values());
        _ready.complete(_lease);
      } catch (Exception failure) {
        _lease.close();
        _ready.completeExceptionally(failure);
      }
    });
  }

  public CompletableFuture<RecoveryControlLease> lease() {
    return _ready;
  }

  /** @return exact API attempts for this backend, or null when it is not instrumented */
  public CoordinatedPolicyModel.ConfigWrites configWrites() {
    return _backend.configWrites();
  }

  /**
   * Keep at most one pending command; a newer protection command replaces queued growth.
   * @param command the identified target profile
   * @return verified result or explicit supersession
   */
  public CompletableFuture<ActionResult> apply(ActionCommand command) {
    Objects.requireNonNull(command);
    synchronized (_gate) {
      if (_closed || !_lease.reserve(command.executionId(), command.generation())) {
        return CompletableFuture.completedFuture(ActionResult.superseded(command));
      }
      if (_lastSubmitted != null && _lastSubmitted.command().generation() == command.generation()) {
        return _lastSubmitted.command().equals(command) ? _lastSubmitted.result()
            : CompletableFuture.failedFuture(new IllegalArgumentException("generation cannot identify different commands"));
      }
      Submission submission = new Submission(command, new CompletableFuture<>());
      _lastSubmitted = submission;
      if (_pending != null) {
        _pending.result().complete(ActionResult.superseded(_pending.command()));
      }
      _pending = submission;
      if (!_pumpScheduled) {
        _pumpScheduled = true;
        try {
          _actor.execute(this::drain);
        } catch (RejectedExecutionException rejected) {
          _pumpScheduled = false;
          _pending = null;
          submission.result().completeExceptionally(rejected);
        }
      }
      return submission.result();
    }
  }

  /** @return a serialized observation of compact broker/local controls */
  public CompletableFuture<AppliedSnapshot> readBack() {
    return submit(() -> {
      long deadline = deadline();
      return compact(await(_backend.read(budget(deadline)), deadline));
    });
  }

  /**
   * Stop ordinary writes immediately; restoration is serialized behind any already dispatched request.
   * @param lease the exact ownership token acquired by this actuator
   * @return confirmed restored controls, or an error which keeps the scope reserved
   */
  public CompletableFuture<AppliedSnapshot> restore(RecoveryControlLease lease) {
    if (lease != _lease) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("actuator does not own this lease"));
    }
    lease.close();
    return submit(() -> {
      if (_restoredSnapshot != null) {
        return _restoredSnapshot;
      }
      _ready.join();
      long deadline = deadline();
      ControlSnapshot current = await(_backend.read(budget(deadline)), deadline);
      if (!current.complete() || _backend.hasUnsettledWrites()) {
        throw new IllegalStateException("cleanup cannot confirm unsettled or unavailable controls");
      }
      Map<SettingKey, SettingValue> changes = lease.restorationValues(current.values());
      if (!changes.isEmpty()) {
        CompletableFuture<Void> write = lease.dispatchRestore(changes, () -> _backend.write(changes, budget(deadline)));
        await(write, deadline);
        current = await(_backend.read(budget(deadline)), deadline);
      }
      IllegalStateException unconfirmed = new IllegalStateException("cleanup read-back is incomplete or unsettled");
      for (int attempt = 0; attempt < MAX_RESTORE_READ_ATTEMPTS; attempt++) {
        if (current.complete() && !_backend.hasUnsettledWrites()) {
          try {
            lease.verifyRestored(current.values());
            _restoredSnapshot = compact(current);
            return _restoredSnapshot;
          } catch (IllegalStateException pending) {
            unconfirmed = pending;
          }
        }
        if (attempt + 1 == MAX_RESTORE_READ_ATTEMPTS || remaining(deadline) <= 0) {
          break;
        }
        // ACK may precede propagation to the brokers. Confirm by reads only:
        // another write could overwrite an operator's intervening change.
        TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(RESTORE_READ_BACKOFF_MILLIS), remaining(deadline)));
        current = await(_backend.read(budget(deadline)), deadline);
      }
      throw unconfirmed;
    });
  }

  private void drain() {
    while (true) {
      Submission submission;
      synchronized (_gate) {
        submission = _pending;
        _pending = null;
        if (submission == null) {
          _running = null;
          _pumpScheduled = false;
          return;
        }
        _running = submission;
      }
      ActionResult result;
      try {
        _ready.join();
        result = perform(submission.command());
      } catch (Exception failure) {
        result = _closed || !_lease.active(submission.command().generation()) ? ActionResult.superseded(submission.command())
            : new ActionResult(ActionStatus.FAILED, Map.of(), null, null, failure.toString());
      }
      submission.result().complete(result);
    }
  }

  private ActionResult perform(ActionCommand command) throws InterruptedException {
    long deadline = deadline();
    ControlSnapshot observed = null;
    String error = "unconfirmed settings";
    for (int attempt = 0; attempt < 3; attempt++) {
      if (!_lease.active(command.generation()) || _closed) {
        return ActionResult.superseded(command);
      }
      try {
        observed = await(_backend.read(budget(deadline)), deadline);
        Ownership ownership = _lease.reconcile(observed.values());
        if (ownership == Ownership.LOST) {
          return new ActionResult(ActionStatus.FAILED, brokerStatus(observed, command.target()), null, null, "OWNERSHIP_LOST");
        }
        if (ownership != Ownership.VALID || !observed.complete() || _backend.hasUnsettledWrites()) {
          error = "unknown or unsettled controls";
        } else {
          Map<SettingKey, SettingValue> changes = desiredChanges(command, observed);
          if (!changes.isEmpty()) {
            Duration writeBudget = Duration.ofNanos(Math.max(1, remaining(deadline) / 2));
            CompletableFuture<Void> write = _lease.dispatch(command.generation(), changes, () -> _backend.write(changes, writeBudget));
            try {
              write.get(writeBudget.toNanos(), TimeUnit.NANOSECONDS);
            } catch (ExecutionException | TimeoutException | CancellationException failure) {
              error = failure.toString();
            }
            observed = await(_backend.read(budget(deadline)), deadline);
            if (_lease.reconcile(observed.values()) == Ownership.LOST) {
              return new ActionResult(ActionStatus.FAILED, brokerStatus(observed, command.target()), null, null, "OWNERSHIP_LOST");
            }
          }
          if (!_lease.active(command.generation()) || _closed) {
            return ActionResult.superseded(command);
          }
          if (observed.complete() && !_backend.hasUnsettledWrites() && matches(observed, command)) {
            return new ActionResult(ActionStatus.CONFIRMED, brokerStatus(observed, command.target()), command.target(), _nanos.getAsLong(), null);
          }
        }
      } catch (ExecutionException | TimeoutException | RuntimeException unavailable) {
        error = unavailable.toString();
      }
      if (attempt < 2) {
        long sleep = Math.min(remaining(deadline), TimeUnit.MILLISECONDS.toNanos(RETRY_BACKOFF_MILLIS.get(attempt)));
        if (sleep <= 0) {
          break;
        }
        TimeUnit.NANOSECONDS.sleep(sleep);
      }
    }
    _lease.close();
    Map<Integer, String> brokers = brokerStatus(observed, command.target());
    boolean partial = brokers.containsValue("CONFIRMED") || observed != null
        && command.coordinate() != Coordinate.RATE && Objects.equals(observed.globalC(), command.target().concurrency());
    return new ActionResult(partial ? ActionStatus.PARTIAL : ActionStatus.FAILED, brokers, null, null, "CONTROL_ERROR: " + error);
  }

  private Map<SettingKey, SettingValue> desiredChanges(ActionCommand command, ControlSnapshot observed) {
    Map<SettingKey, SettingValue> changes = new HashMap<>();
    observed.values().forEach((key, value) -> {
      if (key.kind() == SettingKind.BROKER && (key.name().equals(LEADER_RATE) || key.name().equals(FOLLOWER_RATE))
          && command.coordinate() != Coordinate.CONCURRENCY) {
        changes.put(key, SettingValue.dynamic(Long.toString(command.target().rateBytesPerSecond())));
      }
    });
    if (command.coordinate() != Coordinate.RATE) {
      changes.put(SettingKey.globalC(), SettingValue.local(Integer.toString(command.target().concurrency())));
    }
    _backend.topicReplicas().forEach((key, required) -> {
      SettingValue current = observed.values().get(key);
      if (current == null) {
        throw new IllegalStateException("missing topic throttle snapshot");
      }
      String existing = current.value() == null ? "" : current.value();
      if (!existing.trim().equals("*")) {
        Set<String> replicas = new TreeSet<>();
        for (String replica : (existing + "," + required).split(",")) {
          if (!replica.isBlank()) {
            replicas.add(replica.trim());
          }
        }
        changes.put(key, SettingValue.dynamic(String.join(",", replicas)));
      }
    });
    for (String flag : _backend.flagsToDisable()) {
      if (!observed.values().containsKey(SettingKey.flag(flag))) {
        throw new IllegalStateException("missing adjuster flag snapshot: " + flag);
      }
      changes.put(SettingKey.flag(flag), SettingValue.local("false"));
    }
    changes.entrySet().removeIf(entry -> entry.getValue().equals(observed.values().get(entry.getKey())));
    return Map.copyOf(changes);
  }

  private boolean matches(ControlSnapshot snapshot, ActionCommand command) {
    Limits target = command.target();
    Map<Integer, String> brokers = brokerStatus(snapshot, target);
    return !brokers.isEmpty() && brokers.values().stream().allMatch("CONFIRMED"::equals)
        && Objects.equals(snapshot.globalC(), target.concurrency())
        && desiredChanges(command, snapshot).isEmpty();
  }

  private Map<Integer, String> brokerStatus(ControlSnapshot snapshot, Limits target) {
    Map<Integer, String> result = new HashMap<>();
    for (SettingKey key : _lease.originalValues().keySet()) {
      if (key.kind() == SettingKind.BROKER) {
        int broker = Integer.parseInt(key.entity());
        SettingValue leader = snapshot == null ? null : snapshot.values().get(SettingKey.broker(broker, LEADER_RATE));
        SettingValue follower = snapshot == null ? null : snapshot.values().get(SettingKey.broker(broker, FOLLOWER_RATE));
        String expected = Long.toString(target.rateBytesPerSecond());
        result.put(broker, leader == null || follower == null ? "UNKNOWN"
            : expected.equals(leader.value()) && expected.equals(follower.value()) ? "CONFIRMED" : "MISMATCH");
      }
    }
    return Map.copyOf(result);
  }

  private static AppliedSnapshot compact(ControlSnapshot snapshot) {
    Map<Integer, Long> rates = new HashMap<>();
    Map<String, Boolean> flags = new HashMap<>();
    snapshot.values().forEach((key, value) -> {
      if (key.kind() == SettingKind.BROKER && key.name().equals(LEADER_RATE)) {
        SettingValue follower = snapshot.values().get(SettingKey.broker(Integer.parseInt(key.entity()), FOLLOWER_RATE));
        if (value.value() != null && follower != null && value.value().equals(follower.value())) {
          rates.put(Integer.parseInt(key.entity()), Long.valueOf(value.value()));
        }
      } else if (key.kind() == SettingKind.FLAG) {
        flags.put(key.name(), Boolean.valueOf(value.value()));
      }
    });
    return new AppliedSnapshot(rates, snapshot.globalC(), flags);
  }

  private <T> CompletableFuture<T> submit(Callable<T> operation) {
    CompletableFuture<T> result = new CompletableFuture<>();
    if (_closed) {
      result.completeExceptionally(new CancellationException("actuator is closed"));
      return result;
    }
    _auxiliary.add(result);
    result.whenComplete((value, error) -> _auxiliary.remove(result));
    try {
      _actor.execute(() -> {
        try {
          if (_closed) {
            throw new CancellationException("actuator is closed");
          }
          result.complete(operation.call());
        } catch (Exception failure) {
          result.completeExceptionally(failure);
        }
      });
    } catch (RejectedExecutionException rejected) {
      result.completeExceptionally(rejected);
    }
    return result;
  }

  private long deadline() {
    return System.nanoTime() + _timeoutNanos;
  }

  private static long remaining(long deadline) {
    return deadline - System.nanoTime();
  }

  private static Duration budget(long deadline) {
    return Duration.ofNanos(Math.max(1, remaining(deadline)));
  }

  private static <T> T await(CompletableFuture<T> future, long deadline)
      throws InterruptedException, ExecutionException, TimeoutException {
    return future.get(Math.max(1, remaining(deadline)), TimeUnit.NANOSECONDS);
  }

  @Override
  public void close() {
    synchronized (_gate) {
      if (_closed) {
        return;
      }
      _closed = true;
      _lease.terminate();
      if (_pending != null) {
        _pending.result().complete(ActionResult.superseded(_pending.command()));
      }
      if (_running != null) {
        _running.result().complete(ActionResult.superseded(_running.command()));
      }
    }
    _backend.cancelPending();
    _actor.shutdownNow();
    _ready.completeExceptionally(new CancellationException("actuator closed during acquisition"));
    _auxiliary.forEach(future -> future.completeExceptionally(new CancellationException("actuator is closed")));
  }

  /** One immutable control dispatch; generation identifies a single target. */
  public record ActionCommand(String executionId, long generation, Coordinate coordinate, Limits target) {
    public ActionCommand {
      if (executionId == null || executionId.isBlank() || generation < 0 || coordinate == null || target == null
          || coordinate == Coordinate.NONE || coordinate == Coordinate.STOP) {
        throw new IllegalArgumentException("actuator requires an identified rate/concurrency command");
      }
    }
  }

  /** Unified limits are published only after complete matching read-back and request settlement. */
  public record ActionResult(ActionStatus status, Map<Integer, String> perBroker, Limits confirmedLimits,
                             Long confirmedNanos, String error) {
    public ActionResult {
      perBroker = Map.copyOf(perBroker);
      if (status == ActionStatus.CONFIRMED ? confirmedLimits == null || confirmedNanos == null
          : confirmedLimits != null || confirmedNanos != null) {
        throw new IllegalArgumentException("only a confirmed action can publish unified limits and confirmation time");
      }
    }

    public static ActionResult superseded(ActionCommand command) {
      return new ActionResult(ActionStatus.SUPERSEDED, Map.of(), null, null, "execution/generation fenced: " + command.generation());
    }
  }

  /** Compact read-back; a broker with different leader/follower limits has no unified rate entry. */
  public record AppliedSnapshot(Map<Integer, Long> perBrokerRates, Integer globalC, Map<String, Boolean> adjusterFlags) {
    public AppliedSnapshot {
      perBrokerRates = Map.copyOf(perBrokerRates);
      adjusterFlags = Map.copyOf(adjusterFlags);
    }
  }

  /** Full ownership evidence includes config provenance and nullable requested concurrency. */
  public record ControlSnapshot(Map<SettingKey, SettingValue> values, Integer globalC, boolean complete) {
    public ControlSnapshot {
      values = Map.copyOf(values);
    }
  }

  /** Dispatch is nonblocking; cancellation does not claim remote Kafka rollback. */
  public interface Backend {
    CompletableFuture<ControlSnapshot> read(Duration timeout);

    CompletableFuture<Void> write(Map<SettingKey, SettingValue> changes, Duration timeout);

    default CoordinatedPolicyModel.ConfigWrites configWrites() {
      return null;
    }

    default Object ownershipKey() {
      return this;
    }

    default Map<SettingKey, String> topicReplicas() {
      return Map.of();
    }

    default Set<String> flagsToDisable() {
      return Set.of();
    }

    default boolean hasUnsettledWrites() {
      return false;
    }

    default void cancelPending() { }
  }

  /** Task9 supplies real Executor getters/setters; MinISR is preserved rather than disabled here. */
  public interface FlagAccess {
    Map<String, Boolean> snapshot();

    void set(String name, boolean enabled);
  }

  private record Submission(ActionCommand command, CompletableFuture<ActionResult> result) { }

  /** Real Kafka/CC adapter; one batched request shares the operation deadline across all brokers/topics. */
  public static final class KafkaBackend implements Backend {
    private final Admin _admin;
    private final ExecutionConcurrencyManager _concurrency;
    private final FlagAccess _flags;
    private final Set<Integer> _brokers;
    private final Map<SettingKey, String> _replicas;
    private final Set<String> _disabledFlags;
    private final Set<KafkaFuture<?>> _requests = ConcurrentHashMap.newKeySet();
    private final Set<KafkaFuture<?>> _unsettled = ConcurrentHashMap.newKeySet();
    private long _invocationAttempts;
    private long _resourceOperations;
    private long _configOperations;
    private long _synchronousFailures;
    private long _asyncCompletedBatches;
    private long _asyncFailedBatches;

    /** Supply whole-plan replica lists, including existing replicas, before initial rate writes. */
    public KafkaBackend(Admin admin, ExecutionConcurrencyManager concurrency, FlagAccess flags, Set<Integer> brokers,
                        Map<String, Set<String>> topicReplicas, Set<String> disabledFlags) {
      _admin = Objects.requireNonNull(admin);
      _concurrency = Objects.requireNonNull(concurrency);
      _flags = Objects.requireNonNull(flags);
      _brokers = Set.copyOf(brokers);
      _disabledFlags = Set.copyOf(disabledFlags);
      if (_brokers.isEmpty() || _brokers.stream().anyMatch(broker -> broker < 0)) {
        throw new IllegalArgumentException("participating live brokers are required");
      }
      Map<SettingKey, String> replicas = new HashMap<>();
      topicReplicas.forEach((topic, values) -> {
        if (values.isEmpty() || values.stream().anyMatch(value -> !value.matches("[0-9]+:[0-9]+"))) {
          throw new IllegalArgumentException("topic replica lists must identify partition:broker pairs");
        }
        String sorted = String.join(",", new TreeSet<>(values));
        replicas.put(SettingKey.topic(topic, LEADER_REPLICAS), sorted);
        replicas.put(SettingKey.topic(topic, FOLLOWER_REPLICAS), sorted);
      });
      _replicas = Map.copyOf(replicas);
    }

    @Override
    public synchronized CoordinatedPolicyModel.ConfigWrites configWrites() {
      return new CoordinatedPolicyModel.ConfigWrites(_invocationAttempts, _resourceOperations, _configOperations,
          _synchronousFailures, _asyncCompletedBatches, _asyncFailedBatches);
    }

    private synchronized void recordAttempt(Map<ConfigResource, Collection<AlterConfigOp>> configs) {
      _invocationAttempts++;
      _resourceOperations += configs.size();
      _configOperations += configs.values().stream().mapToLong(Collection::size).sum();
    }

    private synchronized void recordSynchronousFailure() {
      _synchronousFailures++;
    }

    private synchronized void recordAsyncOutcome(Throwable failure) {
      if (failure == null) {
        _asyncCompletedBatches++;
      } else {
        _asyncFailedBatches++;
      }
    }

    @Override
    public Object ownershipKey() {
      return _concurrency;
    }

    @Override
    public Map<SettingKey, String> topicReplicas() {
      return _replicas;
    }

    @Override
    public Set<String> flagsToDisable() {
      return _disabledFlags;
    }

    @Override
    public CompletableFuture<ControlSnapshot> read(Duration timeout) {
      Set<ConfigResource> resources = new java.util.HashSet<>();
      _brokers.forEach(broker -> resources.add(new ConfigResource(ConfigResource.Type.BROKER, broker.toString())));
      _replicas.keySet().forEach(key -> resources.add(resource(key)));
      Map<ConfigResource, KafkaFuture<Config>> descriptions = _admin.describeConfigs(resources).values();
      List<CompletableFuture<?>> completions = new ArrayList<>();
      descriptions.values().forEach(future -> completions.add(bridge(future, false)));
      CompletableFuture<Void> all = CompletableFuture.allOf(completions.toArray(CompletableFuture<?>[]::new));
      return all.orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS).handle((ignored, failure) -> {
        Map<SettingKey, SettingValue> values = new HashMap<>();
        for (var entry : descriptions.entrySet()) {
          KafkaFuture<Config> future = entry.getValue();
          if (!future.isDone() || future.isCompletedExceptionally() || future.isCancelled()) {
            future.cancel(true);
            continue;
          }
          try {
            Config config = future.get();
            List<String> names = entry.getKey().type() == ConfigResource.Type.BROKER
                ? List.of(LEADER_RATE, FOLLOWER_RATE) : List.of(LEADER_REPLICAS, FOLLOWER_REPLICAS);
            for (String name : names) {
              ConfigEntry value = config.get(name);
              SettingKey key = entry.getKey().type() == ConfigResource.Type.BROKER
                  ? SettingKey.broker(Integer.parseInt(entry.getKey().name()), name) : SettingKey.topic(entry.getKey().name(), name);
              boolean dynamic = value != null && (value.source() == ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG
                  || value.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG);
              values.put(key, new SettingValue(value == null ? null : value.value(), dynamic));
            }
          } catch (ExecutionException | InterruptedException unavailable) {
            if (unavailable instanceof InterruptedException) {
              Thread.currentThread().interrupt();
            }
          }
        }
        Integer requested = _concurrency.requestedClusterInterBrokerPartitionMovementConcurrency();
        values.put(SettingKey.globalC(), SettingValue.local(requested == null ? null : requested.toString()));
        _flags.snapshot().forEach((name, enabled) -> values.put(SettingKey.flag(name), SettingValue.local(enabled.toString())));
        return new ControlSnapshot(values, _concurrency.maxClusterInterBrokerPartitionMovements(),
            values.keySet().stream().filter(SettingKey::isConfig).count() == resources.size() * 2L);
      });
    }

    @Override
    public CompletableFuture<Void> write(Map<SettingKey, SettingValue> changes, Duration timeout) {
      SettingValue requested = changes.get(SettingKey.globalC());
      if (requested != null && requested.value() != null) {
        int target = Integer.parseInt(requested.value());
        if (target <= 0 || target > _concurrency.clusterMovementConcurrency()) {
          return CompletableFuture.failedFuture(new IllegalArgumentException("global concurrency exceeds its positive hard bound"));
        }
      }
      Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
      changes.forEach((key, value) -> {
        if (key.isConfig()) {
          configs.computeIfAbsent(resource(key), ignored -> new ArrayList<>()).add(new AlterConfigOp(
              new ConfigEntry(key.name(), value.dynamic() ? value.value() : null),
              value.dynamic() ? AlterConfigOp.OpType.SET : AlterConfigOp.OpType.DELETE));
        }
      });
      List<CompletableFuture<?>> completions = new ArrayList<>();
      if (!configs.isEmpty()) {
        recordAttempt(configs);
        AlterConfigsResult apiResult;
        try {
          apiResult = _admin.incrementalAlterConfigs(configs);
        } catch (RuntimeException failure) {
          recordSynchronousFailure();
          throw failure;
        }
        apiResult.values().values().forEach(future -> completions.add(bridge(future, true)));
        // Observe Kafka futures separately: a local-C failure/timeout must not change API completion counts.
        CompletableFuture<Void> apiCompletion = CompletableFuture.allOf(completions.toArray(CompletableFuture<?>[]::new))
            .whenComplete((ignored, failure) -> recordAsyncOutcome(failure));
        completions.add(apiCompletion);
      }
      try {
        changes.forEach((key, value) -> {
          if (key.kind() == SettingKind.GLOBAL_C) {
            _concurrency.setClusterInterBrokerPartitionMovementConcurrency(value.value() == null ? null : Integer.valueOf(value.value()));
          } else if (key.kind() == SettingKind.FLAG) {
            _flags.set(key.name(), Boolean.parseBoolean(value.value()));
          }
        });
      } catch (RuntimeException partial) {
        completions.add(CompletableFuture.failedFuture(partial));
      }
      return CompletableFuture.allOf(completions.toArray(CompletableFuture<?>[]::new))
          .orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    private <T> CompletableFuture<T> bridge(KafkaFuture<T> future, boolean write) {
      _requests.add(future);
      if (write) {
        _unsettled.add(future);
      }
      CompletableFuture<T> result = new CompletableFuture<>();
      future.whenComplete((value, failure) -> {
        _requests.remove(future);
        if (write && definitivelySettled(failure) && !future.isCancelled()) {
          _unsettled.remove(future);
        }
        if (failure == null) {
          result.complete(value);
        } else {
          result.completeExceptionally(failure);
        }
      });
      return result;
    }

    private static boolean definitivelySettled(Throwable failure) {
      if (failure == null) {
        return true;
      }
      boolean explicitRejection = false;
      for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
        if (cause instanceof org.apache.kafka.common.errors.RetriableException) {
          return false;
        }
        explicitRejection |= cause instanceof org.apache.kafka.common.errors.ApiException;
      }
      return explicitRejection;
    }

    @Override
    public boolean hasUnsettledWrites() {
      return !_unsettled.isEmpty();
    }

    @Override
    public void cancelPending() {
      _requests.forEach(future -> future.cancel(true));
    }

    private static ConfigResource resource(SettingKey key) {
      return new ConfigResource(key.kind() == SettingKind.BROKER ? ConfigResource.Type.BROKER : ConfigResource.Type.TOPIC, key.entity());
    }
  }
}
