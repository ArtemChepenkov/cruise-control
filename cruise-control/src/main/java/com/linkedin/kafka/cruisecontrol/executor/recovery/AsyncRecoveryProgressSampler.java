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

import java.time.Duration;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/** Independently samples queued and active movement backlog without blocking control readers. */
public final class AsyncRecoveryProgressSampler implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(AsyncRecoveryProgressSampler.class);
  private final Object _lifecycle = new Object();
  private final MeasurementSource _source;
  private final long _periodNanos;
  private final LongSupplier _nanos;
  private final ScheduledExecutorService _worker;
  private final AtomicBoolean _sampling = new AtomicBoolean();
  private final AtomicReference<ProgressSnapshot> _latest = new AtomicReference<>();
  private TaskSnapshot _tasks;
  private List<Topology> _topology = List.of();
  private long _generation;
  private boolean _started;
  private boolean _closed;

  /**
   * Create a Kafka-backed sampler; the borrowed admin client is not closed by this sampler.
   *
   * @param admin the existing Cruise Control Kafka admin client
   * @param period the delay between completed measurements
   * @param nanos the monotonic clock shared with the execution coordinator
   */
  public AsyncRecoveryProgressSampler(Admin admin, Duration period, LongSupplier nanos) {
    this(new KafkaMeasurementSource(admin), period, nanos);
  }

  /**
   * Create a sampler with an injectable measurement source.
   *
   * @param source the blocking measurement adapter, invoked only by the worker
   * @param period the positive sampling delay
   * @param nanos the monotonic execution clock
   */
  public AsyncRecoveryProgressSampler(MeasurementSource source, Duration period, LongSupplier nanos) {
    _source = Objects.requireNonNull(source);
    _nanos = Objects.requireNonNull(nanos);
    if (period == null || period.isNegative() || period.isZero()) {
      throw new IllegalArgumentException("progress sampling period must be positive");
    }
    try {
      _periodNanos = period.toNanos();
    } catch (ArithmeticException invalid) {
      throw new IllegalArgumentException("progress sampling period must fit in monotonic nanoseconds", invalid);
    }
    _worker = Executors.newSingleThreadScheduledExecutor(action -> {
      Thread thread = new Thread(action, "recovery-progress-sampler");
      thread.setDaemon(true);
      return thread;
    });
  }

  /**
   * Publish a detached task snapshot captured under the executor's task lock.
   *
   * @param tasks the immutable descriptors for the remaining plan
   */
  public void publishTasks(TaskSnapshot tasks) {
    Objects.requireNonNull(tasks);
    List<Topology> topology = tasks.movements().stream().map(Topology::of)
        .sorted(Comparator.comparingLong(Topology::taskId)).toList();
    synchronized (_lifecycle) {
      if (_closed) {
        throw new IllegalStateException("progress sampler is closed");
      }
      if (_tasks == null || !_tasks.planId().equals(tasks.planId()) || !_topology.equals(topology)) {
        _generation++;
        _latest.set(null);
      }
      _tasks = tasks;
      _topology = topology;
    }
  }

  /** Start the worker; repeated starts do not allocate another writer. */
  public void start() {
    synchronized (_lifecycle) {
      if (_closed) {
        throw new IllegalStateException("progress sampler is closed");
      }
      if (!_started) {
        _started = true;
        _worker.scheduleWithFixedDelay(this::sampleOnce, 0, _periodNanos, TimeUnit.NANOSECONDS);
      }
    }
  }

  /** @return the last immutable result, or null before a compatible measurement has completed */
  public ProgressSnapshot latest() {
    return _latest.get();
  }

  void sampleOnce() {
    if (!_sampling.compareAndSet(false, true)) {
      return;
    }
    try {
      TaskSnapshot tasks;
      long generation;
      synchronized (_lifecycle) {
        if (_closed || _tasks == null) {
          return;
        }
        tasks = _tasks;
        generation = _generation;
      }
      // Use query start conservatively: a slow response must not look newly measured.
      long sampledNanos = _nanos.getAsLong();
      Backlog backlog;
      try {
        backlog = Objects.requireNonNull(_source.sample(tasks));
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      } catch (Exception unavailable) {
        LOG.debug("Recovery progress is unavailable for {}", tasks.planId(), unavailable);
        backlog = new Backlog(null, false);
      }
      synchronized (_lifecycle) {
        if (_closed || _generation != generation) {
          return;
        }
        ProgressSnapshot previous = _latest.get();
        if (previous != null && previous.measured() != backlog.measured()) {
          // Persist discontinuity even if the coordinator misses the lower-quality cache entry.
          _generation++;
        }
        Double progress = null;
        if (previous != null && previous.measured() && backlog.measured()
            && sampledNanos > previous.sampledNanos()) {
          progress = (previous.remainingBytes() - backlog.remainingBytes()) * 1_000_000_000.0
              / (sampledNanos - previous.sampledNanos());
        }
        int active = (int) _tasks.movements().stream().filter(Movement::active).count();
        _latest.set(new ProgressSnapshot(backlog.remainingBytes(), progress, backlog.measured(), sampledNanos,
            _tasks.planId() + ":" + _generation, active, _tasks.movements().size() - active));
      }
    } finally {
      _sampling.set(false);
    }
  }

  @Override
  public void close() {
    synchronized (_lifecycle) {
      if (_closed) {
        return;
      }
      _closed = true;
      _generation++;
    }
    _worker.shutdownNow();
    _source.close();
  }

  /** Detached movement geometry and a nullable planner fallback; no mutable execution task is retained. */
  public record Movement(long taskId, TopicPartition partition, int sourceBroker, List<Integer> targetBrokers,
                         Long estimatedRemainingBytes, boolean active) {
    public Movement {
      Objects.requireNonNull(partition);
      targetBrokers = List.copyOf(targetBrokers);
      if (taskId < 0 || sourceBroker < 0
          || targetBrokers.stream().anyMatch(broker -> broker < 0 || broker == sourceBroker)
          || targetBrokers.stream().distinct().count() != targetBrokers.size()
          || estimatedRemainingBytes != null && estimatedRemainingBytes < 0) {
        throw new IllegalArgumentException("movement requires valid identity, distinct targets and a non-negative fallback");
      }
      targetBrokers = targetBrokers.stream().sorted().toList();
    }
  }

  /** All remaining tasks, including queued work; role changes do not replace the plan identity. */
  public record TaskSnapshot(String planId, List<Movement> movements) {
    public TaskSnapshot {
      movements = List.copyOf(movements);
      if (planId == null || planId.isBlank()
          || movements.stream().map(Movement::taskId).distinct().count() != movements.size()) {
        throw new IllegalArgumentException("task snapshot requires a plan ID and distinct task IDs");
      }
    }
  }

  /** Cached net backlog, measured quality and task admission; null values represent unavailable information. */
  public record ProgressSnapshot(Long remainingBytes, Double netBytesPerSecond, boolean measured,
                                 long sampledNanos, String taskGroupId, int active, int pending) { }

  /** One full-plan measurement; an estimate anywhere makes the complete backlog estimated. */
  public record Backlog(Long remainingBytes, boolean measured) {
    public Backlog {
      if (remainingBytes == null ? measured : remainingBytes < 0) {
        throw new IllegalArgumentException("backlog must be non-negative, and unavailable bytes cannot be measured");
      }
    }
  }

  /** Blocking adapters are isolated from the coordinator; close must cancel owned requests without closing shared clients. */
  @FunctionalInterface
  public interface MeasurementSource extends AutoCloseable {
    /**
     * Read remaining bytes for every detached movement.
     *
     * @param tasks the immutable task snapshot
     * @return complete remaining bytes and their measurement quality
     * @throws Exception if collection fails
     */
    Backlog sample(TaskSnapshot tasks) throws Exception;

    @Override
    default void close() {
      // Injectable pure sources do not own resources.
    }
  }

  /** Role-independent identity used to distinguish new plans from admission changes. */
  private record Topology(long taskId, TopicPartition partition, int sourceBroker, List<Integer> targets) {
    static Topology of(Movement movement) {
      return new Topology(movement.taskId(), movement.partition(), movement.sourceBroker(), movement.targetBrokers());
    }
  }

  private static final class KafkaMeasurementSource implements MeasurementSource {
    private final Admin _admin;
    private final Object _requests = new Object();
    private List<KafkaFuture<Map<String, LogDirDescription>>> _inFlight = List.of();
    private boolean _closed;

    KafkaMeasurementSource(Admin admin) {
      _admin = Objects.requireNonNull(admin);
    }

    @Override
    public Backlog sample(TaskSnapshot tasks) throws InterruptedException {
      if (tasks.movements().stream().allMatch(movement -> movement.targetBrokers().isEmpty())) {
        return new Backlog(0L, true);
      }
      Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> descriptions;
      try {
        Set<Integer> brokers = new HashSet<>();
        for (Movement movement : tasks.movements()) {
          if (!movement.targetBrokers().isEmpty()) {
            brokers.add(movement.sourceBroker());
            brokers.addAll(movement.targetBrokers());
          }
        }
        descriptions = _admin.describeLogDirs(brokers).descriptions();
        synchronized (_requests) {
          if (_closed) {
            descriptions.values().forEach(future -> future.cancel(true));
            return new Backlog(null, false);
          }
          _inFlight = List.copyOf(descriptions.values());
        }
        KafkaFuture.allOf(descriptions.values().toArray(KafkaFuture<?>[]::new)).get(5, TimeUnit.SECONDS);
      } catch (ExecutionException | TimeoutException | KafkaException unavailable) {
        cancelRequests();
        return fallback(tasks);
      } catch (InterruptedException interrupted) {
        cancelRequests();
        throw interrupted;
      }
      long remaining = 0;
      boolean measured = true;
      try {
        for (Movement movement : tasks.movements()) {
          Long movementBytes = measuredMovement(descriptions, movement);
          if (movementBytes == null) {
            measured = false;
            movementBytes = movement.estimatedRemainingBytes();
          }
          if (movementBytes == null) {
            return new Backlog(null, false);
          }
          remaining = Math.addExact(remaining, movementBytes);
        }
        return new Backlog(remaining, measured);
      } catch (ExecutionException | KafkaException unavailable) {
        return fallback(tasks);
      } catch (ArithmeticException overflow) {
        return new Backlog(null, false);
      } finally {
        synchronized (_requests) {
          _inFlight = List.of();
        }
      }
    }

    private static Long measuredMovement(Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> descriptions,
                                         Movement movement) throws ExecutionException, InterruptedException {
      if (movement.targetBrokers().isEmpty()) {
        return 0L;
      }
      Long source = replicaSize(descriptions.get(movement.sourceBroker()), movement.partition(), false);
      if (source == null) {
        return null;
      }
      long remaining = 0;
      for (Integer broker : movement.targetBrokers()) {
        Long target = replicaSize(descriptions.get(broker), movement.partition(), !movement.active());
        if (target == null) {
          return null;
        }
        remaining = Math.addExact(remaining, Math.max(0, source - target));
      }
      return remaining;
    }

    private static Long replicaSize(KafkaFuture<Map<String, LogDirDescription>> future, TopicPartition partition,
                                    boolean missingIsZero) throws ExecutionException, InterruptedException {
      if (future == null) {
        return null;
      }
      Map<String, LogDirDescription> directories = future.get();
      if (directories.isEmpty() || directories.values().stream().anyMatch(directory -> directory.error() != null)) {
        return null;
      }
      for (LogDirDescription directory : directories.values()) {
        ReplicaInfo replica = directory.replicaInfos().get(partition);
        if (replica != null && !replica.isFuture()) {
          return replica.size() < 0 ? null : replica.size();
        }
      }
      return missingIsZero ? 0L : null;
    }

    private static Backlog fallback(TaskSnapshot tasks) {
      long remaining = 0;
      try {
        for (Movement movement : tasks.movements()) {
          if (movement.targetBrokers().isEmpty()) {
            continue;
          }
          if (movement.estimatedRemainingBytes() == null) {
            return new Backlog(null, false);
          }
          remaining = Math.addExact(remaining, movement.estimatedRemainingBytes());
        }
        return new Backlog(remaining, false);
      } catch (ArithmeticException overflow) {
        return new Backlog(null, false);
      }
    }

    private void cancelRequests() {
      synchronized (_requests) {
        _inFlight.forEach(future -> future.cancel(true));
        _inFlight = List.of();
      }
    }

    @Override
    public void close() {
      synchronized (_requests) {
        _closed = true;
        cancelRequests();
      }
    }
  }
}
