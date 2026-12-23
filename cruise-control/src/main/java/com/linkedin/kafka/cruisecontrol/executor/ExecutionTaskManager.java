/*
 * Copyright 2017 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.executor;

import com.codahale.metrics.MetricRegistry;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.executor.concurrency.ExecutionConcurrencyManager;
import com.linkedin.kafka.cruisecontrol.executor.recovery.AsyncRecoveryProgressSampler;
import com.linkedin.kafka.cruisecontrol.executor.strategy.ReplicaMovementStrategy;
import com.linkedin.kafka.cruisecontrol.executor.strategy.StrategyOptions;
import java.util.Collection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.utils.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.linkedin.kafka.cruisecontrol.executor.ExecutionTask.TaskType;
import static com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskTracker.ExecutionTasksSummary;
/**
 * The class that helps track the execution status for the balancing.
 * It does the following things:
 * 1. Keep track of the in progress partition movements between each pair of source-destination disk or broker.
 * 2. When one partition movement finishes, it checks the involved brokers to see if we can run more partition movements.
 * We only keep track of the number of concurrent partition movements but not the sizes of the partitions.
 * Because the concurrent level determines how much impact the balancing process would have on the involved
 * brokers. And the size of partitions only affect how long the impact would last.
 *
 * The execution task manager is thread-safe.
 */
public class ExecutionTaskManager {
  private static final Logger LOG = LoggerFactory.getLogger(ExecutionTaskManager.class);
  private final Map<Integer, Integer> _inProgressInterBrokerReplicaMovementsByBrokerId;
  private final Map<Integer, Integer> _inProgressIntraBrokerReplicaMovementsByBrokerId;
  private final Set<TopicPartition> _inProgressPartitionsForInterBrokerMovement;
  private final ExecutionTaskTracker _executionTaskTracker;
  private final ExecutionTaskPlanner _executionTaskPlanner;
  private final ExecutionConcurrencyManager _executionConcurrencyManager;
  private final Set<Integer> _brokersToSkipConcurrencyCheck;
  private boolean _isKafkaAssignerMode;
  private volatile Integer _confirmedCoordinatedAdmission;
  private volatile CoordinatedTaskEvents _coordinatedTaskEvents;
  private LongSupplier _coordinatedEventNanos;
  private long _coordinatedFirstTaskId = Long.MAX_VALUE;
  private long _coordinatedLastTaskId = Long.MIN_VALUE;

  /** ADMITTED is a CC gate/IN_PROGRESS transition, not a Kafka acknowledgement or physical copying. */
  public record CoordinatedTaskEvent(long sequence, long elapsedNanos, String kind, long taskId,
                                    String topic, int partition, int sourceBroker, List<Integer> targetBrokers,
                                    int activeBefore, int activeAfter, int actualManagerC, int confirmedAdmissionC,
                                    int effectiveAdmissionC) {
    public CoordinatedTaskEvent {
      targetBrokers = List.copyOf(targetBrokers);
    }
  }

  public enum CoordinatedStopCause { USER_REQUEST, INTERNAL }

  /** Same execution-local CC clock as task transitions; beforeSequence is the exclusive pre-stop frontier. */
  public record CoordinatedStopMark(long elapsedNanos, long beforeSequence, CoordinatedStopCause cause) { }

  /** Bounded diagnostic tail; a collector must retain sequence zero through the finalized frontier to claim completeness. */
  public record CoordinatedTaskEvents(int schemaVersion, String executionId, String clockId, long monotonicOriginNanos,
                                     long firstRetainedSequence, long nextSequence, long droppedEvents,
                                     boolean truncated, boolean finalized, List<CoordinatedTaskEvent> events,
                                     Integer currentManagerC, Integer currentConfirmedAdmissionC, CoordinatedStopMark stopMark) {
    public CoordinatedTaskEvents {
      events = List.copyOf(events);
    }

    /** Preserve callers which supplied current cap diagnostics before stop marks were added. */
    public CoordinatedTaskEvents(int schemaVersion, String executionId, String clockId, long monotonicOriginNanos,
                                 long firstRetainedSequence, long nextSequence, long droppedEvents,
                                 boolean truncated, boolean finalized, List<CoordinatedTaskEvent> events,
                                 Integer currentManagerC, Integer currentConfirmedAdmissionC) {
      this(schemaVersion, executionId, clockId, monotonicOriginNanos, firstRetainedSequence, nextSequence, droppedEvents,
          truncated, finalized, events, currentManagerC, currentConfirmedAdmissionC, null);
    }

    /** Preserve callers which only supplied the immutable transition tail. */
    public CoordinatedTaskEvents(int schemaVersion, String executionId, String clockId, long monotonicOriginNanos,
                                 long firstRetainedSequence, long nextSequence, long droppedEvents,
                                 boolean truncated, boolean finalized, List<CoordinatedTaskEvent> events) {
      this(schemaVersion, executionId, clockId, monotonicOriginNanos, firstRetainedSequence, nextSequence, droppedEvents,
          truncated, finalized, events, null, null, null);
    }
  }

  /**
   * The constructor of The Execution task manager.
   *
   * @param adminClient The adminClient use to query logdir information of replicas.
   * @param dropwizardMetricRegistry The metric registry that holds all the metrics for monitoring Cruise Control.
   * @param time The time object to get the time.
   * @param config config object that holds all Kafka Cruise control related configs
   */
  public ExecutionTaskManager(AdminClient adminClient,
                              MetricRegistry dropwizardMetricRegistry,
                              Time time,
                              KafkaCruiseControlConfig config) {
    _inProgressInterBrokerReplicaMovementsByBrokerId = new HashMap<>();
    _inProgressIntraBrokerReplicaMovementsByBrokerId = new HashMap<>();
    _inProgressPartitionsForInterBrokerMovement = new HashSet<>();
    _executionTaskTracker = new ExecutionTaskTracker(dropwizardMetricRegistry, time);
    _executionTaskPlanner = new ExecutionTaskPlanner(adminClient, config, time);
    _executionConcurrencyManager = new ExecutionConcurrencyManager(config);
    _brokersToSkipConcurrencyCheck = new HashSet<>();
    _isKafkaAssignerMode = false;
  }

  public ExecutionConcurrencyManager getExecutionConcurrencyManager() {
    return _executionConcurrencyManager;
  }

  /**
   * @return A list of execution tasks that move the replicas cross brokers.
   */
  public synchronized List<ExecutionTask> getInterBrokerReplicaMovementTasks() {
    Map<Integer, Integer> brokersReadyForReplicaMovement = brokersReadyForReplicaMovement(_inProgressInterBrokerReplicaMovementsByBrokerId,
                                                                                          ConcurrencyType.INTER_BROKER_REPLICA);
    return _executionTaskPlanner.getInterBrokerReplicaMovementTasks(
        brokersReadyForReplicaMovement, _inProgressPartitionsForInterBrokerMovement,
        _confirmedCoordinatedAdmission == null ? _executionConcurrencyManager.maxClusterInterBrokerPartitionMovements()
            : Math.min(_confirmedCoordinatedAdmission, _executionConcurrencyManager.maxClusterInterBrokerPartitionMovements()));
  }

  /** Fence admission until the initial V2 profile is confirmed. */
  public synchronized void enableCoordinatedAdmission() {
    _confirmedCoordinatedAdmission = 0;
  }

  /**
   * Permit only the cap confirmed by the actuator; lower actual caps remain effective immediately.
   * @param concurrency the confirmed global inter-broker cap
   */
  public synchronized void confirmCoordinatedAdmission(int concurrency) {
    if (_confirmedCoordinatedAdmission == null || concurrency <= 0
        || concurrency > _executionConcurrencyManager.clusterMovementConcurrency()) {
      throw new IllegalArgumentException("an enabled V2 scope and positive bounded admission are required");
    }
    _confirmedCoordinatedAdmission = concurrency;
  }

  /** Remove the V2 gate only after verified cleanup, returning to stock admission semantics. */
  public synchronized void disableCoordinatedAdmission() {
    finalizeCoordinatedTaskEvents();
    _confirmedCoordinatedAdmission = null;
  }

  /**
   * Read actual global C without TaskManager locking or I/O; no task event is generated by a read.
   * @return the immutable tail with current owned global caps, or unknown caps after finalization or a concurrent scope change
   */
  public CoordinatedTaskEvents coordinatedTaskEvents() {
    for (int attempt = 0; attempt < 2; attempt++) {
      var current = _coordinatedTaskEvents;
      if (current == null || current.finalized()) {
        return current;
      }
      synchronized (_executionConcurrencyManager) {
        int actual = _executionConcurrencyManager.maxClusterInterBrokerPartitionMovements();
        Integer confirmed = _confirmedCoordinatedAdmission;
        if (_coordinatedTaskEvents != current || !Objects.equals(confirmed, _confirmedCoordinatedAdmission)) {
          continue;
        }
        if (confirmed == null) {
          return current;
        }
        return new CoordinatedTaskEvents(current.schemaVersion(), current.executionId(), current.clockId(), current.monotonicOriginNanos(),
            current.firstRetainedSequence(), current.nextSequence(), current.droppedEvents(), current.truncated(), current.finalized(),
            current.events(), actual, confirmed, current.stopMark());
      }
    }
    // The stored tail carries unknown current caps: never attach another scope's C after repeated races.
    return _coordinatedTaskEvents;
  }

  /**
   * Start only after the whole plan is registered and before its first admission.
   * @param executionId the V2 operation identity
   * @param originNanos the coordinator's unchanged System.nanoTime origin
   * @param elapsedNanos the same execution-local elapsed clock used by actions and progress
   */
  synchronized void beginCoordinatedTaskEvents(String executionId, long originNanos, LongSupplier elapsedNanos) {
    if (_confirmedCoordinatedAdmission == null || executionId == null || executionId.isBlank()) {
      throw new IllegalStateException("An enabled V2 execution identity is required for task diagnostics");
    }
    if (_coordinatedTaskEvents != null && !_coordinatedTaskEvents.finalized()) {
      throw new IllegalStateException("The preceding task diagnostic scope has not been finalized");
    }
    _coordinatedEventNanos = Objects.requireNonNull(elapsedNanos);
    var ids = _executionTaskPlanner.remainingInterBrokerReplicaMovements().stream().mapToLong(ExecutionTask::executionId).summaryStatistics();
    _coordinatedFirstTaskId = ids.getMin();
    _coordinatedLastTaskId = ids.getMax();
    _coordinatedTaskEvents = new CoordinatedTaskEvents(1, executionId, executionId + ":coordinated", originNanos,
        0, 0, 0, false, false, List.of());
  }

  /**
   * Publish once under the same monitor as task transitions and the successful Executor stop CAS.
   * An inactive, foreign or already marked scope cannot acquire or replace a boundary.
   * @param executionId the reservation owning the current diagnostic scope
   * @param cause the cause of the winning Executor stop request
   * @return whether the first stop boundary was recorded for this scope
   */
  synchronized boolean recordCoordinatedStop(String executionId, CoordinatedStopCause cause) {
    var current = _coordinatedTaskEvents;
    if (current == null || current.finalized() || _coordinatedEventNanos == null
        || !current.executionId().equals(executionId) || current.stopMark() != null) {
      return false;
    }
    var mark = new CoordinatedStopMark(_coordinatedEventNanos.getAsLong(), current.nextSequence(), Objects.requireNonNull(cause));
    _coordinatedTaskEvents = new CoordinatedTaskEvents(1, current.executionId(), current.clockId(), current.monotonicOriginNanos(),
        current.firstRetainedSequence(), current.nextSequence(), current.droppedEvents(), current.truncated(), false,
        current.events(), null, null, mark);
    return true;
  }

  private void finalizeCoordinatedTaskEvents() {
    var current = _coordinatedTaskEvents;
    if (current != null && !current.finalized()) {
      _coordinatedTaskEvents = new CoordinatedTaskEvents(1, current.executionId(), current.clockId(), current.monotonicOriginNanos(),
          current.firstRetainedSequence(), current.nextSequence(), current.droppedEvents(), current.truncated(), true, current.events(),
          null, null, current.stopMark());
      _coordinatedEventNanos = null;
    }
  }

  private int coordinatedActiveCount() {
    return _coordinatedEventNanos == null ? 0 : inExecutionTasks(Set.of(TaskType.INTER_BROKER_REPLICA_ACTION)).size();
  }

  private void recordCoordinatedTaskEvent(ExecutionTask task, String kind, int activeBefore) {
    var current = _coordinatedTaskEvents;
    if (_coordinatedEventNanos == null || current == null || current.finalized()
        || task.type() != TaskType.INTER_BROKER_REPLICA_ACTION
        || task.executionId() < _coordinatedFirstTaskId || task.executionId() > _coordinatedLastTaskId) {
      return;
    }
    int actual = _executionConcurrencyManager.maxClusterInterBrokerPartitionMovements();
    int confirmed = _confirmedCoordinatedAdmission == null ? 0 : _confirmedCoordinatedAdmission;
    var proposal = task.proposal();
    var event = new CoordinatedTaskEvent(current.nextSequence(), _coordinatedEventNanos.getAsLong(), kind, task.executionId(),
        proposal.topicPartition().topic(), proposal.topicPartition().partition(), proposal.oldLeader().brokerId(),
        proposal.replicasToAdd().stream().map(replica -> replica.brokerId()).sorted().toList(), activeBefore, coordinatedActiveCount(),
        actual, confirmed, Math.min(actual, confirmed));
    List<CoordinatedTaskEvent> events = new ArrayList<>(current.events());
    events.add(event);
    if (events.size() > 64) {
      events.remove(0);
    }
    long next = current.nextSequence() + 1;
    long dropped = next - events.size();
    _coordinatedTaskEvents = new CoordinatedTaskEvents(1, current.executionId(), current.clockId(), current.monotonicOriginNanos(),
        events.get(0).sequence(), next, dropped, dropped > 0, false, events, null, null, current.stopMark());
  }

  /**
   * Select and count a batch atomically with respect to backend global-C updates.
   * @return admitted tasks already marked in progress; active tasks are never cancelled here
   */
  public synchronized List<ExecutionTask> getAndMarkCoordinatedInterBrokerTasks() {
    if (_confirmedCoordinatedAdmission == null) {
      throw new IllegalStateException("coordinated admission has not been enabled");
    }
    synchronized (_executionConcurrencyManager) {
      List<ExecutionTask> tasks = getInterBrokerReplicaMovementTasks();
      markTasksInProgress(tasks);
      return tasks;
    }
  }

  /**
   * Detach all remaining geometry under the task lock; the worker retains no mutable ExecutionTask.
   * @param planId stable execution plan identity
   * @param cluster current cached metadata; no refresh or I/O is performed
   * @return immutable pending and active movement descriptors
   */
  public synchronized AsyncRecoveryProgressSampler.TaskSnapshot coordinatedTaskSnapshot(String planId, Cluster cluster) {
    Map<Long, ExecutionTask> tasks = new HashMap<>();
    _executionTaskPlanner.remainingInterBrokerReplicaMovements().forEach(task -> tasks.put(task.executionId(), task));
    inExecutionTasks(Set.of(TaskType.INTER_BROKER_REPLICA_ACTION)).forEach(task -> tasks.put(task.executionId(), task));
    List<AsyncRecoveryProgressSampler.Movement> movements = new ArrayList<>();
    for (ExecutionTask task : tasks.values()) {
      ExecutionProposal proposal = task.proposal();
      Node leader = cluster == null ? null : cluster.leaderFor(proposal.topicPartition());
      int source = leader != null && leader.id() >= 0 ? leader.id() : proposal.oldLeader().brokerId() >= 0
          ? proposal.oldLeader().brokerId() : proposal.oldReplicas().get(0).brokerId();
      List<Integer> targets = proposal.replicasToAdd().stream().map(replica -> replica.brokerId()).filter(broker -> broker != source).toList();
      Long estimated;
      try {
        estimated = Math.multiplyExact(proposal.interBrokerDataToMoveInMB(), 1024L * 1024);
      } catch (ArithmeticException overflow) {
        estimated = null;
      }
      boolean active = task.state() == ExecutionTaskState.IN_PROGRESS || task.state() == ExecutionTaskState.ABORTING;
      movements.add(new AsyncRecoveryProgressSampler.Movement(task.executionId(), proposal.topicPartition(), source, targets, estimated, active));
    }
    return new AsyncRecoveryProgressSampler.TaskSnapshot(planId, movements);
  }

  /**
   * Refresh priorities for tasks that are still pending.
   *
   * @param strategyOptions current cluster metadata
   */
  public synchronized void reorderPendingInterBrokerTasks(StrategyOptions strategyOptions) {
    _executionTaskPlanner.reorderPendingInterBrokerTasks(strategyOptions);
  }

  /**
   * @return A list of execution tasks that move the replicas cross disks of the same broker.
   */
  public synchronized List<ExecutionTask> getIntraBrokerReplicaMovementTasks() {
    Map<Integer, Integer> brokersReadyForReplicaMovement = brokersReadyForReplicaMovement(_inProgressIntraBrokerReplicaMovementsByBrokerId,
                                                                                          ConcurrencyType.INTRA_BROKER_REPLICA);
    return _executionTaskPlanner.getIntraBrokerReplicaMovementTasks(brokersReadyForReplicaMovement);
  }

  /**
   * Based on replica movement concurrency requirement and number of ongoing replica movements, calculate how many
   * new replica movements can be triggered on each broker.
   *
   * @param inProgressReplicaMovementsByBrokerId Number of ongoing replica movements in each broker.
   * @param concurrencyType The concurrency type for replica movement
   * @return A map of how many new replica movements can be triggered for each broker.
   */
  private Map<Integer, Integer> brokersReadyForReplicaMovement(Map<Integer, Integer> inProgressReplicaMovementsByBrokerId,
                                                               ConcurrencyType concurrencyType) {
    Map<Integer, Integer> readyBrokers = new HashMap<>();
    int unthrottledConcurrency = _executionConcurrencyManager.unthrottledConcurrency(inProgressReplicaMovementsByBrokerId.keySet(),
                                                                                     _brokersToSkipConcurrencyCheck);
    inProgressReplicaMovementsByBrokerId.forEach((brokerId, inProgressReplicaMovements) -> {
      int brokerConcurrency = _brokersToSkipConcurrencyCheck.contains(brokerId)
                              ? unthrottledConcurrency : _executionConcurrencyManager.getExecutionBrokerConcurrency(brokerId, concurrencyType);
      readyBrokers.put(brokerId, Math.max(0, brokerConcurrency - inProgressReplicaMovements));
    });

    return readyBrokers;
  }

  /**
   * @return A list of execution tasks that move the leadership.
   */
  public synchronized List<ExecutionTask> getLeadershipMovementTasks() {
    return _executionTaskPlanner.getLeadershipMovementTasks(_executionConcurrencyManager);
  }

  /**
   * Add a collection of execution proposals for execution. The method allows users to skip the concurrency check
   * on some given brokers. Notice that this method will replace the existing brokers that were in the concurrency
   * check privilege state with the new broker set.
   *
   * @param proposals the execution proposals to execute.
   * @param brokersToSkipConcurrencyCheck Brokers that do not need to be throttled when moving the partitions.
   * @param strategyOptions Strategy options to be used during application of a replica movement strategy.
   * @param replicaMovementStrategy The strategy used to determine the execution order of generated replica movement tasks.
   */
  public synchronized void addExecutionProposals(Collection<ExecutionProposal> proposals,
                                                 Collection<Integer> brokersToSkipConcurrencyCheck,
                                                 StrategyOptions strategyOptions,
                                                 ReplicaMovementStrategy replicaMovementStrategy) {
    _executionTaskPlanner.addExecutionProposals(proposals, strategyOptions, replicaMovementStrategy);
    for (ExecutionProposal p : proposals) {
      p.replicasToMoveBetweenDisksByBroker().keySet()
                                            .forEach(broker -> _inProgressIntraBrokerReplicaMovementsByBrokerId.putIfAbsent(broker, 0));
      _inProgressInterBrokerReplicaMovementsByBrokerId.putIfAbsent(p.oldLeader().brokerId(), 0);
      p.replicasToAdd().forEach(r -> _inProgressInterBrokerReplicaMovementsByBrokerId.putIfAbsent(r.brokerId(), 0));
    }
    // Set the execution mode for tasks.
    _executionTaskTracker.setExecutionMode(_isKafkaAssignerMode);

    // Populate the generated tasks to tracker to trace their execution.
    _executionTaskTracker.addTasksToTrace(_executionTaskPlanner.remainingInterBrokerReplicaMovements(), TaskType.INTER_BROKER_REPLICA_ACTION);
    _executionTaskTracker.addTasksToTrace(_executionTaskPlanner.remainingIntraBrokerReplicaMovements(), TaskType.INTRA_BROKER_REPLICA_ACTION);
    _executionTaskTracker.addTasksToTrace(_executionTaskPlanner.remainingLeadershipMovements(), TaskType.LEADER_ACTION);
    _brokersToSkipConcurrencyCheck.clear();
    if (brokersToSkipConcurrencyCheck != null) {
      _brokersToSkipConcurrencyCheck.addAll(brokersToSkipConcurrencyCheck);
    }
  }

  /**
   * Set the execution mode of the tasks to keep track of the ongoing execution mode via sensors.
   *
   * @param isKafkaAssignerMode {@code true} if kafka assigner mode, {@code false} otherwise.
   */
  public synchronized void setExecutionModeForTaskTracker(boolean isKafkaAssignerMode) {
    _isKafkaAssignerMode = isKafkaAssignerMode;
  }

  /**
   * Mark the given tasks as in progress. Tasks are executed homogeneously -- all tasks have the same balancing action.
   * @param tasks Execution tasks to mark.
   */
  public synchronized void markTasksInProgress(List<ExecutionTask> tasks) {
    for (ExecutionTask task : tasks) {
      int activeBefore = coordinatedActiveCount();
      _executionTaskTracker.markTaskState(task, ExecutionTaskState.IN_PROGRESS);
      switch (task.type()) {
        case INTER_BROKER_REPLICA_ACTION:
          _inProgressPartitionsForInterBrokerMovement.add(task.proposal().topicPartition());
          int oldLeader = task.proposal().oldLeader().brokerId();
          _inProgressInterBrokerReplicaMovementsByBrokerId.put(oldLeader,
                                                               _inProgressInterBrokerReplicaMovementsByBrokerId.get(oldLeader) + 1);
          task.proposal().replicasToAdd().forEach(
              r -> _inProgressInterBrokerReplicaMovementsByBrokerId.put(r.brokerId(),
                                                                        _inProgressInterBrokerReplicaMovementsByBrokerId.get(r.brokerId()) + 1));
          break;
        case INTRA_BROKER_REPLICA_ACTION:
          _inProgressIntraBrokerReplicaMovementsByBrokerId.put(task.brokerId(),
                                                               _inProgressIntraBrokerReplicaMovementsByBrokerId.get(task.brokerId()) + 1);
          break;
        default:
          break;
      }
      recordCoordinatedTaskEvent(task, "ADMITTED", activeBefore);
    }
  }

  /**
   * Mark the successful completion of a given task. In-progress execution will yield successful completion.
   * Aborting execution will yield Aborted completion.
   * @param task Execution task to mark.
   */
  public synchronized void markTaskDone(ExecutionTask task) {
    int activeBefore = coordinatedActiveCount();
    if (task.state() == ExecutionTaskState.IN_PROGRESS) {
      _executionTaskTracker.markTaskState(task, ExecutionTaskState.COMPLETED);
      completeTask(task);
      recordCoordinatedTaskEvent(task, "COMPLETED", activeBefore);
    } else if (task.state() == ExecutionTaskState.ABORTING) {
      _executionTaskTracker.markTaskState(task, ExecutionTaskState.ABORTED);
      completeTask(task);
      recordCoordinatedTaskEvent(task, "ABORTED", activeBefore);
    }
  }

  /**
   * Mark an in-progress task as aborting (1) if an error is encountered and (2) the rollback is possible.
   * @param task Execution task to mark.
   */
  public synchronized void markTaskAborting(ExecutionTask task) {
    if (task.state() == ExecutionTaskState.IN_PROGRESS) {
      int activeBefore = coordinatedActiveCount();
      _executionTaskTracker.markTaskState(task, ExecutionTaskState.ABORTING);
      recordCoordinatedTaskEvent(task, "ABORTING", activeBefore);
    }
  }

  /**
   * Mark an in-progress task as aborting (1) if an error is encountered and (2) the rollback is not possible.
   * @param task Execution task to mark.
   */
  public synchronized void markTaskDead(ExecutionTask task) {
    if (task.state() != ExecutionTaskState.DEAD) {
      int activeBefore = coordinatedActiveCount();
      _executionTaskTracker.markTaskState(task, ExecutionTaskState.DEAD);
      completeTask(task);
      recordCoordinatedTaskEvent(task, "DEAD", activeBefore);
    }
  }

  /**
   * Mark a given tasks as completed.
   * @param task Execution task to mark.
   */
  private void completeTask(ExecutionTask task) {
    switch (task.type()) {
      case INTER_BROKER_REPLICA_ACTION:
        _inProgressPartitionsForInterBrokerMovement.remove(task.proposal().topicPartition());
        int oldLeader = task.proposal().oldLeader().brokerId();
        _inProgressInterBrokerReplicaMovementsByBrokerId.put(oldLeader,
                                                             _inProgressInterBrokerReplicaMovementsByBrokerId.get(oldLeader) - 1);
        task.proposal()
            .replicasToAdd()
            .forEach(r -> _inProgressInterBrokerReplicaMovementsByBrokerId.put(r.brokerId(),
                          _inProgressInterBrokerReplicaMovementsByBrokerId.get(r.brokerId()) - 1));
        break;
      case INTRA_BROKER_REPLICA_ACTION:
        _inProgressIntraBrokerReplicaMovementsByBrokerId.put(task.brokerId(),
                                                             _inProgressIntraBrokerReplicaMovementsByBrokerId.get(task.brokerId()) - 1);
        break;
      default:
        // No-op for other type of task, i.e LEADER_ACTION.
        break;
    }
  }

  /**
   * @return Number of remaining inter broker partition movements.
   */
  public synchronized int numRemainingInterBrokerPartitionMovements() {
    return _executionTaskTracker.numRemainingInterBrokerPartitionMovements();
  }

  /**
   * @return Remaining inter broker data to move in MB.
   */
  public synchronized long remainingInterBrokerDataToMoveInMB() {
    return _executionTaskTracker.remainingInterBrokerDataToMoveInMB();
  }

  /**
   * @return Number of finished inter broker partition movements.
   */
  public synchronized int numFinishedInterBrokerPartitionMovements() {
    return _executionTaskTracker.numFinishedInterBrokerPartitionMovements();
  }

  /**
   * @return Finished inter broker data movement in MB.
   */
  public synchronized long finishedInterBrokerDataMovementInMB() {
    return _executionTaskTracker.finishedInterBrokerDataMovementInMB();
  }

  /**
   * @return The tasks that are {@link ExecutionTaskState#IN_PROGRESS} or {@link ExecutionTaskState#ABORTING} for all task types.
   */
  public synchronized Set<ExecutionTask> inExecutionTasks() {
    return inExecutionTasks(TaskType.cachedValues());
  }

  /**
   * @param types Task type.
   * @return The tasks that are {@link ExecutionTaskState#IN_PROGRESS} or {@link ExecutionTaskState#ABORTING} for the given task type.
   */
  public synchronized Set<ExecutionTask> inExecutionTasks(Collection<TaskType> types) {
    return _executionTaskTracker.inExecutionTasks(types);
  }

  /**
   * @return In execution inter broker data to move in MB.
   */
  public synchronized long inExecutionInterBrokerDataToMoveInMB() {
    return _executionTaskTracker.inExecutionInterBrokerDataMovementInMB();
  }

  /**
   * @return Number of remaining leadership movements.
   */
  public synchronized int numRemainingLeadershipMovements() {
    return _executionTaskTracker.numRemainingLeadershipMovements();
  }

  /**
   * @return Number of finished leadership movements.
   */
  public synchronized int numFinishedLeadershipMovements() {
    return _executionTaskTracker.numFinishedLeadershipMovements();
  }

  /**
   * @return Number of reamining intra broker partition movements.
   */
  public synchronized int numRemainingIntraBrokerPartitionMovements() {
    return _executionTaskTracker.numRemainingIntraBrokerPartitionMovements();
  }

  /**
   * @return Remaining intra broker data movement in MB.
   */
  public synchronized long remainingIntraBrokerDataToMoveInMB() {
    return _executionTaskTracker.remainingIntraBrokerDataToMoveInMB();
  }

  /**
   * @return Number of finished intra broker partition movements.
   */
  public synchronized int numFinishedIntraBrokerPartitionMovements() {
    return _executionTaskTracker.numFinishedIntraBrokerPartitionMovements();
  }

  /**
   * @return Finished intra broker data to move in MB.
   */
  public synchronized long finishedIntraBrokerDataToMoveInMB() {
    return _executionTaskTracker.finishedIntraBrokerDataToMoveInMB();
  }

  /**
   * @return In execution intra broker data movement in MB.
   */
  public long inExecutionIntraBrokerDataMovementInMB() {
    return _executionTaskTracker.inExecutionIntraBrokerDataMovementInMB();
  }

  /**
   * Clear the cached task manager state.
   */
  public synchronized void clear() {
    finalizeCoordinatedTaskEvents();
    _brokersToSkipConcurrencyCheck.clear();
    _inProgressInterBrokerReplicaMovementsByBrokerId.clear();
    _inProgressIntraBrokerReplicaMovementsByBrokerId.clear();
    _inProgressPartitionsForInterBrokerMovement.clear();
    _executionTaskPlanner.clear();
    _executionTaskTracker.clear();
  }

  /**
   * Set task tracker state in case the ongoing execution is requested to be stopped.
   */
  public synchronized void setStopRequested() {
    _executionTaskTracker.setStopRequested();
  }

  /**
   * Get the execution tasks summary.
   *
   * @param taskTypesToGetFullList Task types to get full list.
   * @return The execution tasks summary.
   */
  public synchronized ExecutionTasksSummary getExecutionTasksSummary(Set<TaskType> taskTypesToGetFullList) {
    return _executionTaskTracker.getExecutionTasksSummary(taskTypesToGetFullList);
  }
}
