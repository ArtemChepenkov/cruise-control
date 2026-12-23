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

package com.linkedin.kafka.cruisecontrol.executor;

import com.codahale.metrics.MetricRegistry;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import com.linkedin.kafka.cruisecontrol.executor.strategy.StrategyOptions;
import com.linkedin.kafka.cruisecontrol.model.ReplicaPlacementInfo;
import com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlOwnershipException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import com.linkedin.kafka.cruisecontrol.executor.concurrency.ExecutionConcurrencyManager;
import com.linkedin.kafka.cruisecontrol.monitor.LoadMonitor;
import com.linkedin.kafka.cruisecontrol.common.TopicMinIsrCache;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListPartitionReassignmentsResult;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.Test;
import org.easymock.EasyMock;

import static org.junit.Assert.*;


/** Actual admission uses confirmed C; increases can launch work without completing an old task first. */
public class ExecutorCoordinatedRecoveryTest {
  @Test
  public void testUserStopWinningCasPublishesBoundaryBeforeDeadAndRepeatedStopCannotReplaceIt() throws Exception {
    Fixture f = new Fixture();
    f._manager.enableCoordinatedAdmission();
    java.util.concurrent.atomic.AtomicLong elapsed = new java.util.concurrent.atomic.AtomicLong(10);
    f._manager.beginCoordinatedTaskEvents("owner", 1234, elapsed::get);
    f._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(1);
    f._manager.confirmCoordinatedAdmission(1);
    var task = f._manager.getAndMarkCoordinatedInterBrokerTasks().get(0);
    Executor executor = stopFixture(f._manager);
    elapsed.set(20);
    executor.userTriggeredStopExecution(false);
    var mark = f._manager.coordinatedTaskEvents().stopMark();
    assertNotNull(mark);
    assertEquals(ExecutionTaskManager.CoordinatedStopCause.USER_REQUEST, mark.cause());
    assertEquals(1, mark.beforeSequence());
    assertEquals(20, mark.elapsedNanos());
    elapsed.set(30);
    executor.userTriggeredStopExecution(false);
    var internal = Executor.class.getDeclaredMethod("requestCoordinatedStop");
    internal.setAccessible(true);
    assertEquals(false, internal.invoke(executor));
    f._manager.markTaskDead(task);
    var events = f._manager.coordinatedTaskEvents();
    assertEquals(mark, events.stopMark());
    assertEquals("DEAD", events.events().get(1).kind());
    assertEquals(mark.beforeSequence(), events.events().get(1).sequence());
    f._manager.disableCoordinatedAdmission();
    f._manager.clear();
    assertEquals(mark, f._manager.coordinatedTaskEvents().stopMark());
  }

  @Test
  public void testInternalStopCannotBeRelabelledByLaterUserStop() throws Exception {
    Fixture f = new Fixture();
    f._manager.enableCoordinatedAdmission();
    f._manager.beginCoordinatedTaskEvents("owner", 1234, () -> 20);
    Executor executor = stopFixture(f._manager);
    var internal = Executor.class.getDeclaredMethod("requestCoordinatedStop");
    internal.setAccessible(true);
    assertEquals(true, internal.invoke(executor));
    executor.userTriggeredStopExecution(false);
    assertNotNull(f._manager.coordinatedTaskEvents().stopMark());
    assertEquals(ExecutionTaskManager.CoordinatedStopCause.INTERNAL, f._manager.coordinatedTaskEvents().stopMark().cause());
    assertEquals(0, f._manager.coordinatedTaskEvents().stopMark().beforeSequence());
  }

  @Test
  public void testDeadTransitionCannotOvertakeWinningStopCasPublication() throws Exception {
    Fixture f = new Fixture();
    f._manager.enableCoordinatedAdmission();
    f._manager.beginCoordinatedTaskEvents("owner", 1234, () -> 10);
    f._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(1);
    f._manager.confirmCoordinatedAdmission(1);
    var task = f._manager.getAndMarkCoordinatedInterBrokerTasks().get(0);
    Executor executor = stopFixture(f._manager);
    CountDownLatch publishing = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch deadStarted = new CountDownLatch(1);
    field(f._manager, ExecutionTaskManager.class, "_coordinatedEventNanos", (java.util.function.LongSupplier) () -> {
      publishing.countDown();
      try {
        if (!release.await(5, TimeUnit.SECONDS)) {
          throw new AssertionError("stop publication was not released");
        }
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        throw new AssertionError(interrupted);
      }
      return 20;
    });
    var pool = Executors.newFixedThreadPool(2);
    try {
      var stop = pool.submit(() -> executor.userTriggeredStopExecution(false));
      assertTrue(publishing.await(5, TimeUnit.SECONDS));
      var signal = Executor.class.getDeclaredField("_stopSignal");
      signal.setAccessible(true);
      assertEquals(1, ((AtomicInteger) signal.get(executor)).get());
      var dead = pool.submit(() -> {
        deadStarted.countDown();
        f._manager.markTaskDead(task);
      });
      assertTrue(deadStarted.await(5, TimeUnit.SECONDS));
      assertFalse(dead.isDone());
      release.countDown();
      stop.get(5, TimeUnit.SECONDS);
      dead.get(5, TimeUnit.SECONDS);
      var ledger = f._manager.coordinatedTaskEvents();
      assertEquals(1, ledger.stopMark().beforeSequence());
      assertEquals("DEAD", ledger.events().get(1).kind());
      assertEquals(20, ledger.events().get(1).elapsedNanos());
    } finally {
      release.countDown();
      pool.shutdownNow();
    }
  }

  private static Executor stopFixture(ExecutionTaskManager manager) throws Exception {
    Executor executor = EasyMock.partialMockBuilder(Executor.class).addMockedMethod("hasOngoingExecution").createMock();
    field(executor, Executor.class, "_executionTaskManager", manager);
    field(executor, Executor.class, "_coordinatedReservationId", "owner");
    field(executor, Executor.class, "_uuid", "owner");
    field(executor, Executor.class, "_stopSignal", new AtomicInteger());
    field(executor, Executor.class, "_numExecutionStopped", new AtomicInteger());
    field(executor, Executor.class, "_numExecutionStoppedByUser", new AtomicInteger());
    field(executor, Executor.class, "_executionStoppedByUser", new java.util.concurrent.atomic.AtomicBoolean());
    EasyMock.replay(executor);
    return executor;
  }

  @Test
  public void testEnabledMinIsrStillStopsWhenStockMetricAdjustmentIsDisabled() throws Exception {
    Executor executor = EasyMock.partialMockBuilder(Executor.class).addMockedMethod("hasOngoingExecution").createMock();
    ExecutionTaskManager tasks = EasyMock.mock(ExecutionTaskManager.class);
    ExecutionConcurrencyManager concurrency = EasyMock.mock(ExecutionConcurrencyManager.class);
    LoadMonitor monitor = EasyMock.mock(LoadMonitor.class);
    TopicMinIsrCache cache = EasyMock.mock(TopicMinIsrCache.class);
    Fixture fixture = new Fixture();
    ExecutorState state = ExecutorState.operationInProgress(ExecutorState.State.INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS,
        fixture._manager.getExecutionTasksSummary(Set.of(ExecutionTask.TaskType.INTER_BROKER_REPLICA_ACTION)),
        fixture._manager.getExecutionConcurrencyManager().getExecutionConcurrencySummary(), "owner", "test", Set.of(), Set.of(), true);
    Node first = new Node(0, "localhost", 9092);
    Node second = new Node(1, "localhost", 9093);
    Cluster cluster = new Cluster("cluster", List.of(first, second),
        List.of(new PartitionInfo("topic", 0, first, new Node[]{first, second}, new Node[]{first})), Set.of(), Set.of());
    EasyMock.expect(tasks.getExecutionConcurrencyManager()).andReturn(concurrency);
    EasyMock.expect(monitor.kafkaCluster()).andReturn(cluster);
    EasyMock.expect(cache.minIsrWithTimeByTopic()).andReturn(java.util.Map.of("topic", new TopicMinIsrCache.MinIsrWithTime((short) 2, 0)));
    EasyMock.expect(tasks.recordCoordinatedStop("owner", ExecutionTaskManager.CoordinatedStopCause.INTERNAL)).andReturn(false);
    tasks.setStopRequested();
    EasyMock.replay(executor, tasks, concurrency, monitor, cache);
    field(executor, Executor.class, "_coordinatedReservationId", "owner");
    field(executor, Executor.class, "_executionTaskManager", tasks);
    field(executor, Executor.class, "_concurrencyAdjusterEnabled",
        new ConcurrentHashMap<>(java.util.Map.of(ConcurrencyType.INTER_BROKER_REPLICA, false)));
    AtomicInteger stopped = new AtomicInteger();
    field(executor, Executor.class, "_stopSignal", stopped);
    field(executor, Executor.class, "_numExecutionStopped", new AtomicInteger());
    field(executor, Executor.class, "_executorState", state);
    field(executor, Executor.class, "_topicMinIsrCache", cache);
    field(executor, Executor.class, "_concurrencyAdjusterMinIsrCheckEnabled", true);
    Executor.ConcurrencyAdjuster adjuster = executor.new ConcurrencyAdjuster(1);
    field(adjuster, Executor.ConcurrencyAdjuster.class, "_loadMonitor", monitor);
    var refresh = Executor.ConcurrencyAdjuster.class.getDeclaredMethod("refreshConcurrency", boolean.class, ConcurrencyType.class);
    refresh.setAccessible(true);
    refresh.invoke(adjuster, true, ConcurrencyType.INTER_BROKER_REPLICA);
    assertEquals(1, stopped.get());
    EasyMock.verify(executor, tasks, concurrency, monitor, cache);
  }

  @Test
  public void testStockMetricWriterIsSuppressedFromReservationBeforeCoordinatorExists() throws Exception {
    Executor executor = EasyMock.partialMockBuilder(Executor.class).addMockedMethod("hasOngoingExecution").createMock();
    ExecutionTaskManager tasks = EasyMock.mock(ExecutionTaskManager.class);
    ExecutionConcurrencyManager concurrency = EasyMock.mock(ExecutionConcurrencyManager.class);
    LoadMonitor monitor = EasyMock.mock(LoadMonitor.class);
    Fixture fixture = new Fixture();
    ExecutorState state = ExecutorState.operationInProgress(ExecutorState.State.INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS,
        fixture._manager.getExecutionTasksSummary(Set.of(ExecutionTask.TaskType.INTER_BROKER_REPLICA_ACTION)),
        fixture._manager.getExecutionConcurrencyManager().getExecutionConcurrencySummary(), "owner", "test", Set.of(), Set.of(), true);
    EasyMock.expect(tasks.getExecutionConcurrencyManager()).andReturn(concurrency);
    EasyMock.replay(executor, tasks, concurrency, monitor);
    field(executor, Executor.class, "_coordinatedReservationId", "owner");
    field(executor, Executor.class, "_executionTaskManager", tasks);
    field(executor, Executor.class, "_concurrencyAdjusterEnabled",
        new ConcurrentHashMap<>(java.util.Map.of(ConcurrencyType.INTER_BROKER_REPLICA, true)));
    field(executor, Executor.class, "_stopSignal", new AtomicInteger());
    field(executor, Executor.class, "_executorState", state);
    Executor.ConcurrencyAdjuster adjuster = executor.new ConcurrencyAdjuster(1);
    field(adjuster, Executor.ConcurrencyAdjuster.class, "_loadMonitor", monitor);
    var refresh = Executor.ConcurrencyAdjuster.class.getDeclaredMethod("refreshConcurrency", boolean.class, ConcurrencyType.class);
    refresh.setAccessible(true);
    refresh.invoke(adjuster, true, ConcurrencyType.INTER_BROKER_REPLICA);
    EasyMock.verify(executor, tasks, concurrency, monitor);
  }

  private static void field(Object object, Class<?> owner, String name, Object value) throws Exception {
    var field = owner.getDeclaredField(name);
    field.setAccessible(true);
    field.set(object, value);
  }

  @Test
  public void testCleanupVerifiesOnlyOwnedReassignmentsBeforeReleasingLimits() throws Exception {
    AdminClient admin = EasyMock.mock(AdminClient.class);
    ListPartitionReassignmentsResult first = EasyMock.mock(ListPartitionReassignmentsResult.class);
    ListPartitionReassignmentsResult second = EasyMock.mock(ListPartitionReassignmentsResult.class);
    var owned = new TopicPartition("topic", 0);
    var foreign = new TopicPartition("other", 1);
    PartitionReassignment reassignment = EasyMock.mock(PartitionReassignment.class);
    EasyMock.expect(admin.listPartitionReassignments(Set.of(owned))).andReturn(first).andReturn(second);
    EasyMock.expect(first.reassignments()).andReturn(KafkaFuture.completedFuture(java.util.Map.of(owned, reassignment)));
    EasyMock.expect(second.reassignments()).andReturn(KafkaFuture.completedFuture(java.util.Map.of(foreign, reassignment)));
    EasyMock.replay(admin, first, second);
    Executor.verifyCoordinatedReassignments(admin, Set.of(owned), java.time.Duration.ofSeconds(1));
    EasyMock.verify(admin, first, second);
  }

  @Test
  public void testCleanupReadTimeoutRemainsUnknownAndCancelsOnlyTheOwnedQuery() {
    AdminClient admin = EasyMock.mock(AdminClient.class);
    ListPartitionReassignmentsResult response = EasyMock.mock(ListPartitionReassignmentsResult.class);
    var owned = new TopicPartition("topic", 0);
    KafkaFutureImpl<java.util.Map<TopicPartition, PartitionReassignment>> blocked = new KafkaFutureImpl<>();
    EasyMock.expect(admin.listPartitionReassignments(Set.of(owned))).andReturn(response);
    EasyMock.expect(response.reassignments()).andReturn(blocked);
    EasyMock.replay(admin, response);
    assertThrows(java.util.concurrent.TimeoutException.class,
        () -> Executor.verifyCoordinatedReassignments(admin, Set.of(owned), java.time.Duration.ofMillis(50)));
    assertTrue(blocked.isCancelled());
    EasyMock.verify(admin, response);
  }

  @Test
  public void testManualInterBrokerMutationsAndNewExecutionAreRejectedForAnOwner() throws Exception {
    Executor executor = EasyMock.partialMockBuilder(Executor.class).addMockedMethod("hasOngoingExecution").createMock();
    var owner = Executor.class.getDeclaredField("_coordinatedReservationId");
    owner.setAccessible(true);
    owner.set(executor, "owner-123");
    var flags = Executor.class.getDeclaredField("_concurrencyAdjusterEnabled");
    flags.setAccessible(true);
    flags.set(executor, new ConcurrentHashMap<>(java.util.Map.of(ConcurrencyType.LEADERSHIP_CLUSTER, true)));
    EasyMock.replay(executor);
    assertEquals("owner-123", assertThrows(RecoveryControlOwnershipException.class,
        () -> executor.setRequestedMaxInterBrokerPartitionMovements(3)).executionId());
    assertThrows(RecoveryControlOwnershipException.class,
        () -> executor.setExecutionConcurrencyForAllBrokersOrCluster(3, ConcurrencyType.INTER_BROKER_REPLICA));
    assertThrows(RecoveryControlOwnershipException.class,
        () -> executor.setExecutionConcurrencyForBroker(1, 3, ConcurrencyType.INTER_BROKER_REPLICA));
    assertThrows(RecoveryControlOwnershipException.class,
        () -> executor.setConcurrencyAdjusterFor(ConcurrencyType.INTER_BROKER_REPLICA, true));
    assertThrows(RecoveryControlOwnershipException.class, () -> executor.setConcurrencyAdjusterMinIsrCheck(false));
    assertThrows(RecoveryControlOwnershipException.class,
        () -> executor.setGeneratingProposalsForExecution("next", () -> "test", true));
    assertTrue(executor.setConcurrencyAdjusterFor(ConcurrencyType.LEADERSHIP_CLUSTER, false));
    EasyMock.verify(executor);
  }

  @Test
  public void testUnconfirmedIncreaseCannotAdmitButConfirmationLaunchesWithoutCompletion() {
    Fixture fixture = new Fixture();
    fixture._manager.enableCoordinatedAdmission();
    fixture._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(2);
    assertTrue(fixture._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    fixture._manager.confirmCoordinatedAdmission(2);
    List<ExecutionTask> first = fixture._manager.getAndMarkCoordinatedInterBrokerTasks();
    assertEquals(2, first.size());
    fixture._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(3);
    assertTrue(fixture._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    fixture._manager.confirmCoordinatedAdmission(3);
    assertEquals(1, fixture._manager.getAndMarkCoordinatedInterBrokerTasks().size());
    assertTrue(first.stream().allMatch(task -> task.state() == ExecutionTaskState.IN_PROGRESS));
    assertEquals(3, fixture._manager.inExecutionTasks().size());
  }

  @Test
  public void testDecreasedActualCapDrainsBeforeConfirmationWithoutAbortingTasks() {
    Fixture fixture = new Fixture();
    fixture._manager.enableCoordinatedAdmission();
    fixture._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(3);
    fixture._manager.confirmCoordinatedAdmission(3);
    List<ExecutionTask> running = fixture._manager.getAndMarkCoordinatedInterBrokerTasks();
    var detached = fixture._manager.coordinatedTaskSnapshot("plan", fixture._cluster);
    fixture._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(1);
    assertTrue(fixture._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    fixture._manager.confirmCoordinatedAdmission(1);
    fixture._manager.markTaskDone(running.get(0));
    assertTrue(fixture._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    fixture._manager.markTaskDone(running.get(1));
    assertTrue(fixture._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    assertEquals(ExecutionTaskState.IN_PROGRESS, running.get(2).state());
    fixture._manager.markTaskDone(running.get(2));
    assertEquals(1, fixture._manager.getAndMarkCoordinatedInterBrokerTasks().size());
    assertEquals(3, detached.movements().stream().filter(movement -> movement.active()).count());
    assertEquals(4, detached.movements().size());
  }

  @Test
  public void testAdmissionWakeupCannotBeLostBeforeWaitStarts() throws Exception {
    var wakeup = new Executor.CoordinatedAdmissionWakeup();
    long oldRevision = wakeup.revision();
    wakeup.confirmed();
    var worker = Executors.newSingleThreadExecutor();
    CountDownLatch entered = new CountDownLatch(1);
    try {
      worker.submit(() -> {
        entered.countDown();
        wakeup.await(oldRevision, 30_000);
        return null;
      }).get(1, TimeUnit.SECONDS);
      assertTrue(entered.await(1, TimeUnit.SECONDS));
      long current = wakeup.revision();
      var waiting = worker.submit(() -> {
        wakeup.await(current, 30_000);
        return null;
      });
      wakeup.confirmed();
      waiting.get(1, TimeUnit.SECONDS);
    } finally {
      worker.shutdownNow();
    }
  }

  private static final class Fixture {
    private final ExecutionTaskManager _manager;
    private final Cluster _cluster;

    private Fixture() {
      var properties = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
      properties.put(ExecutorConfig.NUM_CONCURRENT_PARTITION_MOVEMENTS_PER_BROKER_CONFIG, "10");
      var config = new KafkaCruiseControlConfig(properties);
      _manager = new ExecutionTaskManager(null, new MetricRegistry(), Time.SYSTEM, config);
      Node source = new Node(0, "localhost", 9092);
      List<Node> nodes = List.of(source, new Node(1, "localhost", 9093), new Node(2, "localhost", 9094), new Node(3, "localhost", 9095));
      List<ExecutionProposal> proposals = new ArrayList<>();
      List<PartitionInfo> partitions = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        proposals.add(new ExecutionProposal(new TopicPartition("topic", i), 10, new ReplicaPlacementInfo(0),
            List.of(new ReplicaPlacementInfo(0)), List.of(new ReplicaPlacementInfo(i % 3 + 1))));
        partitions.add(new PartitionInfo("topic", i, source, new Node[]{source}, new Node[]{source}));
      }
      _cluster = new Cluster("cluster", nodes, partitions, Set.of(), Set.of());
      _manager.getExecutionConcurrencyManager().initialize(Set.of(0, 1, 2, 3), null, null, null, null);
      _manager.addExecutionProposals(proposals, Set.of(), new StrategyOptions.Builder(_cluster).build(), null);
    }
  }
}
