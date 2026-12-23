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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Time;
import org.junit.Test;

import static org.junit.Assert.*;


/** Admission events are captured at real task transitions, not reconstructed from sparse polls. */
public class CoordinatedTaskEventsTest {
  @Test
  public void testStopMarkUsesActualFrontierAndSurvivesDeadFinalizationWithoutReplacingScope() {
    Fixture f = new Fixture(3);
    f.begin("stop-owner");
    f.cap(3);
    var running = f._manager.getAndMarkCoordinatedInterBrokerTasks();
    f.cap(1);
    f._manager.markTaskDone(running.get(0));
    f._manager.markTaskDone(running.get(1));
    var before = f._manager.coordinatedTaskEvents();
    f._elapsed.set(20);
    assertFalse(f._manager.recordCoordinatedStop("foreign", ExecutionTaskManager.CoordinatedStopCause.USER_REQUEST));
    assertTrue(f._manager.recordCoordinatedStop("stop-owner", ExecutionTaskManager.CoordinatedStopCause.USER_REQUEST));
    var mark = f._manager.coordinatedTaskEvents().stopMark();
    assertEquals(20, mark.elapsedNanos());
    assertEquals(before.nextSequence(), mark.beforeSequence());
    assertEquals(ExecutionTaskManager.CoordinatedStopCause.USER_REQUEST, mark.cause());
    f._elapsed.set(30);
    assertFalse(f._manager.recordCoordinatedStop("stop-owner", ExecutionTaskManager.CoordinatedStopCause.INTERNAL));
    f._manager.markTaskDead(running.get(2));
    var dead = f._manager.coordinatedTaskEvents().events().get(5);
    assertEquals("DEAD", dead.kind());
    assertEquals(mark.beforeSequence(), dead.sequence());
    assertEquals(30, dead.elapsedNanos());
    f._manager.disableCoordinatedAdmission();
    f._manager.clear();
    var terminal = f._manager.coordinatedTaskEvents();
    assertEquals(1, terminal.schemaVersion());
    assertEquals("stop-owner:coordinated", terminal.clockId());
    assertEquals(1234, terminal.monotonicOriginNanos());
    assertEquals(mark, terminal.stopMark());
    assertTrue(terminal.finalized());
    assertNull(terminal.currentManagerC());
    assertNull(terminal.currentConfirmedAdmissionC());
    assertFalse(f._manager.recordCoordinatedStop("stop-owner", ExecutionTaskManager.CoordinatedStopCause.INTERNAL));
    f.add(1);
    f.begin("next");
    assertNull(f._manager.coordinatedTaskEvents().stopMark());
    assertEquals(0, f._manager.coordinatedTaskEvents().nextSequence());
    assertEquals(mark, terminal.stopMark());
  }

  @Test
  public void testNormalCompletionAndCleanupDoNotInventStopBoundary() {
    Fixture f = new Fixture(1);
    f.begin("normal");
    f.cap(1);
    f._manager.markTaskDone(f._manager.getAndMarkCoordinatedInterBrokerTasks().get(0));
    f._manager.disableCoordinatedAdmission();
    f._manager.clear();
    var terminal = f._manager.coordinatedTaskEvents();
    assertNull(terminal.stopMark());
    assertEquals(List.of("ADMITTED", "COMPLETED"), terminal.events().stream()
        .map(ExecutionTaskManager.CoordinatedTaskEvent::kind).toList());
    assertTrue(terminal.finalized());
    assertNull(terminal.currentManagerC());
    assertNull(terminal.currentConfirmedAdmissionC());
  }

  @Test
  public void testUnfinalizedScopeCannotBeReplacedAndResetItsSequence() {
    Fixture f = new Fixture(1);
    f.begin("active-owner");
    f.cap(1);
    f._manager.getAndMarkCoordinatedInterBrokerTasks();
    var before = f._manager.coordinatedTaskEvents();
    assertThrows(IllegalStateException.class, () -> f._manager.beginCoordinatedTaskEvents("other", 9876, f._elapsed::get));
    assertEquals(before, f._manager.coordinatedTaskEvents());
  }

  @Test
  public void testReadOnlyGlobalCapHeaderRefreshesWithoutAnotherTaskEventAndIsUnknownAfterStop() {
    Fixture f = new Fixture(4);
    f.begin("live-cap");
    assertEquals(Integer.valueOf(0), f._manager.coordinatedTaskEvents().currentConfirmedAdmissionC());
    f.cap(3);
    f._manager.getAndMarkCoordinatedInterBrokerTasks();
    var before = f._manager.coordinatedTaskEvents();
    assertEquals(Integer.valueOf(3), before.currentManagerC());
    assertEquals(Integer.valueOf(3), before.currentConfirmedAdmissionC());
    f._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(1);
    var decreased = f._manager.coordinatedTaskEvents();
    assertEquals(Integer.valueOf(1), decreased.currentManagerC());
    assertEquals(Integer.valueOf(3), decreased.currentConfirmedAdmissionC());
    assertEquals(before.nextSequence(), decreased.nextSequence());
    assertEquals(before.events(), decreased.events());
    f._manager.confirmCoordinatedAdmission(1);
    assertEquals(Integer.valueOf(1), f._manager.coordinatedTaskEvents().currentConfirmedAdmissionC());
    f._manager.disableCoordinatedAdmission();
    var terminal = f._manager.coordinatedTaskEvents();
    assertTrue(terminal.finalized());
    assertNull(terminal.currentManagerC());
    assertNull(terminal.currentConfirmedAdmissionC());
    assertEquals(before.events(), terminal.events());
    f._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(6);
    assertSame(terminal, f._manager.coordinatedTaskEvents());
  }

  @Test
  public void testGateEventsRecordActualBeforeCountsAndOnlyConfirmedIncreases() {
    Fixture f = new Fixture(4);
    f.begin("first");
    f.cap(1);
    f._manager.getAndMarkCoordinatedInterBrokerTasks();
    f._manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(3);
    assertTrue(f._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
    assertEquals(1, f._manager.coordinatedTaskEvents().events().size());
    f._manager.confirmCoordinatedAdmission(3);
    f._elapsed.set(20);
    f._manager.getAndMarkCoordinatedInterBrokerTasks();
    var snapshot = f._manager.coordinatedTaskEvents();
    assertEquals("first", snapshot.executionId());
    assertEquals("first:coordinated", snapshot.clockId());
    assertEquals(1234, snapshot.monotonicOriginNanos());
    assertEquals(3, snapshot.nextSequence());
    assertEquals(0, snapshot.droppedEvents());
    assertFalse(snapshot.truncated());
    for (int i = 0; i < 3; i++) {
      var event = snapshot.events().get(i);
      assertEquals(i, event.sequence());
      assertEquals("ADMITTED", event.kind());
      assertEquals(i, event.activeBefore());
      assertEquals(i + 1, event.activeAfter());
      assertEquals(i == 0 ? 1 : 3, event.effectiveAdmissionC());
      assertEquals(i == 0 ? 10 : 20, event.elapsedNanos());
    }
  }

  @Test
  public void testDrainingContainsCompletionsButNoNewAdmissionsAboveActualLimit() {
    Fixture f = new Fixture(4);
    f.begin("drain");
    f.cap(3);
    List<ExecutionTask> running = f._manager.getAndMarkCoordinatedInterBrokerTasks();
    f.cap(1);
    for (int i = 0; i < 3; i++) {
      assertTrue(f._manager.getAndMarkCoordinatedInterBrokerTasks().isEmpty());
      f._manager.markTaskDone(running.get(i));
      var event = f._manager.coordinatedTaskEvents().events().get(3 + i);
      assertEquals("COMPLETED", event.kind());
      assertEquals(3 - i, event.activeBefore());
      assertEquals(2 - i, event.activeAfter());
      assertEquals(1, event.effectiveAdmissionC());
    }
    assertEquals(1, f._manager.getAndMarkCoordinatedInterBrokerTasks().size());
    var admitted = f._manager.coordinatedTaskEvents().events().get(6);
    assertEquals("ADMITTED", admitted.kind());
    assertEquals(0, admitted.activeBefore());
    assertEquals(1, admitted.activeAfter());
  }

  @Test
  public void testBoundedTailRemainsImmutableAndFinalizedAfterClearAndNewExecution() {
    Fixture f = new Fixture(70);
    f.begin("old");
    f.cap(1);
    for (int i = 0; i < 70; i++) {
      var task = f._manager.getAndMarkCoordinatedInterBrokerTasks().get(0);
      f._manager.markTaskDone(task);
    }
    f._manager.disableCoordinatedAdmission();
    f._manager.clear();
    var old = f._manager.coordinatedTaskEvents();
    assertTrue(old.finalized());
    assertTrue(old.truncated());
    assertEquals(140, old.nextSequence());
    assertEquals(76, old.droppedEvents());
    assertEquals(76, old.firstRetainedSequence());
    assertEquals(64, old.events().size());
    assertThrows(UnsupportedOperationException.class, () -> old.events().clear());
    f.add(1);
    f.begin("new");
    assertEquals("new", f._manager.coordinatedTaskEvents().executionId());
    assertEquals(0, f._manager.coordinatedTaskEvents().nextSequence());
    assertEquals(140, old.nextSequence());
    assertTrue(old.finalized());
  }

  @Test
  public void testAbortAndDeadAreDistinctAndLegacyExecutionHasNoEvents() {
    Fixture f = new Fixture(2);
    assertNull(f._manager.coordinatedTaskEvents());
    f.begin("abort");
    f.cap(2);
    var running = f._manager.getAndMarkCoordinatedInterBrokerTasks();
    f._manager.markTaskAborting(running.get(0));
    f._manager.markTaskDone(running.get(0));
    f._manager.markTaskDead(running.get(1));
    var events = f._manager.coordinatedTaskEvents().events();
    assertEquals(List.of("ADMITTED", "ADMITTED", "ABORTING", "ABORTED", "DEAD"),
        events.stream().map(ExecutionTaskManager.CoordinatedTaskEvent::kind).toList());
    assertEquals(2, events.get(2).activeBefore());
    assertEquals(2, events.get(2).activeAfter());
    assertEquals(0, events.get(4).activeAfter());
    f._manager.disableCoordinatedAdmission();
    f._manager.clear();
    var terminal = f._manager.coordinatedTaskEvents();
    f.add(1);
    f._manager.markTasksInProgress(f._manager.getInterBrokerReplicaMovementTasks());
    assertSame(terminal, f._manager.coordinatedTaskEvents());
  }

  private static final class Fixture {
    private final ExecutionTaskManager _manager;
    private final AtomicLong _elapsed = new AtomicLong(10);
    private final Cluster _cluster;

    private Fixture(int count) {
      var properties = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
      properties.put(ExecutorConfig.NUM_CONCURRENT_PARTITION_MOVEMENTS_PER_BROKER_CONFIG, "10");
      _manager = new ExecutionTaskManager(null, new MetricRegistry(), Time.SYSTEM, new KafkaCruiseControlConfig(properties));
      Node source = new Node(0, "localhost", 9092);
      List<PartitionInfo> partitions = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        partitions.add(new PartitionInfo("topic", i, source, new Node[]{source}, new Node[]{source}));
      }
      _cluster = new Cluster("cluster", List.of(source, new Node(1, "localhost", 9093)),
          partitions, Set.of(), Set.of());
      _manager.getExecutionConcurrencyManager().initialize(Set.of(0, 1), null, null, null, null);
      add(count);
    }

    private void add(int count) {
      List<ExecutionProposal> proposals = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        proposals.add(new ExecutionProposal(new TopicPartition("topic", i), 10, new ReplicaPlacementInfo(0),
            List.of(new ReplicaPlacementInfo(0)), List.of(new ReplicaPlacementInfo(1))));
      }
      _manager.addExecutionProposals(proposals, Set.of(), new StrategyOptions.Builder(_cluster).build(), null);
    }

    private void begin(String id) {
      _manager.enableCoordinatedAdmission();
      _manager.beginCoordinatedTaskEvents(id, 1234, _elapsed::get);
    }

    private void cap(int value) {
      _manager.getExecutionConcurrencyManager().setClusterInterBrokerPartitionMovementConcurrency(value);
      _manager.confirmCoordinatedAdmission(value);
    }
  }
}
