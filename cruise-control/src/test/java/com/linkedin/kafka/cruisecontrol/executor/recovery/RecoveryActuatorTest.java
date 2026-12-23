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

import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import com.linkedin.kafka.cruisecontrol.executor.concurrency.ExecutionConcurrencyManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ActionStatus;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Limits;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingKey;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingValue;
import static org.junit.Assert.*;


/** Serialized writes are confirmed by observation, including partial and stopped executions. */
public class RecoveryActuatorTest {
  private static final String LEADER = "leader.replication.throttled.rate";
  private static final String FOLLOWER = "follower.replication.throttled.rate";
  private static final String TOPIC_LEADER = "leader.replication.throttled.replicas";

  @Test
  public void testCapturesBeforeFirstWriteAndRestoresOriginalOverridesAndNullableC() throws Exception {
    var backend = new FakeBackend();
    var original = backend.values();
    try (var actuator = actuator(backend)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(0, backend._writes.get());
      var result = actuator.apply(command(1, Coordinate.FALLBACK, 10, 1)).get(3, TimeUnit.SECONDS);
      assertEquals(ActionStatus.CONFIRMED, result.status());
      assertEquals(new Limits(10, 1), result.confirmedLimits());
      assertNotNull(result.confirmedNanos());
      assertEquals("0:1,0:2", backend.values().get(SettingKey.topic("topic", TOPIC_LEADER)).value());
      assertEquals("false", backend.values().get(SettingKey.flag("interBrokerMetrics")).value());
      lease.close();
      actuator.restore(lease).get(3, TimeUnit.SECONDS);
      assertEquals(original, backend.values());
      int writesBeforeRestore = backend._writes.get();
      actuator.restore(lease).get(1, TimeUnit.SECONDS);
      assertEquals(writesBeforeRestore, backend._writes.get());
    }
  }

  @Test
  public void testPartialSuccessNeverConfirmsUnifiedRateAndRetriesAreBounded() throws Exception {
    var backend = new FakeBackend();
    var original = backend.values();
    backend._partial = true;
    try (var actuator = actuator(backend)) {
      var result = actuator.apply(command(1, Coordinate.RATE, 10, 2)).get(4, TimeUnit.SECONDS);
      assertEquals(ActionStatus.PARTIAL, result.status());
      assertNull(result.confirmedLimits());
      assertNull(result.confirmedNanos());
      assertEquals("CONFIRMED", result.perBroker().get(1));
      assertNotEquals("CONFIRMED", result.perBroker().get(2));
      assertEquals(3, backend._writes.get());
      assertEquals(1, backend._maxConcurrentWrites.get());
      assertThrows(IllegalStateException.class, () -> RecoveryControlLease.acquire("second", backend.ownershipKey()));
      backend._partial = false;
      actuator.restore(actuator.lease().get()).get(3, TimeUnit.SECONDS);
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get(1, TimeUnit.SECONDS).values());
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get(1, TimeUnit.SECONDS).values());
    }
  }

  @Test
  public void testPendingGrowthIsReplacedAndLateClosedCommandCannotWrite() throws Exception {
    var backend = new FakeBackend();
    backend._blocked = new CompletableFuture<>();
    try (var actuator = actuator(backend)) {
      var first = actuator.apply(command(1, Coordinate.RATE, 90, 2));
      assertTrue(backend._writeEntered.await(2, TimeUnit.SECONDS));
      var growth = actuator.apply(command(2, Coordinate.RATE, 150, 2));
      var protection = actuator.apply(command(3, Coordinate.RATE, 20, 2));
      assertEquals(ActionStatus.SUPERSEDED, growth.get(1, TimeUnit.SECONDS).status());
      var lease = actuator.lease().get();
      lease.close();
      backend._blocked.complete(null);
      assertEquals(ActionStatus.SUPERSEDED, first.get(2, TimeUnit.SECONDS).status());
      assertEquals(ActionStatus.SUPERSEDED, protection.get(2, TimeUnit.SECONDS).status());
      assertEquals(1, backend._writes.get());
      actuator.restore(lease).get(3, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testOperatorChangeIsPreservedAndBlocksFurtherWrites() throws Exception {
    var backend = new FakeBackend();
    try (var actuator = actuator(backend)) {
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(command(1, Coordinate.RATE, 10, 2)).get(3, TimeUnit.SECONDS).status());
      backend.external(SettingKey.broker(1, LEADER), SettingValue.dynamic("777"));
      int before = backend._writes.get();
      var result = actuator.apply(command(2, Coordinate.RATE, 20, 2)).get(2, TimeUnit.SECONDS);
      assertEquals(ActionStatus.FAILED, result.status());
      assertEquals(before, backend._writes.get());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> actuator.restore(actuator.lease().get()).get(3, TimeUnit.SECONDS));
      assertEquals("777", backend.values().get(SettingKey.broker(1, LEADER)).value());
      assertEquals("100", backend.values().get(SettingKey.broker(2, LEADER)).value());
    }
  }

  @Test
  public void testCloseCancelsOwnedRequestsWithoutClosingBackendClient() throws Exception {
    Set<Long> before = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());
    var backend = new FakeBackend();
    backend._blocked = new CompletableFuture<>();
    try (var actuator = actuator(backend)) {
      var action = actuator.apply(command(1, Coordinate.RATE, 10, 2));
      assertTrue(backend._writeEntered.await(2, TimeUnit.SECONDS));
      List<Thread> owned = Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> "recovery-actuator".equals(thread.getName()) && !before.contains(thread.getId())).toList();
      assertEquals("the blocked configuration write must run on this actuator's actual worker", 1, owned.size());
      int writes = backend._writes.get();
      actuator.close();
      assertTrue(backend._blocked.isCancelled());
      assertEquals(ActionStatus.SUPERSEDED, action.get(2, TimeUnit.SECONDS).status());
      TimeUnit.SECONDS.timedJoin(owned.get(0), 3);
      assertFalse("owned actuator survived close during blocked write I/O", owned.get(0).isAlive());
      assertEquals(ActionStatus.SUPERSEDED, actuator.apply(command(2, Coordinate.RATE, 20, 2)).get().status());
      assertEquals(writes, backend._writes.get());
    }
  }

  @Test
  public void testRealKafkaAdapterCapturesSourcesMergesReplicasAndRestoresWithSetOrDelete() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    try (var actuator = new RecoveryActuator("real", fixture._backend, Duration.ofSeconds(3), System::nanoTime)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(SettingValue.inherited("100"), lease.originalValues().get(SettingKey.broker(1, LEADER)));
      assertEquals(SettingValue.dynamic("200"), lease.originalValues().get(SettingKey.broker(1, FOLLOWER)));
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(new RecoveryActuator.ActionCommand("real", 1,
          Coordinate.FALLBACK, new Limits(10, 1))).get(3, TimeUnit.SECONDS).status());
      assertEquals("0:1,0:2", fixture._values.get(SettingKey.topic("topic", TOPIC_LEADER)).value());
      assertEquals("*", fixture._values.get(SettingKey.topic("topic", "follower.replication.throttled.replicas")).value());
      assertEquals(1, fixture._manager.maxClusterInterBrokerPartitionMovements());
      fixture._inheritedLeader = "999";
      actuator.restore(lease).get(3, TimeUnit.SECONDS);
      assertEquals(SettingValue.inherited("999"), fixture._values.get(SettingKey.broker(1, LEADER)));
      assertEquals(SettingValue.dynamic("200"), fixture._values.get(SettingKey.broker(1, FOLLOWER)));
      assertNull(fixture._manager.requestedClusterInterBrokerPartitionMovementConcurrency());
      assertEquals(2, fixture._manager.maxClusterInterBrokerPartitionMovements());
      assertTrue(fixture._flags.get("interBrokerMetrics"));
      assertTrue(fixture._operations.stream().anyMatch(operation -> operation.configEntry().name().equals(LEADER)
          && operation.opType() == AlterConfigOp.OpType.DELETE));
      assertTrue(fixture._operations.stream().anyMatch(operation -> operation.configEntry().name().equals(FOLLOWER)
          && operation.opType() == AlterConfigOp.OpType.SET && operation.configEntry().value().equals("200")));
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaRestoreWaitsForOriginalControlsAfterAcknowledgedWrite() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    try (var actuator = new RecoveryActuator("real", fixture._backend, Duration.ofSeconds(3), System::nanoTime)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(new RecoveryActuator.ActionCommand("real", 1,
          Coordinate.FALLBACK, new Limits(10, 1))).get(3, TimeUnit.SECONDS).status());
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(new RecoveryActuator.ActionCommand("real", 2,
          Coordinate.RATE, new Limits(20, 1))).get(3, TimeUnit.SECONDS).status());
      fixture._delayRestoreVisibility = true;
      fixture._restoredBroker1Read = new KafkaFutureImpl<>();
      int writes = fixture._writeCalls.get();
      lease.close();
      var restored = actuator.restore(lease);
      assertTrue("restore must read again after an acknowledged write still has stale configs",
          fixture._restorationPolling.await(1, TimeUnit.SECONDS));
      assertFalse(restored.isDone());
      assertFalse(lease.restored());
      assertEquals(writes + 1, fixture._writeCalls.get());
      assertThrows(IllegalStateException.class, () -> RecoveryControlLease.acquire("next", fixture._backend.ownershipKey()));
      fixture._restoredBroker1Read.complete(fixture.config(new ConfigResource(ConfigResource.Type.BROKER, "1"), fixture._values));
      restored.get(2, TimeUnit.SECONDS);
      assertTrue(lease.restored());
      assertNull(fixture._manager.requestedClusterInterBrokerPartitionMovementConcurrency());
      assertTrue(fixture._flags.get("interBrokerMetrics"));
      assertEquals(writes + 1, fixture._writeCalls.get());
      try (var next = new RecoveryActuator("next", fixture._backend, Duration.ofSeconds(1), System::nanoTime)) {
        assertEquals("next", next.lease().get(1, TimeUnit.SECONDS).executionId());
      }
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaRestoreWithPersistentStaleReadsIsBoundedAndDoesNotRewrite() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    try (var actuator = new RecoveryActuator("real", fixture._backend, Duration.ofSeconds(3), () -> 0L)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(new RecoveryActuator.ActionCommand("real", 1,
          Coordinate.FALLBACK, new Limits(10, 1))).get(3, TimeUnit.SECONDS).status());
      fixture._delayRestoreVisibility = true;
      fixture._keepRestoreStale = true;
      int writes = fixture._writeCalls.get();
      assertThrows(java.util.concurrent.ExecutionException.class, () -> actuator.restore(lease).get(3, TimeUnit.SECONDS));
      assertFalse(lease.restored());
      assertEquals(writes + 1, fixture._writeCalls.get());
      assertTrue(fixture._restorationReads.get() > 1);
      assertTrue(fixture._restorationReads.get() <= 8);
      assertThrows(IllegalStateException.class, () -> RecoveryControlLease.acquire("next", fixture._backend.ownershipKey()));
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaRestoreNeverOverwritesAnInterveningForeignSetting() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    try (var actuator = new RecoveryActuator("real", fixture._backend, Duration.ofSeconds(3), System::nanoTime)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(ActionStatus.CONFIRMED, actuator.apply(new RecoveryActuator.ActionCommand("real", 1,
          Coordinate.FALLBACK, new Limits(10, 1))).get(3, TimeUnit.SECONDS).status());
      fixture._values.put(SettingKey.broker(1, LEADER), SettingValue.dynamic("777"));
      int writes = fixture._writeCalls.get();
      var failed = assertThrows(java.util.concurrent.ExecutionException.class, () -> actuator.restore(lease).get(3, TimeUnit.SECONDS));
      assertTrue(failed.getCause().getMessage().contains("leaseLost=false"));
      assertTrue(failed.getCause().getMessage().contains(SettingKey.broker(1, LEADER).toString()));
      assertFalse(failed.getCause().getMessage().contains("777"));
      assertEquals(SettingValue.dynamic("777"), fixture._values.get(SettingKey.broker(1, LEADER)));
      assertEquals(writes + 1, fixture._writeCalls.get());
      assertFalse(lease.restored());
      assertThrows(IllegalStateException.class, () -> RecoveryControlLease.acquire("next", fixture._backend.ownershipKey()));
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaPendingWriteCannotBeCancelledIntoSuccessfulCleanup() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    fixture._pendingBroker2 = new KafkaFutureImpl<>();
    try (var actuator = new RecoveryActuator("real", fixture._backend, Duration.ofSeconds(2), System::nanoTime)) {
      var result = actuator.apply(new RecoveryActuator.ActionCommand("real", 1, Coordinate.RATE, new Limits(10, 2)))
          .get(4, TimeUnit.SECONDS);
      assertEquals(ActionStatus.PARTIAL, result.status());
      assertNull(result.confirmedLimits());
      assertEquals("CONFIRMED", result.perBroker().get(1));
      assertEquals(1, fixture._writeCalls.get());
      assertTrue(fixture._backend.hasUnsettledWrites());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> actuator.restore(actuator.lease().get()).get(3, TimeUnit.SECONDS));
      // A definitive broker failure settles the dispatched operation; cancellation would not.
      fixture._pendingBroker2.completeExceptionally(new InvalidRequestException("broker 2 rejected write"));
      fixture._pendingBroker2 = null;
      assertFalse(fixture._backend.hasUnsettledWrites());
      actuator.restore(actuator.lease().get()).get(3, TimeUnit.SECONDS);
      assertEquals(SettingValue.inherited("100"), fixture._values.get(SettingKey.broker(1, LEADER)));
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testManagerPositiveHardCapAndNullableResetBeforeRemoteWrites() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    assertNull(fixture._manager.requestedClusterInterBrokerPartitionMovementConcurrency());
    assertEquals(10, fixture._manager.clusterMovementConcurrency());
    assertThrows(IllegalArgumentException.class, () -> fixture._manager.setClusterInterBrokerPartitionMovementConcurrency(0));
    assertThrows(IllegalArgumentException.class, () -> fixture._manager.setClusterInterBrokerPartitionMovementConcurrency(-1));
    assertThrows(IllegalArgumentException.class, () -> fixture._manager.setClusterInterBrokerPartitionMovementConcurrency(11));
    fixture._manager.setClusterInterBrokerPartitionMovementConcurrency(10);
    assertEquals(Integer.valueOf(10), fixture._manager.requestedClusterInterBrokerPartitionMovementConcurrency());
    fixture._manager.setClusterInterBrokerPartitionMovementConcurrency(null);
    assertEquals(2, fixture._manager.maxClusterInterBrokerPartitionMovements());
    assertThrows(java.util.concurrent.ExecutionException.class, () -> fixture._backend.write(Map.of(
        SettingKey.globalC(), SettingValue.local("11"), SettingKey.broker(1, LEADER), SettingValue.dynamic("10")),
        Duration.ofSeconds(1)).get());
    assertEquals(0, fixture._writeCalls.get());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaReadDeadlineReturnsKnownResourcesAndCancelsOnlyOwnedReads() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    fixture._pendingRead2 = new KafkaFutureImpl<>();
    var snapshot = fixture._backend.read(Duration.ofMillis(100)).get(1, TimeUnit.SECONDS);
    assertFalse(snapshot.complete());
    assertEquals(SettingValue.inherited("100"), snapshot.values().get(SettingKey.broker(1, LEADER)));
    assertFalse(snapshot.values().containsKey(SettingKey.broker(2, LEADER)));
    assertTrue(fixture._pendingRead2.isCancelled());
    assertFalse(fixture._backend.hasUnsettledWrites());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaCancellationDoesNotProveRemoteWriteSettlement() {
    KafkaFixture fixture = new KafkaFixture();
    fixture._pendingBroker2 = new KafkaFutureImpl<>();
    var write = fixture._backend.write(Map.of(SettingKey.broker(1, LEADER), SettingValue.dynamic("10"),
        SettingKey.broker(2, LEADER), SettingValue.dynamic("10")), Duration.ofSeconds(5));
    assertFalse(write.isDone());
    fixture._backend.cancelPending();
    assertTrue(fixture._pendingBroker2.isCancelled());
    assertTrue(write.isCompletedExceptionally());
    assertTrue(fixture._backend.hasUnsettledWrites());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testRealKafkaNetworkFailuresCannotProveRemoteWriteSettlement() {
    for (RuntimeException failure : List.of(new org.apache.kafka.common.errors.NetworkException("unknown delivery"),
        new org.apache.kafka.common.errors.DisconnectException("connection closed"),
        new org.apache.kafka.common.errors.TimeoutException("unknown deadline"))) {
      KafkaFixture fixture = new KafkaFixture();
      fixture._pendingBroker2 = new KafkaFutureImpl<>();
      var write = fixture._backend.write(Map.of(SettingKey.broker(2, LEADER), SettingValue.dynamic("10")), Duration.ofSeconds(5));
      fixture._pendingBroker2.completeExceptionally(failure);
      assertTrue(write.isCompletedExceptionally());
      assertTrue(failure.getClass().getName(), fixture._backend.hasUnsettledWrites());
      EasyMock.verify(fixture._admin);
    }
  }

  @Test
  public void testApiTelemetryCountsOneBatchFiveResourcesAndTenConfigOperations() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    Map<SettingKey, SettingValue> changes = new HashMap<>();
    for (int broker = 1; broker <= 5; broker++) {
      changes.put(SettingKey.broker(broker, LEADER), SettingValue.dynamic("10"));
      changes.put(SettingKey.broker(broker, FOLLOWER), SettingValue.dynamic("10"));
    }
    fixture._backend.write(changes, Duration.ofSeconds(1)).get();
    var counters = fixture._backend.configWrites();
    assertEquals(1, counters.invocationAttempts());
    assertEquals(5, counters.resourceOperations());
    assertEquals(10, counters.configOperations());
    assertEquals(1, counters.asyncCompletedBatches());
    assertEquals(0, counters.asyncFailedBatches());
    assertEquals(0, counters.synchronousFailures());
    assertEquals(1, fixture._writeCalls.get());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testEmptyAndLocalConcurrencyOnlyWritesDoNotCountKafkaInvocations() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    fixture._backend.write(Map.of(), Duration.ofSeconds(1)).get();
    fixture._backend.write(Map.of(SettingKey.globalC(), SettingValue.local("1")), Duration.ofSeconds(1)).get();
    assertEquals(1, fixture._manager.maxClusterInterBrokerPartitionMovements());
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(0, 0, 0, 0, 0, 0), fixture._backend.configWrites());
    assertEquals(0, fixture._writeCalls.get());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testApiAttemptIncludesSynchronousThrowAndActualRetrySeparately() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    fixture._synchronousFailuresRemaining.set(1);
    var change = Map.of(SettingKey.broker(1, LEADER), SettingValue.dynamic("10"));
    assertThrows(IllegalStateException.class, () -> fixture._backend.write(change, Duration.ofSeconds(1)));
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 1, 1, 1, 0, 0), fixture._backend.configWrites());
    fixture._backend.write(change, Duration.ofSeconds(1)).get();
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(2, 2, 2, 1, 1, 0), fixture._backend.configWrites());
    assertEquals(2, fixture._writeCalls.get());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testApiBatchStaysPendingUntilEveryResourceFutureCompletes() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    fixture._pendingBroker2 = new KafkaFutureImpl<>();
    var write = fixture._backend.write(Map.of(SettingKey.broker(1, LEADER), SettingValue.dynamic("10"),
        SettingKey.broker(2, LEADER), SettingValue.dynamic("10")), Duration.ofSeconds(1));
    assertFalse(write.isDone());
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 2, 2, 0, 0, 0), fixture._backend.configWrites());
    fixture._pendingBroker2.complete(null);
    write.get();
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 2, 2, 0, 1, 0), fixture._backend.configWrites());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testFailedApiFutureIsNotAConfirmationOrSynchronousThrow() {
    KafkaFixture fixture = new KafkaFixture();
    fixture._pendingBroker2 = new KafkaFutureImpl<>();
    var write = fixture._backend.write(Map.of(SettingKey.broker(2, LEADER), SettingValue.dynamic("10")), Duration.ofSeconds(1));
    fixture._pendingBroker2.completeExceptionally(new org.apache.kafka.common.errors.NetworkException("unknown remote delivery"));
    assertTrue(write.isCompletedExceptionally());
    assertTrue(fixture._backend.hasUnsettledWrites());
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 1, 1, 0, 0, 1), fixture._backend.configWrites());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testLocalFailureDoesNotMislabelSuccessfulKafkaApiCompletion() {
    KafkaFixture fixture = new KafkaFixture();
    fixture._flagFailure = new IllegalStateException("local flag failure");
    var write = fixture._backend.write(Map.of(SettingKey.broker(1, LEADER), SettingValue.dynamic("10"),
        SettingKey.flag("interBrokerMetrics"), SettingValue.local("false")), Duration.ofSeconds(1));
    assertTrue(write.isCompletedExceptionally());
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 1, 1, 0, 1, 0), fixture._backend.configWrites());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testApiTelemetryIncludesInitializationAndRestoreButNeverLeaksToNewExecution() throws Exception {
    KafkaFixture fixture = new KafkaFixture();
    try (var actuator = new RecoveryActuator("telemetry", fixture._backend, Duration.ofSeconds(3), System::nanoTime)) {
      var lease = actuator.lease().get(2, TimeUnit.SECONDS);
      assertEquals(0, actuator.configWrites().invocationAttempts());
      actuator.apply(new RecoveryActuator.ActionCommand("telemetry", 1, Coordinate.FALLBACK, new Limits(10, 1)))
          .get(3, TimeUnit.SECONDS);
      long beforeRestore = actuator.configWrites().invocationAttempts();
      assertTrue(beforeRestore > 0);
      actuator.restore(lease).get(3, TimeUnit.SECONDS);
      assertTrue(actuator.configWrites().invocationAttempts() > beforeRestore);
      assertEquals(fixture._writeCalls.get(), actuator.configWrites().invocationAttempts());
      long afterRestore = actuator.configWrites().invocationAttempts();
      actuator.restore(lease).get(1, TimeUnit.SECONDS);
      assertEquals(afterRestore, actuator.configWrites().invocationAttempts());
      assertEquals(0, new KafkaFixture()._backend.configWrites().invocationAttempts());
    }
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testUninstrumentedBackendTelemetryRemainsUnknown() {
    assertNull(new FakeBackend().configWrites());
  }

  @Test
  public void testLateApiCompletionOnlyUpdatesItsOriginalExecutionBackend() throws Exception {
    KafkaFixture oldExecution = new KafkaFixture();
    oldExecution._pendingBroker2 = new KafkaFutureImpl<>();
    var pending = oldExecution._backend.write(Map.of(SettingKey.broker(2, LEADER), SettingValue.dynamic("10")),
        Duration.ofSeconds(1));
    KafkaFixture newExecution = new KafkaFixture();
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(0, 0, 0, 0, 0, 0), newExecution._backend.configWrites());

    oldExecution._pendingBroker2.complete(null);
    pending.get();

    assertEquals(new CoordinatedPolicyModel.ConfigWrites(1, 1, 1, 0, 1, 0), oldExecution._backend.configWrites());
    assertEquals(new CoordinatedPolicyModel.ConfigWrites(0, 0, 0, 0, 0, 0), newExecution._backend.configWrites());
    EasyMock.verify(oldExecution._admin, newExecution._admin);
  }

  @Test
  public void testApiTelemetryRejectsImpossibleOrOverflowingOutcomeTotals() {
    assertThrows(IllegalArgumentException.class, () -> new CoordinatedPolicyModel.ConfigWrites(0, 1, 1, 0, 0, 0));
    assertThrows(IllegalArgumentException.class, () -> new CoordinatedPolicyModel.ConfigWrites(Long.MAX_VALUE,
        Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE, 0));
  }

  private static final class KafkaFixture {
    private final Admin _admin = EasyMock.mock(Admin.class);
    private final ExecutionConcurrencyManager _manager;
    private final Map<SettingKey, SettingValue> _values = new HashMap<>();
    private final Map<String, Boolean> _flags = new HashMap<>(Map.of("interBrokerMetrics", true, "minIsr", true));
    private final List<AlterConfigOp> _operations = new ArrayList<>();
    private final AtomicInteger _writeCalls = new AtomicInteger();
    private final RecoveryActuator.KafkaBackend _backend;
    private final AtomicInteger _synchronousFailuresRemaining = new AtomicInteger();
    private RuntimeException _flagFailure;
    private volatile KafkaFutureImpl<Void> _pendingBroker2;
    private volatile KafkaFutureImpl<Config> _pendingRead2;
    private volatile String _inheritedLeader = "100";
    private volatile boolean _delayRestoreVisibility;
    private volatile boolean _keepRestoreStale;
    private volatile Map<SettingKey, SettingValue> _staleRestoreValues;
    private volatile KafkaFutureImpl<Config> _restoredBroker1Read;
    private final AtomicInteger _restorationReads = new AtomicInteger();
    private final CountDownLatch _restorationPolling = new CountDownLatch(1);

    @SuppressWarnings("unchecked")
    private KafkaFixture() {
      KafkaCruiseControlConfig config = EasyMock.mock(KafkaCruiseControlConfig.class);
      EasyMock.expect(config.getInt(ExecutorConfig.MAX_NUM_CLUSTER_MOVEMENTS_CONFIG)).andReturn(10);
      EasyMock.expect(config.getInt(ExecutorConfig.NUM_CONCURRENT_PARTITION_MOVEMENTS_PER_BROKER_CONFIG)).andReturn(2);
      EasyMock.expect(config.getInt(ExecutorConfig.NUM_CONCURRENT_INTRA_BROKER_PARTITION_MOVEMENTS_CONFIG)).andReturn(2);
      EasyMock.expect(config.getInt(ExecutorConfig.NUM_CONCURRENT_LEADER_MOVEMENTS_CONFIG)).andReturn(2);
      EasyMock.expect(config.getInt(ExecutorConfig.MAX_NUM_CLUSTER_PARTITION_MOVEMENTS_CONFIG)).andReturn(2);
      EasyMock.expect(config.getInt(ExecutorConfig.NUM_CONCURRENT_LEADER_MOVEMENTS_PER_BROKER_CONFIG)).andReturn(2);
      EasyMock.replay(config);
      _manager = new ExecutionConcurrencyManager(config);
      EasyMock.verify(config);
      _values.put(SettingKey.broker(1, LEADER), SettingValue.inherited("100"));
      _values.put(SettingKey.broker(1, FOLLOWER), SettingValue.dynamic("200"));
      _values.put(SettingKey.broker(2, LEADER), SettingValue.dynamic("300"));
      _values.put(SettingKey.broker(2, FOLLOWER), SettingValue.dynamic("300"));
      _values.put(SettingKey.topic("topic", TOPIC_LEADER), SettingValue.dynamic("0:1"));
      _values.put(SettingKey.topic("topic", "follower.replication.throttled.replicas"), SettingValue.dynamic("*"));
      EasyMock.expect(_admin.describeConfigs(EasyMock.<Collection<ConfigResource>>anyObject())).andAnswer(() -> {
        Collection<ConfigResource> resources = (Collection<ConfigResource>) EasyMock.getCurrentArguments()[0];
        Map<ConfigResource, KafkaFuture<Config>> descriptions = new HashMap<>();
        int restorationRead = _staleRestoreValues == null ? 0 : _restorationReads.incrementAndGet();
        for (ConfigResource resource : resources) {
          if (restorationRead > 1 && _restoredBroker1Read != null
              && resource.type() == ConfigResource.Type.BROKER && resource.name().equals("1")) {
            descriptions.put(resource, _restoredBroker1Read);
            _restorationPolling.countDown();
          } else {
            Config value = config(resource, restorationRead == 1 || restorationRead > 0 && _keepRestoreStale ? _staleRestoreValues : _values);
            descriptions.put(resource, _pendingRead2 != null && resource.type() == ConfigResource.Type.BROKER && resource.name().equals("2")
                ? _pendingRead2 : KafkaFuture.completedFuture(value));
          }
        }
        DescribeConfigsResult result = EasyMock.mock(DescribeConfigsResult.class);
        EasyMock.expect(result.values()).andReturn(descriptions);
        EasyMock.replay(result);
        return result;
      }).anyTimes();
      EasyMock.expect(_admin.incrementalAlterConfigs(EasyMock.<Map<ConfigResource, Collection<AlterConfigOp>>>anyObject()))
          .andAnswer(() -> {
            _writeCalls.incrementAndGet();
            if (_synchronousFailuresRemaining.getAndUpdate(value -> Math.max(0, value - 1)) > 0) {
              throw new IllegalStateException("synchronous Admin invocation failed");
            }
            Map<ConfigResource, Collection<AlterConfigOp>> updates =
                (Map<ConfigResource, Collection<AlterConfigOp>>) EasyMock.getCurrentArguments()[0];
            if (_delayRestoreVisibility && _staleRestoreValues == null) {
              _staleRestoreValues = Map.copyOf(_values);
            }
            Map<ConfigResource, KafkaFuture<Void>> results = new HashMap<>();
            updates.forEach((resource, changes) -> {
              if (_pendingBroker2 != null && resource.type() == ConfigResource.Type.BROKER && resource.name().equals("2")) {
                results.put(resource, _pendingBroker2);
              } else {
                changes.forEach(operation -> {
                  _operations.add(operation);
                  SettingKey key = resource.type() == ConfigResource.Type.BROKER
                      ? SettingKey.broker(Integer.parseInt(resource.name()), operation.configEntry().name())
                      : SettingKey.topic(resource.name(), operation.configEntry().name());
                  _values.put(key, operation.opType() == AlterConfigOp.OpType.DELETE ? SettingValue.inherited(_inheritedLeader)
                      : SettingValue.dynamic(operation.configEntry().value()));
                });
                results.put(resource, KafkaFuture.completedFuture(null));
              }
            });
            AlterConfigsResult result = EasyMock.mock(AlterConfigsResult.class);
            EasyMock.expect(result.values()).andReturn(results);
            EasyMock.replay(result);
            return result;
          }).anyTimes();
      EasyMock.replay(_admin);
      _backend = new RecoveryActuator.KafkaBackend(_admin, _manager, new RecoveryActuator.FlagAccess() {
        @Override
        public Map<String, Boolean> snapshot() {
          return Map.copyOf(_flags);
        }

        @Override
        public void set(String name, boolean enabled) {
          if (_flagFailure != null) {
            throw _flagFailure;
          }
          _flags.put(name, enabled);
        }
      }, Set.of(1, 2), Map.of("topic", Set.of("0:2")), Set.of("interBrokerMetrics"));
    }

    private Config config(ConfigResource resource, Map<SettingKey, SettingValue> values) {
      List<ConfigEntry> entries = new ArrayList<>();
      values.forEach((key, value) -> {
        if (key.entity().equals(resource.name()) && key.isConfig()) {
          ConfigEntry.ConfigSource source = !value.dynamic() ? ConfigEntry.ConfigSource.STATIC_BROKER_CONFIG
              : resource.type() == ConfigResource.Type.BROKER ? ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG
              : ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG;
          entries.add(new ConfigEntry(key.name(), value.value(), source, false, false, List.of(), ConfigEntry.ConfigType.STRING, null));
        }
      });
      return new Config(entries);
    }
  }

  private static RecoveryActuator actuator(FakeBackend backend) {
    return new RecoveryActuator("execution", backend, Duration.ofSeconds(3), System::nanoTime);
  }

  private static RecoveryActuator.ActionCommand command(long generation, Coordinate coordinate, long rate, int concurrency) {
    return new RecoveryActuator.ActionCommand("execution", generation, coordinate, new Limits(rate, concurrency));
  }

  private static final class FakeBackend implements RecoveryActuator.Backend {
    private final Map<SettingKey, SettingValue> _values = new HashMap<>();
    private final AtomicInteger _writes = new AtomicInteger();
    private final AtomicInteger _concurrentWrites = new AtomicInteger();
    private final AtomicInteger _maxConcurrentWrites = new AtomicInteger();
    private final CountDownLatch _writeEntered = new CountDownLatch(1);
    private volatile CompletableFuture<Void> _blocked;
    private volatile boolean _partial;

    private FakeBackend() {
      for (int broker : Set.of(1, 2)) {
        _values.put(SettingKey.broker(broker, LEADER), SettingValue.inherited("100"));
        _values.put(SettingKey.broker(broker, FOLLOWER), SettingValue.dynamic("100"));
      }
      _values.put(SettingKey.topic("topic", TOPIC_LEADER), SettingValue.dynamic("0:1"));
      _values.put(SettingKey.globalC(), SettingValue.local(null));
      _values.put(SettingKey.flag("interBrokerMetrics"), SettingValue.local("true"));
    }

    @Override
    public synchronized CompletableFuture<RecoveryActuator.ControlSnapshot> read(Duration timeout) {
      String requested = _values.get(SettingKey.globalC()).value();
      return CompletableFuture.completedFuture(new RecoveryActuator.ControlSnapshot(_values,
          requested == null ? 2 : Integer.parseInt(requested), true));
    }

    @Override
    public CompletableFuture<Void> write(Map<SettingKey, SettingValue> changes, Duration timeout) {
      _writes.incrementAndGet();
      _maxConcurrentWrites.accumulateAndGet(_concurrentWrites.incrementAndGet(), Math::max);
      synchronized (this) {
        changes.forEach((key, value) -> {
          if (!_partial || !key.entity().equals("2")) {
            _values.put(key, value);
          }
        });
      }
      _writeEntered.countDown();
      CompletableFuture<Void> result = _blocked != null ? _blocked : _partial
          ? CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("broker 2"))
          : CompletableFuture.completedFuture(null);
      return result.whenComplete((value, failure) -> _concurrentWrites.decrementAndGet());
    }

    @Override
    public Map<SettingKey, String> topicReplicas() {
      return Map.of(SettingKey.topic("topic", TOPIC_LEADER), "0:2");
    }

    @Override
    public Set<String> flagsToDisable() {
      return Set.of("interBrokerMetrics");
    }

    @Override
    public void cancelPending() {
      if (_blocked != null) {
        _blocked.cancel(true);
      }
    }

    private synchronized Map<SettingKey, SettingValue> values() {
      return Map.copyOf(_values);
    }

    private synchronized void external(SettingKey key, SettingValue value) {
      _values.put(key, value);
    }
  }
}
