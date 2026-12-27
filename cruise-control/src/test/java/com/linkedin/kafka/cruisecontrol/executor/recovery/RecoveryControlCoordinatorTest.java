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

import com.linkedin.kafka.cruisecontrol.executor.ExecutionTaskManager;
import com.linkedin.kafka.cruisecontrol.executor.Executor;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.common.TopicPartition;
import org.easymock.EasyMock;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Phase;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingKey;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingValue;
import static org.junit.Assert.*;


/** Independent ticks and immutable completion fences are exercised without Kafka or a wall-clock control loop. */
public class RecoveryControlCoordinatorTest {
  @Test
  public void testFixedInitialLimitsOwnAdmissionAndRestoreAdjusterWithoutAdaptation() throws Exception {
    Backend backend = new Backend();
    backend._values.put(SettingKey.flag("interBrokerMetrics"), SettingValue.local("true"));
    try (Fixture fixture = fixedFixture(backend)) {
      fixture._settings.validate(6);
      assertThrows(IllegalArgumentException.class, () -> fixture._settings.validate(3));
      fixture.start();
      assertEquals(4, fixture._coordinator.status().applied().concurrency());
      assertEquals(List.of(4), fixture._admissions);
      assertEquals("false", backend._values.get(SettingKey.flag("interBrokerMetrics")).value());
      int writes = backend._writes.get();
      fixture.advanceFresh(30);
      fixture.tick();
      fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(7));
      fixture.tick();
      assertEquals("FIXED_LIMITS", fixture._coordinator.status().lastDecisionReason());
      assertEquals(4, fixture._coordinator.status().applied().concurrency());
      assertEquals(1048576L, fixture._coordinator.status().applied().rateBytesPerSecond());
      assertEquals(writes, backend._writes.get());
      fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(false, true, false, 3));
      fixture.tick();
      assertTrue(fixture._stops.get() > 0);
      assertEquals(Phase.STOPPING, fixture._coordinator.status().phase());
      assertEquals(writes, backend._writes.get());
    }
    assertEquals("true", backend._values.get(SettingKey.flag("interBrokerMetrics")).value());
    assertNull(backend._values.get(SettingKey.globalC()).value());
    assertEquals("100", backend._values.get(SettingKey.broker(1, "leader.replication.throttled.rate")).value());
  }

  @Test
  public void testFixedSafetyCeilingBeforeInitialConfirmationPreventsWrites() throws Exception {
    try (Fixture fixture = fixedFixture(new Backend())) {
      fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(false, true, false, 3));
      fixture._coordinator.publishTasks(fixture.tasks());
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> fixture._coordinator.start("execution", fixture._settings).get(2, TimeUnit.SECONDS));
      assertEquals(0, fixture._backend._writes.get());
      assertTrue(fixture._stops.get() > 0);
    }
  }

  private static Fixture fixedFixture(Backend backend) throws Exception {
    return new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true), false,
        backend, "execution", false, CoordinatedSettings.Mode.FIXED);
  }

  @Test
  public void testFixedRetainsUserStopMinIsrAndOwnershipFailure() throws Exception {
    for (int kind = 0; kind < 3; kind++) {
      try (Fixture fixture = fixedFixture(new Backend())) {
        fixture.start();
        int writes = fixture._backend._writes.get();
        fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(kind == 0, kind != 2, kind == 1, null));
        fixture.tick();
        assertTrue(fixture._stops.get() > 0);
        assertEquals(kind == 2 ? Phase.CONTROL_ERROR : Phase.STOPPING, fixture._coordinator.status().phase());
        assertEquals(writes, fixture._backend._writes.get());
      }
    }
  }

  @Test
  public void testPilotHoldsEachConfirmedStepAndDoesNotResumeAdaptiveControl() throws Exception {
    try (Fixture fixture = pilotFixture()) {
      fixture.start();
      assertTrue(fixture._coordinator.status().qualityFlags().contains("ACTUATOR_PILOT"));
      assertEquals("ACTUATOR_PILOT_RATE_STEP_0", fixture._coordinator.status().lastAction().reason());
      fixture.advanceFresh(29);
      fixture.tick();
      assertEquals(1, fixture._coordinator.status().lastAction().actionGeneration());
      for (int step = 1; step <= 3; step++) {
        fixture.advanceFresh(step == 1 ? 1 : 30);
        fixture.awaitGeneration(step + 1);
        assertEquals("ACTUATOR_PILOT_RATE_STEP_" + step, fixture._coordinator.status().lastAction().reason());
      }
      int writes = fixture._backend._writes.get();
      fixture.advanceFresh(29);
      fixture.tick();
      assertNotEquals("ACTUATOR_PILOT_COMPLETE", fixture._coordinator.status().lastDecisionReason());
      fixture.advanceFresh(1);
      fixture.tick();
      assertEquals("ACTUATOR_PILOT_COMPLETE", fixture._coordinator.status().lastDecisionReason());
      var completion = fixture._coordinator.status().effects().stream()
          .filter(effect -> "ACTUATOR_PILOT_COMPLETE".equals(effect.outcome())).toList();
      assertEquals(1, completion.size());
      assertEquals(Long.valueOf(4), completion.get(0).actionGeneration());
      assertTrue(completion.get(0).observedElapsedNanos()
          >= fixture._coordinator.status().lastAction().confirmedElapsedNanos() + TimeUnit.SECONDS.toNanos(30));
      fixture.advanceFresh(120);
      fixture.tick();
      assertEquals(writes, fixture._backend._writes.get());
      assertEquals(1, fixture._coordinator.status().effects().stream()
          .filter(effect -> "ACTUATOR_PILOT_COMPLETE".equals(effect.outcome())).count());
      assertEquals(1048576L, fixture._coordinator.status().applied().rateBytesPerSecond());
      assertEquals(2, fixture._coordinator.status().applied().concurrency());
    }
  }

  @Test
  public void testPilotHoldStartsAtConfirmationRatherThanDispatch() throws Exception {
    try (Fixture fixture = pilotFixture()) {
      fixture.start();
      CompletableFuture<Void> delayed = new CompletableFuture<>();
      fixture._backend._writeAck = delayed;
      try {
        fixture.advanceFresh(30);
        fixture.tick();
        assertEquals(CoordinatedPolicyModel.ActionStatus.APPLYING, fixture._coordinator.status().lastAction().status());
        fixture.advanceFresh(2);
        delayed.complete(null);
        fixture._backend._writeAck = null;
        fixture.awaitGeneration(2);
        fixture.advanceFresh(28);
        fixture.tick();
        assertEquals(2, fixture._coordinator.status().lastAction().actionGeneration());
        fixture.advanceFresh(2);
        fixture.awaitGeneration(3);
      } finally {
        delayed.complete(null);
        fixture._backend._writeAck = null;
      }
    }
  }

  @Test
  public void testPilotWaitsForCurrentBarrierBeforeDispatchingTheNextStep() throws Exception {
    try (Fixture fixture = pilotFixture()) {
      CompletableFuture<CoordinatedObservation.Barrier> blocked = new CompletableFuture<>() {
        @Override
        public boolean cancel(boolean interrupt) {
          return false;
        }
      };
      fixture._source._blockedBarrier = blocked;
      fixture.start();
      fixture.advanceFresh(30);
      fixture.tick();
      assertEquals(1, fixture._coordinator.status().lastAction().actionGeneration());
      blocked.complete(new CoordinatedObservation.Barrier("load-session-1", "source", 1, fixture._clock.get(), Instant.EPOCH));
      fixture._source._blockedBarrier = null;
      fixture.awaitGeneration(2);
    }
  }

  @Test
  public void testPilotStaleOrReplacedSourceFailsClosedWithoutAnotherStep() throws Exception {
    for (boolean reset : new boolean[] {false, true}) {
      try (Fixture fixture = pilotFixture()) {
        fixture.start();
        int writes = fixture._backend._writes.get();
        if (reset) {
          fixture._source.publish("replacement", 1, null);
        } else {
          fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(7));
        }
        fixture.tick();
        assertTrue(fixture._coordinator.failed());
        assertTrue(fixture._coordinator.status().lastDecisionReason().startsWith("ACTUATOR_PILOT_SOURCE_"));
        assertEquals(writes, fixture._backend._writes.get());
        assertTrue(fixture._stops.get() > 0);
      }
    }
  }

  @Test
  public void testPilotSafetyStopAndMinIsrTakePriorityOverScheduledStep() throws Exception {
    for (boolean minIsr : new boolean[] {false, true}) {
      try (Fixture fixture = pilotFixture()) {
        fixture.start();
        int writes = fixture._backend._writes.get();
        fixture.advanceFresh(30);
        fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(!minIsr, true, minIsr, null));
        fixture.tick();
        assertEquals(Phase.STOPPING, fixture._coordinator.status().phase());
        assertEquals(writes, fixture._backend._writes.get());
        assertTrue(fixture._stops.get() > 0);
      }
    }
  }

  @Test
  public void testPilotSafetyCeilingInvalidatesProfileInsteadOfChangingDeclaredStep() throws Exception {
    try (Fixture fixture = pilotFixture()) {
      fixture.start();
      int writes = fixture._backend._writes.get();
      fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(false, true, false, 1));
      fixture.tick();
      assertTrue(fixture._coordinator.failed());
      assertEquals("ACTUATOR_PILOT_SAFETY_CONSTRAINT", fixture._coordinator.status().lastDecisionReason());
      assertEquals(writes, fixture._backend._writes.get());
    }
  }

  private static Fixture pilotFixture() throws Exception {
    return new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true), false, new Backend(), "pilot", true);
  }

  @Test
  public void testPublishesOptionalBackendCountersRatherThanInferringThemFromCommands() throws Exception {
    Backend backend = new Backend();
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true),
                                       false, backend, "counter-execution")) {
      fixture.start();
      assertTrue(backend._writes.get() > 0);
      assertNull(fixture._coordinator.status().configWrites());

      // These explicit test snapshots exercise publication, not real Kafka API measurements.
      backend._configWrites = new CoordinatedPolicyModel.ConfigWrites(1, 2, 4, 0, 1, 0);
      fixture.tick();
      var previous = fixture._coordinator.status();
      assertEquals(backend._configWrites, previous.configWrites());
      backend._configWrites = new CoordinatedPolicyModel.ConfigWrites(2, 3, 5, 0, 2, 0);
      fixture.tick();
      assertEquals(1, previous.configWrites().invocationAttempts());
      assertEquals(2, fixture._coordinator.status().configWrites().invocationAttempts());
      assertEquals("counter-execution", fixture._coordinator.status().executionId());
    }
  }

  @Test
  public void testBarrierFailureRemainsFailedAfterVerifiedStopReleasesOwnershipAndWorkers() throws Exception {
    Set<String> names = Set.of("coordinated-recovery-control", "coordinated-recovery-timer",
        "recovery-progress-sampler", "recovery-actuator");
    Set<Long> before = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());
    Backend backend = new Backend();
    Map<SettingKey, SettingValue> original = backend.read(Duration.ofSeconds(1)).get().values();
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true),
                                       true, backend, "failed-execution")) {
      fixture._source._barrierFailure = true;
      fixture.start();
      // The sticky failure is visible before the actor publishes its status.
      for (int attempt = 0; attempt < 12 && fixture._coordinator.status().phase() != Phase.CONTROL_ERROR; attempt++) {
        fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
        fixture.tick();
        fixture.tick();
      }
      assertEquals(3, fixture._source._captures.get());
      assertEquals(Phase.CONTROL_ERROR, fixture._coordinator.status().phase());
      assertTrue(fixture._coordinator.failed());
      String failure = fixture._coordinator.status().lastDecisionReason();
      assertTrue(failure.startsWith("BARRIER_UNAVAILABLE"));
      List<Thread> owned = Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> names.contains(thread.getName()) && !before.contains(thread.getId())).toList();
      assertEquals(names, owned.stream().map(Thread::getName).collect(Collectors.toSet()));

      fixture._coordinator.stop().get(2, TimeUnit.SECONDS);

      assertEquals(Phase.STOPPED, fixture._coordinator.status().phase());
      assertTrue("verified cleanup must not turn a failed operation into success", fixture._coordinator.failed());
      assertEquals(failure, fixture._coordinator.status().lastDecisionReason());
      assertTrue(fixture._coordinator.status().warnings().contains(failure));
      assertNull(fixture._coordinator.status().applied());
      assertTrue(fixture._source._closed);
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get().values());
      assertCleanedOperationFailureStillPropagates(fixture._coordinator);
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      for (Thread thread : owned) {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0) {
          TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
        }
        assertFalse("owned worker survived failed-operation cleanup: " + thread.getName(), thread.isAlive());
      }
      int writes = backend._writes.get();
      fixture._source.publish("late-source", 1, null);
      fixture.tick();
      assertEquals(writes, backend._writes.get());
      try (Fixture next = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true),
                                     false, backend, "next-execution")) {
        next.start();
        assertFalse(next._coordinator.failed());
      }
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get().values());
    }
  }

  @Test
  public void testRestoreFailureRemainsControlErrorAndRetainsOwnership() throws Exception {
    Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true));
    fixture.start();
    assertFalse(fixture._coordinator.failed());
    fixture._backend._rejectRestore = true;
    assertThrows(java.util.concurrent.ExecutionException.class,
        () -> fixture._coordinator.stop().get(2, TimeUnit.SECONDS));
    assertEquals(Phase.CONTROL_ERROR, fixture._coordinator.status().phase());
    assertTrue(fixture._coordinator.failed());
    assertTrue(fixture._coordinator.status().warnings().stream().anyMatch(warning -> warning.startsWith("CLEANUP_FAILED")));
    assertTrue(fixture._source._closed);
    assertThrows(IllegalStateException.class,
        () -> new RecoveryActuator("next", fixture._backend, Duration.ofSeconds(1), fixture._clock::get));
    fixture._coordinator.close();
  }

  private static void assertCleanedOperationFailureStillPropagates(RecoveryControlCoordinator coordinator) throws Exception {
    Executor executor = EasyMock.partialMockBuilder(Executor.class)
        .addMockedMethod("recentlyDemotedBrokers").addMockedMethod("recentlyRemovedBrokers").createMock();
    ExecutionTaskManager tasks = EasyMock.mock(ExecutionTaskManager.class);
    EasyMock.expect(executor.recentlyDemotedBrokers()).andReturn(Set.of());
    EasyMock.expect(executor.recentlyRemovedBrokers()).andReturn(Set.of());
    tasks.disableCoordinatedAdmission();
    EasyMock.replay(executor, tasks);
    for (var entry : Map.<String, Object>of("_coordinatedCoordinator", coordinator, "_coordinatedPartitions", Set.of(),
        "_executionTaskManager", tasks, "_coordinatedReservationId", "failed-execution").entrySet()) {
      var field = Executor.class.getDeclaredField(entry.getKey());
      field.setAccessible(true);
      field.set(executor, entry.getValue());
    }
    Class<?> execution = Class.forName(Executor.class.getName() + "$ProposalExecutionRunnable");
    var constructor = execution.getDeclaredConstructor(Executor.class, com.linkedin.kafka.cruisecontrol.monitor.LoadMonitor.class,
        java.util.Collection.class, java.util.Collection.class, Long.class, boolean.class, RecoveryController.class);
    constructor.setAccessible(true);
    Object runnable = constructor.newInstance(executor, null, null, null, null, false, null);
    var finish = execution.getDeclaredMethod("finishCoordinatedRecovery");
    finish.setAccessible(true);
    var failure = assertThrows(java.lang.reflect.InvocationTargetException.class, () -> finish.invoke(runnable));
    assertTrue(failure.getCause() instanceof java.util.concurrent.ExecutionException);
    assertTrue(failure.getCause().getMessage().contains("BARRIER_UNAVAILABLE"));
    var reservation = Executor.class.getDeclaredField("_coordinatedReservationId");
    reservation.setAccessible(true);
    assertNull(reservation.get(executor));
    EasyMock.verify(executor, tasks);
  }

  @Test
  public void testStopTerminatesRealOwnedWorkersAndFencesLateBarrierWhileSamplingIsBlocked() throws Exception {
    Set<String> names = Set.of("coordinated-recovery-control", "coordinated-recovery-timer",
        "recovery-progress-sampler", "recovery-actuator");
    Set<Long> before = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());
    CountDownLatch sampling = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    CountDownLatch blocked = new CountDownLatch(1);
    try (Fixture fixture = new Fixture(snapshot -> {
      sampling.countDown();
      try {
        blocked.await();
        return new AsyncRecoveryProgressSampler.Backlog(100L, true);
      } finally {
        interrupted.countDown();
      }
    }, true)) {
      CompletableFuture<CoordinatedObservation.Barrier> late = new CompletableFuture<>() {
        @Override
        public boolean cancel(boolean interrupt) {
          return false;
        }
      };
      fixture._source._blockedBarrier = late;
      fixture.start();
      assertTrue(sampling.await(2, TimeUnit.SECONDS));
      assertTrue(fixture._source._captureStarted.await(2, TimeUnit.SECONDS));
      List<Thread> owned = Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> names.contains(thread.getName()) && !before.contains(thread.getId())).toList();
      assertEquals(names, owned.stream().map(Thread::getName).collect(Collectors.toSet()));
      long generation = fixture._coordinator.status().lastAction().actionGeneration();
      fixture._coordinator.stop().get(2, TimeUnit.SECONDS);
      assertTrue("shutdown must interrupt the actual blocked sampler", interrupted.await(2, TimeUnit.SECONDS));
      int writes = fixture._backend._writes.get();
      assertTrue("a non-cancellable old response must really complete after stop",
          late.complete(new CoordinatedObservation.Barrier("load-session-1", "source", generation, fixture._clock.get(), Instant.EPOCH)));
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
      for (Thread thread : owned) {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0) {
          TimeUnit.NANOSECONDS.timedJoin(thread, remaining);
        }
        assertFalse("owned worker survived stop: " + thread.getName(), thread.isAlive());
      }
      assertEquals(writes, fixture._backend._writes.get());
      assertEquals(Phase.STOPPED, fixture._coordinator.status().phase());
      assertNull(fixture._coordinator.status().observationBarrier());
    } finally {
      blocked.countDown();
    }
  }

  @Test
  public void testTickAcknowledgementWaitsForItsOwnEvaluationAndPublication() throws Exception {
    CountDownLatch oldEntered = new CountDownLatch(1);
    CountDownLatch releaseOld = new CountDownLatch(1);
    CountDownLatch newEntered = new CountDownLatch(1);
    CountDownLatch releaseNew = new CountDownLatch(1);
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      var field = RecoveryControlCoordinator.class.getDeclaredField("_actor");
      field.setAccessible(true);
      var actor = (java.util.concurrent.ThreadPoolExecutor) field.get(fixture._coordinator);
      CompletableFuture<Void> idle = new CompletableFuture<>();
      actor.execute(() -> idle.complete(null));
      idle.get(2, TimeUnit.SECONDS);
      AtomicInteger reads = new AtomicInteger();
      fixture._source._beforeLatest = () -> {
        int read = reads.incrementAndGet();
        CountDownLatch entered = read == 1 ? oldEntered : read == 2 ? newEntered : null;
        CountDownLatch release = read == 1 ? releaseOld : read == 2 ? releaseNew : null;
        if (entered != null) {
          entered.countDown();
          try {
            assertTrue(release.await(2, TimeUnit.SECONDS));
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
          }
        }
      };
      try {
        CompletableFuture<Void> oldTick = fixture._coordinator.tickForTest();
        assertTrue(oldEntered.await(2, TimeUnit.SECONDS));
        fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(6) + 1);
        CompletableFuture<Void> newTick = fixture._coordinator.tickForTest();
        releaseOld.countDown();
        assertTrue(newEntered.await(2, TimeUnit.SECONDS));
        assertTrue(oldTick.isDone());
        assertFalse("an older publish must not acknowledge a tick whose evaluation is still blocked", newTick.isDone());
        releaseNew.countDown();
        newTick.get(2, TimeUnit.SECONDS);
        assertEquals(Phase.METRICS_STALE, fixture._coordinator.status().phase());
      } finally {
        fixture._source._beforeLatest = () -> { };
        releaseOld.countDown();
        releaseNew.countDown();
      }
    }
  }

  @Test
  public void testQueuedTickIsEvaluatedEvenBeforeItsWakeFlagIsSet() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      var actorField = RecoveryControlCoordinator.class.getDeclaredField("_actor");
      actorField.setAccessible(true);
      var actor = (java.util.concurrent.ThreadPoolExecutor) actorField.get(fixture._coordinator);
      CompletableFuture<Void> idle = new CompletableFuture<>();
      actor.execute(() -> idle.complete(null));
      idle.get(2, TimeUnit.SECONDS);
      fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(6) + 1);
      var queueField = RecoveryControlCoordinator.class.getDeclaredField("_testTicks");
      queueField.setAccessible(true);
      @SuppressWarnings("unchecked")
      var queue = (java.util.Queue<CompletableFuture<Void>>) queueField.get(fixture._coordinator);
      CompletableFuture<Void> tick = new CompletableFuture<>();
      // Model registration paused between adding the waiter and setting its coalesced wake flag.
      queue.add(tick);
      fixture._coordinator.publishTasks(fixture.tasks());
      tick.get(2, TimeUnit.SECONDS);
      assertEquals(Phase.METRICS_STALE, fixture._coordinator.status().phase());
    }
  }

  @Test
  public void testQueuedAndClosedTicksDoNotRemainOrphanedDuringStop() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      fixture._source._beforeLatest = () -> {
        entered.countDown();
        try {
          assertTrue(release.await(2, TimeUnit.SECONDS));
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(interrupted);
        }
      };
      try {
        CompletableFuture<Void> first = fixture._coordinator.tickForTest();
        assertTrue(entered.await(2, TimeUnit.SECONDS));
        CompletableFuture<Void> queued = fixture._coordinator.tickForTest();
        CompletableFuture<Void> stopped = fixture._coordinator.stop();
        fixture._source._beforeLatest = () -> { };
        release.countDown();
        stopped.get(2, TimeUnit.SECONDS);
        first.get(2, TimeUnit.SECONDS);
        queued.get(2, TimeUnit.SECONDS);
        fixture._coordinator.tickForTest().get(2, TimeUnit.SECONDS);
        assertEquals(Phase.STOPPED, fixture._coordinator.status().phase());
      } finally {
        fixture._source._beforeLatest = () -> { };
        release.countDown();
      }
    }
  }

  @Test
  public void testBlockedProgressDoesNotPreventIndependentStaleTickAndStatus() throws Exception {
    CountDownLatch sampling = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (Fixture fixture = new Fixture(snapshot -> {
      sampling.countDown();
      release.await();
      return new AsyncRecoveryProgressSampler.Backlog(100L, true);
    })) {
      fixture.start();
      assertTrue(sampling.await(1, TimeUnit.SECONDS));
      for (int second : List.of(2, 4, 6)) {
        fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(2));
        fixture.tick();
        assertNotNull("tick " + second, fixture._coordinator.status());
      }
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(1));
      fixture.tick();
      assertEquals(Phase.METRICS_STALE, fixture._coordinator.status().phase());
      release.countDown();
    } finally {
      release.countDown();
    }
  }

  @Test
  public void testConfirmationRemainsImmutableWhileBarrierIsPublishedSeparately() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      fixture.tick();
      var confirmed = fixture._coordinator.status().lastAction();
      assertEquals(CoordinatedPolicyModel.ActionStatus.CONFIRMED, confirmed.status());
      assertNull(confirmed.barrier());
      assertNotNull(fixture._coordinator.status().observationBarrier());
      assertTrue(fixture._coordinator.status().effects().stream().anyMatch(effect -> effect.outcome().equals("BARRIER_CAPTURED")));
      fixture.tick();
      assertEquals(confirmed, fixture._coordinator.status().lastAction());
    }
  }

  @Test
  public void testSourceRestartRecapturesSameActionGenerationWithoutAnotherWrite() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      fixture.tick();
      long generation = fixture._coordinator.status().lastAction().actionGeneration();
      int writes = fixture._backend._writes.get();
      fixture._source.publish("source-2", 1, null);
      fixture.tick();
      fixture.tick();
      assertEquals(writes, fixture._backend._writes.get());
      var barrier = fixture._coordinator.status().observationBarrier();
      assertEquals("source-2", barrier.sourceInstanceId());
      assertEquals(generation, barrier.actionGeneration());
    }
  }

  @Test
  public void testOperatorStopClosesSourcesRestoresAndNeverDispatchesALateBarrierCallback() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture._source._blockedBarrier = new CompletableFuture<>();
      fixture.start();
      fixture._coordinator.stop().get(2, TimeUnit.SECONDS);
      assertTrue(fixture._source._closed);
      assertEquals(Phase.STOPPED, fixture._coordinator.status().phase());
      int writes = fixture._backend._writes.get();
      fixture._source._blockedBarrier.complete(new CoordinatedObservation.Barrier("load-session-1", "source", 1,
          fixture._clock.get(), Instant.EPOCH));
      assertEquals(writes, fixture._backend._writes.get());
      assertNull(fixture._coordinator.status().observationBarrier());
    }
  }

  @Test
  public void testLateCallbackFromStoppedExecutionCannotChangeNextCoordinatorOnSameBackend() throws Exception {
    Backend backend = new Backend();
    Map<SettingKey, SettingValue> original = backend.read(Duration.ofSeconds(1)).get().values();
    CompletableFuture<CoordinatedObservation.Barrier> late = new CompletableFuture<>() {
      @Override
      public boolean cancel(boolean interrupt) {
        return false;
      }
    };
    try (Fixture first = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true),
                                    false, backend, "execution-1")) {
      first._source._blockedBarrier = late;
      first.start();
      assertTrue(first._source._captureStarted.await(2, TimeUnit.SECONDS));
      long generation = first._coordinator.status().lastAction().actionGeneration();
      first._coordinator.stop().get(2, TimeUnit.SECONDS);
      var stopped = first._coordinator.status();
      assertEquals(Phase.STOPPED, stopped.phase());
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get().values());

      try (Fixture second = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true),
                                       false, backend, "execution-2")) {
        second._source.publish("source-next", 0, null);
        second.start();
        var running = second._coordinator.status();
        assertEquals("execution-2", running.lastAction().executionId());
        assertEquals(CoordinatedPolicyModel.ActionStatus.CONFIRMED, running.lastAction().status());
        assertEquals("source-next", running.observationBarrier().sourceInstanceId());
        var applied = backend.read(Duration.ofSeconds(1)).get();
        int writes = backend._writes.get();

        assertTrue("the old non-cancellable response must complete while the next execution owns controls",
            late.complete(new CoordinatedObservation.Barrier("load-session-1", "source", generation,
                first._clock.get(), Instant.EPOCH)));
        second.tick();

        assertEquals(writes, backend._writes.get());
        assertEquals(applied, backend.read(Duration.ofSeconds(1)).get());
        assertEquals(stopped, first._coordinator.status());
        var after = second._coordinator.status();
        assertEquals(running.phase(), after.phase());
        assertEquals(running.requested(), after.requested());
        assertEquals(running.applied(), after.applied());
        assertEquals(running.lastAction(), after.lastAction());
        assertEquals(running.observationBarrier(), after.observationBarrier());
        assertEquals(running.effects(), after.effects());
        assertEquals(running.lastDecisionReason(), after.lastDecisionReason());
        assertEquals(0, second._stops.get());
      }
      assertEquals(original, backend.read(Duration.ofSeconds(1)).get().values());
    }
  }

  @Test
  public void testSafetyStopSurvivesManyCoalescedTaskAndTickUpdates() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(false, true, true, null));
      for (int i = 0; i < 1000; i++) {
        fixture._coordinator.publishTasks(fixture.tasks());
      }
      fixture.tick();
      fixture._coordinator.stop().get(2, TimeUnit.SECONDS);
      assertTrue(fixture._stops.get() > 0);
      assertEquals(Phase.STOPPED, fixture._coordinator.status().phase());
    }
  }

  @Test
  public void testUnconfirmedMovementCancellationKeepsLimitsAndBlocksANewLease() throws Exception {
    Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true));
    fixture.start();
    int writes = fixture._backend._writes.get();
    assertThrows(java.util.concurrent.ExecutionException.class,
        () -> fixture._coordinator.failCleanup("UNCONFIRMED_REASSIGNMENT").get(2, TimeUnit.SECONDS));
    assertEquals(writes, fixture._backend._writes.get());
    assertEquals(Phase.CONTROL_ERROR, fixture._coordinator.status().phase());
    assertTrue(fixture._coordinator.failed());
    assertTrue(fixture._coordinator.status().lastDecisionReason().contains("UNCONFIRMED_REASSIGNMENT"));
    assertTrue(fixture._source._closed);
    assertThrows(IllegalStateException.class,
        () -> new RecoveryActuator("next", fixture._backend, Duration.ofSeconds(1), fixture._clock::get));
    fixture._coordinator.close();
  }

  @Test
  public void testSafetyStopBeforeInitialConfirmationFailsReadinessWithoutDispatch() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture._coordinator.onSafety(new CoordinatedPolicyModel.Safety(true, true, false, null));
      assertThrows(java.util.concurrent.ExecutionException.class,
          () -> fixture._coordinator.start("execution", fixture._settings).get(2, TimeUnit.SECONDS));
      assertEquals(0, fixture._backend._writes.get());
    }
  }

  @Test
  public void testFreshRuntimeObservationIsRequiredDespitePreparedSettings() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture._source._cache = null;
      var ready = fixture._coordinator.start("execution", fixture._settings);
      fixture.tick();
      assertEquals(0, fixture._backend._writes.get());
      assertFalse(ready.isDone());
      fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(16));
      fixture.tick();
      assertThrows(java.util.concurrent.ExecutionException.class, () -> ready.get(1, TimeUnit.SECONDS));
      assertEquals(0, fixture._backend._writes.get());
      assertEquals(Phase.CONTROL_ERROR, fixture._coordinator.status().phase());
    }
  }

  @Test
  public void testBarrierRetryExhaustionFailsWithoutInventingFreshnessOrAnAction() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture._source._barrierFailure = true;
      fixture.start();
      int writes = fixture._backend._writes.get();
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      fixture.tick();
      fixture.tick();
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(500));
      fixture.tick();
      fixture.tick();
      assertEquals(3, fixture._source._captures.get());
      assertEquals(Phase.CONTROL_ERROR, fixture._coordinator.status().phase());
      assertNull(fixture._coordinator.status().observationBarrier());
      assertEquals(writes, fixture._backend._writes.get());
      assertTrue(fixture._coordinator.status().lastDecisionReason().startsWith("BARRIER_UNAVAILABLE"));
    }
  }

  @Test
  public void testStaleFallbackDoesNotCaptureBarrierUntilFreshSourceReturns() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture.start();
      int captures = fixture._source._captures.get();
      var old = fixture._source._cache;
      fixture._clock.addAndGet(fixture._settings.observation().maxSnapshotAge().plusSeconds(1).toNanos());
      fixture._source._cache = new RecoveryObservationProvider.CachedObservation(old.value(), fixture._clock.get(),
          old.advancedNanos(), false, "HTTP_503", old.sourceGeneration());
      fixture._source._barrierFailure = true;
      for (int i = 0; i < 20; i++) {
        fixture.tick();
      }
      assertEquals(fixture._settings.concurrency().min(), fixture._coordinator.status().applied().concurrency());
      assertEquals("expired cached data must not start a barrier request", captures, fixture._source._captures.get());
      for (int i = 0; i < 10; i++) {
        fixture._clock.addAndGet(TimeUnit.SECONDS.toNanos(1));
        fixture.tick();
      }
      assertFalse(fixture._coordinator.failed());
      assertEquals(Phase.METRICS_STALE, fixture._coordinator.status().phase());
      assertEquals(0, fixture._stops.get());
      fixture._source._barrierFailure = false;
      fixture._source.publish("source", 0, old.value().snapshotSequence() + 1, null);
      fixture.tick();
      fixture.tick();
      assertNotNull(fixture._coordinator.status().observationBarrier());
      assertEquals(captures + 1, fixture._source._captures.get());
      assertFalse(fixture._coordinator.failed());
    }
  }

  @Test
  public void testThirdBarrierFailureArrivingAfterSnapshotExpiryDoesNotFailOperation() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      fixture._source._barrierFailure = true;
      fixture.start();
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      fixture.tick();
      fixture.tick();
      CompletableFuture<CoordinatedObservation.Barrier> pending = new CompletableFuture<>();
      fixture._source._barrierFailure = false;
      fixture._source._blockedBarrier = pending;
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(500));
      fixture.tick();
      fixture.tick();
      assertEquals(3, fixture._source._captures.get());
      var old = fixture._source._cache;
      fixture._clock.addAndGet(fixture._settings.observation().maxSnapshotAge().plusSeconds(1).toNanos());
      fixture._source._cache = new RecoveryObservationProvider.CachedObservation(old.value(), fixture._clock.get(),
          old.advancedNanos(), false, "HTTP_503", old.sourceGeneration());
      pending.completeExceptionally(new IllegalStateException("source link lost"));
      for (int i = 0; i < 20; i++) {
        fixture.tick();
      }
      assertFalse("an expired source response cannot exhaust the barrier retry budget", fixture._coordinator.failed());
      assertEquals(Phase.METRICS_STALE, fixture._coordinator.status().phase());
      assertEquals(3, fixture._source._captures.get());
      assertEquals(0, fixture._stops.get());
    }
  }

  @Test
  public void testKnownTransportFailureDoesNotRetryBarrierWithinSnapshotGrace() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      CompletableFuture<CoordinatedObservation.Barrier> pending = new CompletableFuture<>();
      fixture._source._blockedBarrier = pending;
      fixture.start();
      assertEquals(1, fixture._source._captures.get());
      var old = fixture._source._cache;
      fixture._source._cache = new RecoveryObservationProvider.CachedObservation(old.value(), fixture._clock.get(),
          old.advancedNanos(), false, "HTTP_503", old.sourceGeneration());
      pending.completeExceptionally(new IllegalStateException("source link lost"));
      fixture._source._blockedBarrier = null;
      fixture._source._barrierFailure = true;
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      fixture.tick();
      fixture.tick();
      fixture._clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(250));
      fixture.tick();
      fixture.tick();
      assertEquals("a known link failure must wait for a valid source update", 1, fixture._source._captures.get());
      assertFalse(fixture._coordinator.failed());
      assertEquals(0, fixture._stops.get());
    }
  }

  @Test
  public void testOldSourceBarrierCallbackCannotPublishAnEffectAfterRestart() throws Exception {
    try (Fixture fixture = new Fixture(snapshot -> new AsyncRecoveryProgressSampler.Backlog(100L, true))) {
      CompletableFuture<CoordinatedObservation.Barrier> old = new CompletableFuture<>();
      fixture._source._blockedBarrier = old;
      fixture.start();
      long generation = fixture._coordinator.status().lastAction().actionGeneration();
      fixture._source.publish("source-2", 1, null);
      CompletableFuture<CoordinatedObservation.Barrier> replacement = new CompletableFuture<>();
      fixture._source._blockedBarrier = replacement;
      old.complete(new CoordinatedObservation.Barrier("load-session-1", "source", generation, fixture._clock.get(), Instant.EPOCH));
      fixture.tick();
      fixture.tick();
      assertNull(fixture._coordinator.status().observationBarrier());
      assertTrue(fixture._coordinator.status().effects().isEmpty());
      replacement.complete(new CoordinatedObservation.Barrier("load-session-1", "source-2", generation,
          fixture._clock.get(), Instant.EPOCH));
      fixture.tick();
      fixture.tick();
      assertEquals("source-2", fixture._coordinator.status().observationBarrier().sourceInstanceId());
      assertEquals(1, fixture._coordinator.status().effects().size());
    }
  }

  private static final class Fixture implements AutoCloseable {
    private final AtomicLong _clock = new AtomicLong(TimeUnit.SECONDS.toNanos(20));
    private final AtomicInteger _stops = new AtomicInteger();
    private final java.util.ArrayList<Integer> _admissions = new java.util.ArrayList<>();
    private final CoordinatedSettings _settings;
    private final Source _source;
    private final Backend _backend;
    private final String _executionId;
    private final RecoveryControlCoordinator _coordinator;

    private Fixture(AsyncRecoveryProgressSampler.MeasurementSource measurement) throws Exception {
      this(measurement, false);
    }

    private Fixture(AsyncRecoveryProgressSampler.MeasurementSource measurement, boolean autoTick) throws Exception {
      this(measurement, autoTick, new Backend(), "execution");
    }

    private Fixture(AsyncRecoveryProgressSampler.MeasurementSource measurement, boolean autoTick,
                    Backend backend, String executionId) throws Exception {
      this(measurement, autoTick, backend, executionId, false);
    }

    private Fixture(AsyncRecoveryProgressSampler.MeasurementSource measurement, boolean autoTick,
                    Backend backend, String executionId, boolean pilot) throws Exception {
      this(measurement, autoTick, backend, executionId, pilot, CoordinatedSettings.Mode.COORDINATED);
    }

    private Fixture(AsyncRecoveryProgressSampler.MeasurementSource measurement, boolean autoTick,
                    Backend backend, String executionId, boolean pilot, CoordinatedSettings.Mode mode) throws Exception {
      _backend = backend;
      _executionId = executionId;
      try (var fixture = getClass().getResourceAsStream("/coordinated-v2/protocol.json")) {
        var template = CoordinatedObservation.parse(new String(fixture.readAllBytes(), StandardCharsets.UTF_8)).settings();
        var c = template.concurrency();
        var concurrency = mode == CoordinatedSettings.Mode.FIXED
            ? new CoordinatedSettings.Concurrency(4, 4, 4, c.step(), c.period(), c.probeWindow(), c.minProgressSamples(),
                c.minGainRatio(), c.maxOfferedRpsChangeRatio(), c.saturationRatio(), c.saturationSamples()) : c;
        _settings = new CoordinatedSettings(template.slo(), mode, template.throttle(), concurrency,
            template.observation(), template.reaction(), template.progress());
      }
      _source = new Source(_settings, _clock);
      var progress = new AsyncRecoveryProgressSampler(measurement,
          autoTick ? _settings.observation().fastPeriod() : Duration.ofDays(1), _clock::get);
      var resources = new RecoveryResourceSampler(null, "load-session-1", Duration.ofSeconds(2), Duration.ofSeconds(6), _clock::get);
      var actuator = new RecoveryActuator(_executionId, _backend, Duration.ofSeconds(pilot ? 10 : 1), _clock::get);
      var profile = pilot ? CoordinatedPilotProfile.parse(CoordinatedPilotProfileTest.profile(), _settings) : null;
      _coordinator = new RecoveryControlCoordinator(_source, progress, resources, actuator, _clock::get,
          _stops::incrementAndGet, _admissions::add, profile, autoTick);
    }

    private void start() throws Exception {
      _coordinator.publishTasks(tasks());
      _coordinator.start(_executionId, _settings).get(2, TimeUnit.SECONDS);
      tick();
      tick();
    }

    private void tick() throws Exception {
      _coordinator.tickForTest().get(2, TimeUnit.SECONDS);
    }

    private void advanceFresh(int seconds) {
      _clock.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
      _source.publish("source", 0, _source._cache.value().snapshotSequence() + 1, _coordinator.status().observationBarrier());
    }

    private void awaitGeneration(long generation) throws Exception {
      for (int attempt = 0; attempt < 100; attempt++) {
        tick();
        var action = _coordinator.status().lastAction();
        if (action.actionGeneration() == generation && action.status() == CoordinatedPolicyModel.ActionStatus.CONFIRMED) {
          tick();
          return;
        }
        Thread.sleep(2);
      }
      fail("Pilot generation was not confirmed: " + generation);
    }

    private AsyncRecoveryProgressSampler.TaskSnapshot tasks() {
      return new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(new AsyncRecoveryProgressSampler.Movement(1,
          new TopicPartition("topic", 0), 1, List.of(2), 100L, false)));
    }

    @Override
    public void close() throws Exception {
      _coordinator.stop().get(2, TimeUnit.SECONDS);
    }
  }

  private static final class Source implements RecoveryObservationProvider {
    private final CoordinatedSettings _settings;
    private final AtomicLong _clock;
    private volatile CachedObservation _cache;
    private volatile Runnable _beforeLatest = () -> { };
    private volatile CompletableFuture<CoordinatedObservation.Barrier> _blockedBarrier;
    private volatile boolean _closed;
    private volatile boolean _barrierFailure;
    private final AtomicInteger _captures = new AtomicInteger();
    private final CountDownLatch _captureStarted = new CountDownLatch(1);

    private Source(CoordinatedSettings settings, AtomicLong clock) {
      _settings = settings;
      _clock = clock;
      publish("source", 0, null);
    }

    private void publish(String source, long generation, CoordinatedObservation.Barrier barrier) {
      publish(source, generation, generation + 1, barrier);
    }

    private void publish(String source, long generation, long sequence, CoordinatedObservation.Barrier barrier) {
      var empty = new CoordinatedObservation.Aggregates(100, 100, 0, 1000.0, 1000.0, 1000.0, 1000.0, Map.of());
      var rates = new CoordinatedObservation.Rates(1000, 1000, 1000, 1000, 100, 100, 100, 100);
      var value = new CoordinatedObservation(2, "load-session-1", source, sequence, Instant.EPOCH,
          _clock.get(), "0".repeat(64), _settings, empty, List.of(), rates, new CoordinatedObservation.Pending(0, null),
          barrier, barrier == null ? null : empty, List.of(), Map.of(), List.of());
      _cache = new CachedObservation(value, _clock.get(), _clock.get(), true, null, generation);
    }

    @Override
    public void start() { }

    @Override
    public CachedObservation latest() {
      _beforeLatest.run();
      return _cache;
    }

    @Override
    public CompletableFuture<CoordinatedObservation.Barrier> captureBarrier(String session, String source, long generation) {
      _captures.incrementAndGet();
      _captureStarted.countDown();
      if (_barrierFailure) {
        return CompletableFuture.failedFuture(new IllegalStateException("barrier unavailable"));
      }
      return _blockedBarrier == null ? CompletableFuture.completedFuture(new CoordinatedObservation.Barrier(session, source, generation,
          _cache.value().sourceElapsedNanos(), Instant.EPOCH)) : _blockedBarrier;
    }

    @Override
    public void close() {
      _closed = true;
    }
  }

  private static final class Backend implements RecoveryActuator.Backend {
    private final Map<SettingKey, SettingValue> _values = new HashMap<>(Map.of(
        SettingKey.broker(1, "leader.replication.throttled.rate"), SettingValue.dynamic("100"),
        SettingKey.broker(1, "follower.replication.throttled.rate"), SettingValue.dynamic("100"),
        SettingKey.globalC(), SettingValue.local(null)));
    private final AtomicInteger _writes = new AtomicInteger();
    private volatile boolean _rejectRestore;
    private volatile CoordinatedPolicyModel.ConfigWrites _configWrites;
    private volatile CompletableFuture<Void> _writeAck;

    @Override
    public Set<String> flagsToDisable() {
      return _values.containsKey(SettingKey.flag("interBrokerMetrics")) ? Set.of("interBrokerMetrics") : Set.of();
    }

    @Override
    public CoordinatedPolicyModel.ConfigWrites configWrites() {
      return _configWrites;
    }

    @Override
    public synchronized CompletableFuture<RecoveryActuator.ControlSnapshot> read(Duration timeout) {
      String requested = _values.get(SettingKey.globalC()).value();
      return CompletableFuture.completedFuture(new RecoveryActuator.ControlSnapshot(_values,
          requested == null ? 6 : Integer.parseInt(requested), true));
    }

    @Override
    public synchronized CompletableFuture<Void> write(Map<SettingKey, SettingValue> changes, Duration timeout) {
      _writes.incrementAndGet();
      if (_rejectRestore && changes.containsValue(SettingValue.dynamic("100"))) {
        return CompletableFuture.failedFuture(new IllegalStateException("restore rejected"));
      }
      _values.putAll(changes);
      return _writeAck == null ? CompletableFuture.completedFuture(null) : _writeAck;
    }
  }
}
