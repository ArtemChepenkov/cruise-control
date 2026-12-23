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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.Test;

import static org.easymock.EasyMock.expect;
import static org.easymock.EasyMock.mock;
import static org.easymock.EasyMock.replay;
import static org.easymock.EasyMock.verify;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;


/** Verifies independent progress collection and the distinction between measured and estimated backlog. */
public class AsyncRecoveryProgressSamplerTest {
  private static final Duration PERIOD = Duration.ofDays(1);
  private static final TopicPartition FIRST = new TopicPartition("v2-progress", 0);
  private static final TopicPartition SECOND = new TopicPartition("v2-progress", 1);

  @Test
  public void testZeroCopyMovementCountsForAdmissionWithoutKafkaIo() {
    Admin admin = mock(Admin.class);
    replay(admin);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(
          new AsyncRecoveryProgressSampler.Movement(1, FIRST, 99, List.of(), null, true))));
      sampler.sampleOnce();
      assertEquals(Long.valueOf(0), sampler.latest().remainingBytes());
      assertTrue(sampler.latest().measured());
      assertEquals(1, sampler.latest().active());
      assertEquals(0, sampler.latest().pending());
    }
    verify(admin);
  }

  @Test
  public void testMixedSnapshotQueriesOnlyCopyNeededBrokers() {
    Admin admin = mock(Admin.class);
    DescribeLogDirsResult description = mock(DescribeLogDirsResult.class);
    expect(admin.describeLogDirs(Set.of(1, 2))).andReturn(description);
    expect(description.descriptions()).andReturn(Map.of(
        1, directory(Map.of(SECOND, new ReplicaInfo(100, 0, false))), 2, directory(Map.of())));
    replay(admin, description);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(
          new AsyncRecoveryProgressSampler.Movement(1, FIRST, 99, List.of(), null, true), movement(2, SECOND, 100L, false))));
      sampler.sampleOnce();
      assertEquals(Long.valueOf(100), sampler.latest().remainingBytes());
      assertTrue(sampler.latest().measured());
      assertEquals(1, sampler.latest().active());
      assertEquals(1, sampler.latest().pending());
    }
    verify(admin, description);
  }

  @Test
  public void testKafkaBacklogIncludesMeasuredPendingWorkAndActiveLag() {
    Admin admin = mock(Admin.class);
    DescribeLogDirsResult description = mock(DescribeLogDirsResult.class);
    expect(admin.describeLogDirs(Set.of(1, 2))).andReturn(description);
    expect(description.descriptions()).andReturn(Map.of(
        1, directory(Map.of(FIRST, new ReplicaInfo(100, 0, false), SECOND, new ReplicaInfo(50, 0, false))),
        2, directory(Map.of(FIRST, new ReplicaInfo(40, 0, false)))));
    replay(admin, description);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(
          movement(1, FIRST, 999L, true), movement(2, SECOND, 999L, false))));
      sampler.sampleOnce();
      assertEquals(Long.valueOf(110), sampler.latest().remainingBytes());
      assertTrue(sampler.latest().measured());
      assertEquals(1, sampler.latest().active());
      assertEquals(1, sampler.latest().pending());
      assertNull(sampler.latest().netBytesPerSecond());
    }
    verify(admin, description);
  }

  @Test
  public void testDirectoryFailureMakesTheWholeBacklogEstimated() {
    Admin admin = mock(Admin.class);
    DescribeLogDirsResult description = mock(DescribeLogDirsResult.class);
    expect(admin.describeLogDirs(Set.of(1, 2))).andReturn(description);
    expect(description.descriptions()).andReturn(Map.of(1, directory(Map.of()), 2, directory(Map.of())));
    replay(admin, description);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(tasks(true));
      sampler.sampleOnce();
      assertEquals(Long.valueOf(120), sampler.latest().remainingBytes());
      assertFalse(sampler.latest().measured());
      assertNull(sampler.latest().netBytesPerSecond());
    }
    verify(admin, description);
  }

  @Test
  public void testEstimatedPendingBytesDoNotBecomeMeasuredBecauseActiveBytesAreKnown() {
    Admin admin = mock(Admin.class);
    DescribeLogDirsResult description = mock(DescribeLogDirsResult.class);
    expect(admin.describeLogDirs(Set.of(1, 2, 3))).andReturn(description);
    expect(description.descriptions()).andReturn(Map.of(
        1, directory(Map.of(FIRST, new ReplicaInfo(100, 0, false), SECOND, new ReplicaInfo(50, 0, false))),
        2, directory(Map.of(FIRST, new ReplicaInfo(40, 0, false))),
        3, KafkaFuture.completedFuture(Map.of("/failed", new LogDirDescription(new KafkaStorageException("offline"), Map.of())))));
    replay(admin, description);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(
          movement(1, FIRST, 999L, true),
          new AsyncRecoveryProgressSampler.Movement(2, SECOND, 1, List.of(3), 77L, false))));
      sampler.sampleOnce();
      assertEquals(Long.valueOf(137), sampler.latest().remainingBytes());
      assertFalse(sampler.latest().measured());
      assertNull(sampler.latest().netBytesPerSecond());
    }
    verify(admin, description);
  }

  @Test
  public void testCloseCancelsBlockedKafkaDescriptionFutures() throws Exception {
    Set<Long> before = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());
    Admin admin = mock(Admin.class);
    DescribeLogDirsResult description = mock(DescribeLogDirsResult.class);
    var source = new KafkaFutureImpl<Map<String, LogDirDescription>>();
    var target = new KafkaFutureImpl<Map<String, LogDirDescription>>();
    CountDownLatch described = new CountDownLatch(1);
    expect(admin.describeLogDirs(Set.of(1, 2))).andReturn(description);
    expect(description.descriptions()).andAnswer(() -> {
      described.countDown();
      return Map.of(1, source, 2, target);
    });
    replay(admin, description);
    try (var sampler = new AsyncRecoveryProgressSampler(admin, PERIOD, () -> 0L)) {
      sampler.publishTasks(tasks(true));
      sampler.start();
      assertTrue(described.await(3, TimeUnit.SECONDS));
      assertNull(sampler.latest());
      List<Thread> owned = Thread.getAllStackTraces().keySet().stream()
          .filter(thread -> "recovery-progress-sampler".equals(thread.getName()) && !before.contains(thread.getId())).toList();
      assertEquals("the blocked Kafka query must run on this sampler's actual worker", 1, owned.size());
      sampler.close();
      for (KafkaFuture<?> future : List.of(source, target)) {
        try {
          future.get(3, TimeUnit.SECONDS);
          throw new AssertionError("blocked Kafka future was not cancelled");
        } catch (CancellationException expected) {
          assertTrue(future.isCancelled());
        }
      }
      TimeUnit.SECONDS.timedJoin(owned.get(0), 3);
      assertFalse("owned sampler survived close during blocked Kafka I/O", owned.get(0).isAlive());
      assertNull(sampler.latest());
    }
    verify(admin, description);
  }

  @Test
  public void testNetProgressIsSignedAndUsesMonotonicElapsedTime() {
    AtomicLong now = new AtomicLong();
    AtomicLong remaining = new AtomicLong(100);
    try (var sampler = new AsyncRecoveryProgressSampler(
        snapshot -> new AsyncRecoveryProgressSampler.Backlog(remaining.get(), true), PERIOD, now::get)) {
      sampler.publishTasks(tasks(true));
      sampler.sampleOnce();
      now.set(TimeUnit.SECONDS.toNanos(2));
      remaining.set(80);
      sampler.sampleOnce();
      assertEquals(10.0, sampler.latest().netBytesPerSecond(), 0.0001);
      now.set(TimeUnit.SECONDS.toNanos(4));
      remaining.set(90);
      sampler.sampleOnce();
      assertEquals(-5.0, sampler.latest().netBytesPerSecond(), 0.0001);
    }
  }

  @Test
  public void testAdmissionKeepsTheGroupButCompletionAndQualitySwitchResetProgress() {
    AtomicLong now = new AtomicLong();
    AtomicInteger calls = new AtomicInteger();
    try (var sampler = new AsyncRecoveryProgressSampler(snapshot ->
        new AsyncRecoveryProgressSampler.Backlog(100L - calls.getAndIncrement() * 10L, calls.get() != 3), PERIOD, now::get)) {
      sampler.publishTasks(tasks(false));
      sampler.sampleOnce();
      String group = sampler.latest().taskGroupId();
      sampler.publishTasks(tasks(true));
      now.set(TimeUnit.SECONDS.toNanos(2));
      sampler.sampleOnce();
      assertEquals(group, sampler.latest().taskGroupId());
      assertEquals(5.0, sampler.latest().netBytesPerSecond(), 0.0001);
      now.set(TimeUnit.SECONDS.toNanos(4));
      sampler.sampleOnce();
      assertFalse(sampler.latest().measured());
      assertNull(sampler.latest().netBytesPerSecond());
      now.set(TimeUnit.SECONDS.toNanos(6));
      sampler.sampleOnce();
      assertNull(sampler.latest().netBytesPerSecond());
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of()));
      assertNull(sampler.latest());
      now.set(TimeUnit.SECONDS.toNanos(8));
      sampler.sampleOnce();
      assertNotEquals(group, sampler.latest().taskGroupId());
      assertNull(sampler.latest().netBytesPerSecond());
    }
  }

  @Test
  public void testEstimatedGapRemainsVisibleWhenConsumerMissesIntermediateSnapshots() {
    assertQualityGapRemainsVisible(80L);
  }

  @Test
  public void testUnknownGapRemainsVisibleWhenConsumerMissesIntermediateSnapshots() {
    assertQualityGapRemainsVisible(null);
  }

  private void assertQualityGapRemainsVisible(Long intermediateBytes) {
    AtomicLong now = new AtomicLong();
    AtomicReference<AsyncRecoveryProgressSampler.Backlog> backlog = new AtomicReference<>(
        new AsyncRecoveryProgressSampler.Backlog(100L, true));
    try (var sampler = new AsyncRecoveryProgressSampler(snapshot -> backlog.get(), PERIOD, now::get)) {
      sampler.publishTasks(tasks(true));
      sampler.sampleOnce();
      String initialGroup = sampler.latest().taskGroupId();
      now.set(TimeUnit.SECONDS.toNanos(2));
      backlog.set(new AsyncRecoveryProgressSampler.Backlog(intermediateBytes, false));
      sampler.sampleOnce();
      // The consumer does not read the intervening estimated or unavailable result.
      now.set(TimeUnit.SECONDS.toNanos(4));
      backlog.set(new AsyncRecoveryProgressSampler.Backlog(70L, true));
      sampler.sampleOnce();
      String recoveredGroup = sampler.latest().taskGroupId();
      assertNotEquals(initialGroup, recoveredGroup);
      assertTrue(sampler.latest().measured());
      assertNull(sampler.latest().netBytesPerSecond());
      now.set(TimeUnit.SECONDS.toNanos(6));
      backlog.set(new AsyncRecoveryProgressSampler.Backlog(60L, true));
      sampler.sampleOnce();
      assertEquals(recoveredGroup, sampler.latest().taskGroupId());
      assertEquals(5.0, sampler.latest().netBytesPerSecond(), 0.0001);
    }
  }

  @Test
  public void testSlowSamplingDoesNotBlockLatestAndCloseFencesItsResult() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CountDownLatch returned = new CountDownLatch(1);
    var readers = Executors.newSingleThreadExecutor();
    var sampler = new AsyncRecoveryProgressSampler(snapshot -> {
      entered.countDown();
      try {
        release.await();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
      returned.countDown();
      return new AsyncRecoveryProgressSampler.Backlog(10L, true);
    }, PERIOD, () -> 0L);
    try {
      sampler.publishTasks(tasks(true));
      sampler.start();
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      assertNull(readers.submit(sampler::latest).get(500, TimeUnit.MILLISECONDS));
      sampler.close();
      release.countDown();
      assertTrue(returned.await(3, TimeUnit.SECONDS));
      assertNull(sampler.latest());
      sampler.close();
    } finally {
      release.countDown();
      sampler.close();
      readers.shutdownNow();
    }
  }

  @Test
  public void testChangedPlanDuringIoCannotPublishAnOldMeasurement() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    var worker = Executors.newSingleThreadExecutor();
    try (var sampler = new AsyncRecoveryProgressSampler(snapshot -> {
      entered.countDown();
      release.await();
      return new AsyncRecoveryProgressSampler.Backlog(10L, true);
    }, PERIOD, () -> 0L)) {
      sampler.publishTasks(tasks(true));
      var operation = worker.submit(sampler::sampleOnce);
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      sampler.publishTasks(new AsyncRecoveryProgressSampler.TaskSnapshot("new-plan", List.of()));
      release.countDown();
      operation.get(3, TimeUnit.SECONDS);
      assertNull(sampler.latest());
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  public void testTaskSnapshotDoesNotRetainMutableCollections() {
    List<Integer> targets = new ArrayList<>(List.of(2));
    var task = new AsyncRecoveryProgressSampler.Movement(1, FIRST, 1, targets, 120L, true);
    List<AsyncRecoveryProgressSampler.Movement> source = new ArrayList<>(List.of(task));
    var snapshot = new AsyncRecoveryProgressSampler.TaskSnapshot("plan", source);
    targets.clear();
    source.clear();
    assertEquals(1, snapshot.movements().size());
    assertEquals(List.of(2), snapshot.movements().get(0).targetBrokers());
  }

  @Test
  public void testAdmissionDuringIoKeepsTheMeasurementAndPublishesCurrentRoles() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    var worker = Executors.newSingleThreadExecutor();
    try (var sampler = new AsyncRecoveryProgressSampler(snapshot -> {
      entered.countDown();
      release.await();
      return new AsyncRecoveryProgressSampler.Backlog(10L, true);
    }, PERIOD, () -> 0L)) {
      sampler.publishTasks(tasks(false));
      var operation = worker.submit(sampler::sampleOnce);
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      sampler.publishTasks(tasks(true));
      release.countDown();
      operation.get(3, TimeUnit.SECONDS);
      assertEquals(Long.valueOf(10), sampler.latest().remainingBytes());
      assertEquals(1, sampler.latest().active());
      assertEquals(0, sampler.latest().pending());
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  public void testConcurrentRefreshDoesNotStartASecondMeasurement() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger calls = new AtomicInteger();
    var workers = Executors.newFixedThreadPool(2);
    try (var sampler = new AsyncRecoveryProgressSampler(snapshot -> {
      calls.incrementAndGet();
      entered.countDown();
      release.await();
      return new AsyncRecoveryProgressSampler.Backlog(10L, true);
    }, PERIOD, () -> 0L)) {
      sampler.publishTasks(tasks(true));
      var first = workers.submit(sampler::sampleOnce);
      assertTrue(entered.await(3, TimeUnit.SECONDS));
      workers.submit(sampler::sampleOnce).get(500, TimeUnit.MILLISECONDS);
      assertEquals(1, calls.get());
      release.countDown();
      first.get(3, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  private static AsyncRecoveryProgressSampler.TaskSnapshot tasks(boolean active) {
    return new AsyncRecoveryProgressSampler.TaskSnapshot("plan", List.of(movement(1, FIRST, 120L, active)));
  }

  private static AsyncRecoveryProgressSampler.Movement movement(long id, TopicPartition partition, Long estimate, boolean active) {
    return new AsyncRecoveryProgressSampler.Movement(id, partition, 1, List.of(2), estimate, active);
  }

  private static KafkaFuture<Map<String, LogDirDescription>> directory(Map<TopicPartition, ReplicaInfo> replicas) {
    return KafkaFuture.completedFuture(Map.of("/kafka", new LogDirDescription(null, replicas)));
  }
}
