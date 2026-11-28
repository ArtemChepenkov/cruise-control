/*
 * Copyright 2026 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.executor;

import java.util.Collections;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.easymock.EasyMock;
import org.junit.Test;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Configuration read-back must be prompt, bounded and must never accept an unavailable observation. */
public class ReplicationThrottleConfigWaitTest {
  private static final ConfigResource RESOURCE = new ConfigResource(ConfigResource.Type.TOPIC, "config-wait-test");
  private static final String KEY = "leader.replication.throttled.replicas";
  private static final AlterConfigOp DELETE = new AlterConfigOp(new ConfigEntry(KEY, null), AlterConfigOp.OpType.DELETE);

  @Test(timeout = 3000)
  public void testBriefPropagationDelayDoesNotCauseTenSecondSleep() throws Exception {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult stale = configs(new Config(Collections.singletonList(new ConfigEntry(KEY, "0:1"))));
    DescribeConfigsResult restored = configs(new Config(Collections.emptyList()));
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andReturn(stale).andReturn(restored);
    EasyMock.replay(admin);

    new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE));

    EasyMock.verify(admin);
  }

  @Test
  public void testFailedReadCannotConfirmConfiguration() {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult failed = EasyMock.mock(DescribeConfigsResult.class);
    KafkaFutureImpl<Map<ConfigResource, Config>> future = new KafkaFutureImpl<>();
    future.completeExceptionally(new IllegalStateException("read unavailable"));
    EasyMock.expect(failed.all()).andReturn(future);
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andReturn(failed);
    EasyMock.replay(admin, failed);

    assertThrows(ExecutionException.class, () ->
        new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE)));

    EasyMock.verify(admin, failed);
  }

  @Test(timeout = 5000)
  public void testPersistentMismatchExhaustsAttemptsPromptly() {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult stale = configs(new Config(Collections.singletonList(new ConfigEntry(KEY, "0:1"))));
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andReturn(stale).times(3);
    EasyMock.replay(admin);

    assertThrows(IllegalStateException.class, () ->
        new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE)));

    EasyMock.verify(admin);
  }

  @Test
  public void testInterruptedThreadCannotReportVerificationSuccess() {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    EasyMock.replay(admin);
    try {
      Thread.currentThread().interrupt();
      assertThrows(InterruptedException.class, () ->
          new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE)));
      assertFalse(Thread.currentThread().isInterrupted());
      EasyMock.verify(admin);
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testReadTimeoutCannotConfirmConfiguration() {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult failed = EasyMock.mock(DescribeConfigsResult.class);
    @SuppressWarnings("unchecked") KafkaFuture<Map<ConfigResource, Config>> future = EasyMock.mock(KafkaFuture.class);
    try {
      EasyMock.expect(future.get(EasyMock.anyLong(), EasyMock.anyObject())).andThrow(new TimeoutException("read deadline"));
    } catch (InterruptedException | ExecutionException | TimeoutException impossible) {
      throw new AssertionError(impossible);
    }
    EasyMock.expect(failed.all()).andReturn(future);
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andReturn(failed);
    EasyMock.replay(admin, failed, future);

    assertThrows(TimeoutException.class, () ->
        new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE)));

    EasyMock.verify(admin, failed, future);
  }

  @Test(timeout = 5000)
  public void testReadTimeoutUsesRemainingBudget() throws Exception {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult result = EasyMock.mock(DescribeConfigsResult.class);
    @SuppressWarnings("unchecked") KafkaFuture<Map<ConfigResource, Config>> future = EasyMock.mock(KafkaFuture.class);
    List<Long> timeouts = new ArrayList<>();
    EasyMock.expect(future.get(EasyMock.anyLong(), EasyMock.eq(TimeUnit.NANOSECONDS))).andAnswer(() -> {
      timeouts.add(EasyMock.getCurrentArgument(0));
      Config config = timeouts.size() == 1
          ? new Config(Collections.singletonList(new ConfigEntry(KEY, "0:1"))) : new Config(Collections.emptyList());
      return Map.of(RESOURCE, config);
    }).times(2);
    EasyMock.expect(result.all()).andReturn(future).times(2);
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andReturn(result).times(2);
    EasyMock.replay(admin, result, future);

    new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE));

    assertTrue(timeouts.get(0) <= TimeUnit.SECONDS.toNanos(30));
    assertTrue(timeouts.get(1) < timeouts.get(0));
    EasyMock.verify(admin, result, future);
  }

  @Test(timeout = 5000)
  public void testInterruptionDuringPropagationWaitIsReported() throws Exception {
    AdminClient admin = EasyMock.strictMock(AdminClient.class);
    DescribeConfigsResult stale = configs(new Config(Collections.singletonList(new ConfigEntry(KEY, "0:1"))));
    CountDownLatch observed = new CountDownLatch(1);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    EasyMock.expect(admin.describeConfigs(Collections.singletonList(RESOURCE))).andAnswer(() -> {
      observed.countDown();
      return stale;
    });
    EasyMock.replay(admin);
    Thread worker = new Thread(() -> {
      try {
        new ReplicationThrottleHelper(admin, 1024L, 3).waitForConfigs(RESOURCE, Collections.singletonList(DELETE));
      } catch (Throwable thrown) {
        failure.set(thrown);
      }
    }, "config-wait-interruption-test");
    worker.start();
    try {
      assertTrue(observed.await(2, TimeUnit.SECONDS));
      worker.interrupt();
      worker.join(2000);
      assertFalse(worker.isAlive());
      assertEquals(InterruptedException.class, failure.get().getClass());
      EasyMock.verify(admin);
    } finally {
      worker.interrupt();
      worker.join(1000);
    }
  }

  private static DescribeConfigsResult configs(Config config) {
    DescribeConfigsResult result = EasyMock.mock(DescribeConfigsResult.class);
    EasyMock.expect(result.all()).andReturn(KafkaFuture.completedFuture(Map.of(RESOURCE, config))).anyTimes();
    EasyMock.replay(result);
    return result;
  }
}
