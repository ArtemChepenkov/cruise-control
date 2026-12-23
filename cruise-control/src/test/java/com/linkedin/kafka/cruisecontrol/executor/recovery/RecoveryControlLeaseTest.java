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

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingKey;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryControlLease.SettingValue;
import static org.junit.Assert.*;


/** Ownership is retained until verified cleanup, and external changes are never restoration targets. */
public class RecoveryControlLeaseTest {
  @Test
  public void testExclusiveAcquisitionAndNullableOriginalValues() {
    Object scope = new Object();
    var lease = RecoveryControlLease.acquire("execution", scope);
    lease.capture(Map.of(SettingKey.globalC(), SettingValue.local(null)));
    assertNull(lease.originalValues().get(SettingKey.globalC()).value());
    assertThrows(IllegalStateException.class, () -> RecoveryControlLease.acquire("second", scope));
    lease.close();
    var next = RecoveryControlLease.acquire("second", scope);
    next.close();
  }

  @Test
  public void testGenerationAndStopFenceDispatchWithoutWaitingForIo() {
    var lease = RecoveryControlLease.acquire("execution", new Object());
    lease.capture(Map.of(SettingKey.globalC(), SettingValue.local(null)));
    assertTrue(lease.reserve("execution", 2));
    assertFalse(lease.reserve("execution", 1));
    assertFalse(lease.reserve("foreign", 3));
    assertEquals(2, lease.generation());
    lease.close();
    assertThrows(IllegalStateException.class, () -> lease.dispatch(2,
        Map.of(SettingKey.globalC(), SettingValue.local("1")), () -> failDispatch()));
  }

  @Test
  public void testPartialWritesAndExternalChangesRestoreOnlyLastOwnedValues() {
    var first = SettingKey.broker(1, "leader.replication.throttled.rate");
    var second = SettingKey.broker(2, "leader.replication.throttled.rate");
    var original = Map.of(first, SettingValue.inherited("100"), second, SettingValue.dynamic("200"));
    var lease = RecoveryControlLease.acquire("execution", new Object());
    lease.capture(original);
    lease.reserve("execution", 1);
    lease.dispatch(1, Map.of(first, SettingValue.dynamic("10"), second, SettingValue.dynamic("10")),
        () -> CompletableFuture.completedFuture(null));
    assertEquals(RecoveryControlLease.Ownership.VALID,
        lease.reconcile(Map.of(first, SettingValue.dynamic("10"), second, SettingValue.dynamic("200"))));
    var observed = Map.of(first, SettingValue.dynamic("777"), second, SettingValue.dynamic("200"));
    assertEquals(RecoveryControlLease.Ownership.LOST, lease.reconcile(observed));
    assertFalse(lease.restorationValues(observed).containsKey(first));
    assertTrue(lease.restorationValues(observed).isEmpty());
    assertTrue(lease.closed());
  }

  @Test
  public void testOldReadBackDoesNotForgetTheTargetOfAnUnsettledWrite() {
    SettingKey key = SettingKey.broker(1, "leader.replication.throttled.rate");
    var lease = RecoveryControlLease.acquire("execution", new Object());
    lease.capture(Map.of(key, SettingValue.dynamic("100")));
    lease.reserve("execution", 1);
    CompletableFuture<Void> pending = new CompletableFuture<>();
    lease.dispatch(1, Map.of(key, SettingValue.dynamic("10")), () -> pending);
    assertEquals(RecoveryControlLease.Ownership.VALID, lease.reconcile(Map.of(key, SettingValue.dynamic("100"))));
    pending.complete(null);
    assertEquals(RecoveryControlLease.Ownership.VALID, lease.reconcile(Map.of(key, SettingValue.dynamic("10"))));
    assertEquals(SettingValue.dynamic("10"), lease.lastOwnedValues().get(key));
    lease.close();
  }

  @Test
  public void testTerminatedActuatorCannotDispatchCleanupAfterClose() {
    var lease = RecoveryControlLease.acquire("execution", new Object());
    lease.capture(Map.of(SettingKey.globalC(), SettingValue.local(null)));
    lease.terminate();
    assertThrows(IllegalStateException.class,
        () -> lease.dispatchRestore(Map.of(SettingKey.globalC(), SettingValue.local(null)), () -> failDispatch()));
  }

  private static CompletableFuture<Void> failDispatch() {
    fail("a stopped lease dispatched a write");
    return CompletableFuture.completedFuture(null);
  }
}
