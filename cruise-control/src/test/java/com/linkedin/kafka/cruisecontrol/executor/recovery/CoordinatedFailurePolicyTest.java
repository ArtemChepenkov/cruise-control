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

import java.util.List;
import org.junit.Test;

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.AdmissionState.DRAINING_TO_LIMIT;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.FALLBACK;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.NONE;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Phase.CONSTRAINT_CONFLICT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;


/** Failure recovery does not trade an unknown measurement for a healthy zero. */
public class CoordinatedFailurePolicyTest {
  private static final long MIB = 1024L * 1024;

  @Test
  public void testFixedPolicyHoldsItsLimitsForHealthyBadAndStaleObservations() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.FIXED).rate(3 * MIB)
        .freshEpoch(1, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals("FIXED_LIMITS", h.decision().reason());
    h.advanceMillis(2000).freshEpoch(2, 3000, 100, 10, 10);
    assertEquals(NONE, h.tick().coordinate());
    h.snapshotAgeMillis(6001);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(3 * MIB, h.decision().target().rateBytesPerSecond());
    assertEquals(2, h.decision().target().concurrency());
  }

  @Test
  public void testFixedPolicyRetainsStopAndOwnershipProtection() {
    var stopped = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.FIXED).safetyStop(true);
    assertEquals(CoordinatedPolicyModel.Coordinate.STOP, stopped.tick().coordinate());
    var invalid = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.FIXED).blocked("CONTROL_ERROR");
    assertEquals(NONE, invalid.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.CONTROL_ERROR, invalid.state().phase());
  }

  @Test
  public void testActualAdmissionMustDrainBeforeMinimumConstraintConflict() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).concurrency(1)
        .activeAndPending(3, 10).freshEpoch(1, 3000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(DRAINING_TO_LIMIT, h.state().admissionState());
    assertNotEquals(CONSTRAINT_CONFLICT, h.state().phase());
    h.activeAndPending(1, 10).advanceMillis(2000).freshEpoch(2, 3000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(CONSTRAINT_CONFLICT, h.state().phase());
    assertTrue(h.decision().target().rateBytesPerSecond() > 0);
    assertTrue(h.decision().target().concurrency() > 0);
  }

  @Test
  public void testFirstMissBlocksGrowthAndStaleMovesBothCoordinatesOnce() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).rate(3 * MIB).concurrency(3)
        .freshEpoch(1, 1000, 100, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(2, 1000, 100, 0, 0).missingUpdate(true);
    assertEquals(NONE, h.tick().coordinate());
    h.snapshotAgeMillis(6000);
    assertEquals(NONE, h.tick().coordinate());
    h.snapshotAgeMillis(6001);
    assertEquals(FALLBACK, h.tick().coordinate());
    assertEquals(MIB, h.decision().target().rateBytesPerSecond());
    assertEquals(1, h.decision().target().concurrency());
    assertEquals("METRICS_STALE", h.decision().reason());
    h.confirmDecision();
    assertEquals(NONE, h.tick().coordinate());
  }

  @Test
  public void testRateOnlyStalePreservesItsFixedConcurrency() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).concurrency(3).snapshotAgeMillis(6001);
    assertEquals(FALLBACK, h.tick().coordinate());
    assertEquals(3, h.decision().target().concurrency());
  }

  @Test
  public void testStaleCannotStartOverlappingWriteOrOverrideStopAndOwnership() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).blocked("IN_FLIGHT").snapshotAgeMillis(6001);
    assertEquals(NONE, h.tick().coordinate());
    var stopped = CoordinatedPolicyHarness.pilot().snapshotAgeMillis(6001).safetyStop(true);
    assertEquals(CoordinatedPolicyModel.Coordinate.STOP, stopped.tick().coordinate());
    var invalid = CoordinatedPolicyHarness.pilot().snapshotAgeMillis(6001).blocked("CONTROL_ERROR");
    assertEquals(NONE, invalid.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.CONTROL_ERROR, invalid.state().phase());
  }

  @Test
  public void testTwoFreshEpochsAfterStaleReturnThroughObservingAndTracking() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).snapshotAgeMillis(6001);
    h.tick();
    h.confirmDecision();
    h.missingUpdate(false).advanceMillis(4000).freshEpoch(1, 1000, 60, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.snapshotOnly();
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.OBSERVING, h.state().phase());
    assertTrue(h.state().recovering());
    h.advanceMillis(2000).freshEpoch(2, 1000, 60, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.TRACKING, h.state().phase());
    assertTrue(h.state().startupExited());
  }

  @Test
  public void testMeasuredLowProgressNeedsTwentySecondsAndDuplicateCannotExtendIt() {
    var h = CoordinatedPolicyHarness.pilot().blocked("NO_WORK").freshEpoch(1, 1000, 100, 0, 0)
        .progressSamples(List.of(0.0), true, "plan");
    h.tick();
    for (int i = 0; i < 9; i++) {
      CoordinatedConcurrencyPolicyTest.next(h, 0, "plan");
    }
    assertFalse(h.decision().qualityFlags().contains("PROGRESS_STALLED"));
    CoordinatedConcurrencyPolicyTest.next(h, 0, "plan");
    assertTrue(h.decision().qualityFlags().contains("PROGRESS_STALLED"));
    assertEquals(NONE, h.decision().coordinate());
    h.advanceMillis(7000).freshEpoch(20, 1000, 100, 0, 0);
    h.tick();
    assertFalse(h.decision().qualityFlags().contains("PROGRESS_STALLED"));
  }

  @Test
  public void testEstimatedOrIncompatibleProgressCannotContinueStalledTimer() {
    for (boolean measured : List.of(false, true)) {
      var h = CoordinatedPolicyHarness.pilot().blocked("NO_WORK").freshEpoch(1, 1000, 100, 0, 0)
          .progressSamples(List.of(0.0), true, "plan");
      h.tick();
      for (int i = 0; i < 9; i++) {
        CoordinatedConcurrencyPolicyTest.next(h, 0, "plan");
      }
      h.advanceMillis(2000).freshEpoch(11, 1000, 100, 0, 0).progressSamples(List.of(0.0), measured, "new-quality-group");
      h.tick();
      assertFalse(h.decision().qualityFlags().contains("PROGRESS_STALLED"));
    }
  }

  @Test
  public void testKnownSaturationNeedsTwoNewSamplesButUnknownCapacityDoesNotBlockAsSaturation() {
    var h = CoordinatedConcurrencyPolicyTest.ready(1000).resource(1, .95, "CPU_QUOTA", 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(9, 1000, 100, 0, 0).progressSamples(List.of(1000.0), true, "plan")
        .resource(2, .95, "CPU_QUOTA", 0);
    assertEquals(NONE, h.tick().coordinate());
    assertTrue(h.decision().qualityFlags().contains("RESOURCE_SATURATED"));
    var unknown = CoordinatedConcurrencyPolicyTest.ready(1000).resource(1, null, null, 0);
    CoordinatedConcurrencyPolicyTest.next(unknown, 1000, "plan");
    assertEquals(CoordinatedPolicyModel.Coordinate.CONCURRENCY, unknown.decision().coordinate());
    assertNotEquals(CoordinatedPolicyModel.Phase.METRICS_STALE, unknown.state().phase());
  }

  @Test
  public void testResourceGenerationOrCapacityChangeBreaksSaturationStreak() {
    for (boolean generationChange : List.of(false, true)) {
      var h = CoordinatedConcurrencyPolicyTest.ready(1000).resource(1, .95, "CPU_QUOTA", 0);
      h.tick();
      h.advanceMillis(2000).freshEpoch(9, 1000, 100, 0, 0).progressSamples(List.of(1000.0), true, "plan")
          .resource(2, .95, generationChange ? "CPU_QUOTA" : "changed-capacity", generationChange ? 1 : 0);
      assertEquals(CoordinatedPolicyModel.Coordinate.CONCURRENCY, h.tick().coordinate());
    }
  }

  @Test
  public void testDuplicateResourceSequenceOrReceiptCannotBecomeSecondSaturationSample() {
    for (boolean sameSequence : List.of(false, true)) {
      var h = CoordinatedConcurrencyPolicyTest.ready(1000).resource(1, .95, "CPU_QUOTA", 0);
      long oldReceipt = h.input().nowNanos();
      h.tick();
      h.advanceMillis(2000).freshEpoch(9, 1000, 100, 0, 0).progressSamples(List.of(1000.0), true, "plan")
          .resource(sameSequence ? 1 : 2, .95, "CPU_QUOTA", 0, sameSequence ? oldReceipt + 2_000_000_000L : oldReceipt);
      assertEquals(CoordinatedPolicyModel.Coordinate.CONCURRENCY, h.tick().coordinate());
      assertFalse(h.decision().qualityFlags().contains("RESOURCE_SATURATED"));
    }
  }

  @Test
  public void testMinIsrStopTakesPriorityOverStaleFallback() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).snapshotAgeMillis(6001);
    var i = h.input();
    var safety = new CoordinatedPolicyModel.Safety(false, true, true, null);
    var guarded = new CoordinatedPolicyModel.Input(i.nowNanos(), i.settings(), i.observation(), i.progress(), i.resources(),
        i.applied(), i.active(), i.pending(), safety, i.actionInFlight(), i.lastAction(), i.observationBarrier());
    var transition = new CoordinatedRecoveryPolicy().evaluate(guarded, h.state());
    assertEquals(CoordinatedPolicyModel.Coordinate.STOP, transition.decision().coordinate());
  }

  @Test
  public void testInitialMissingObservationHasOneGracePeriodBeforeFallback() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB);
    var i = h.input();
    var policy = new CoordinatedRecoveryPolicy();
    var first = withoutObservation(i, i.nowNanos());
    var transition = policy.evaluate(first, h.state());
    assertEquals(NONE, transition.decision().coordinate());
    transition = policy.evaluate(withoutObservation(i, i.nowNanos() + 6_000_000_000L), transition.state());
    assertEquals(NONE, transition.decision().coordinate());
    transition = policy.evaluate(withoutObservation(i, i.nowNanos() + 6_001_000_000L), transition.state());
    assertEquals(FALLBACK, transition.decision().coordinate());
  }

  @Test
  public void testSafetyAdmissionCeilingPrecedesOrdinaryRatePolicy() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).concurrency(3).rate(3 * MIB)
        .activeAndPending(3, 10).freshEpoch(1, 3000, 100, 0, 0);
    var i = h.input();
    var guarded = new CoordinatedPolicyModel.Input(i.nowNanos(), i.settings(), i.observation(), i.progress(), i.resources(),
        i.applied(), i.active(), i.pending(), new CoordinatedPolicyModel.Safety(false, true, false, 1),
        i.actionInFlight(), i.lastAction(), i.observationBarrier());
    var transition = new CoordinatedRecoveryPolicy().evaluate(guarded, h.state());
    assertEquals(CoordinatedPolicyModel.Coordinate.CONCURRENCY, transition.decision().coordinate());
    assertEquals(1, transition.decision().target().concurrency());
    assertEquals(3 * MIB, transition.decision().target().rateBytesPerSecond());
  }

  @Test
  public void testProgressHistoryIsBoundedEvenWhenMeasuredSamplesArriveVeryQuickly() {
    var h = CoordinatedPolicyHarness.pilot().blocked("NO_WORK").freshEpoch(1, 1000, 100, 0, 0);
    h.tick();
    for (int i = 0; i < 600; i++) {
      h.advanceMillis(1).snapshotOnly().progressSamples(List.of(0.0), true, "plan");
      h.tick();
    }
    assertTrue(h.state().progress().history().size() <= 256);
    assertFalse(h.decision().qualityFlags().contains("PROGRESS_STALLED"));
    h.advanceMillis(21000).snapshotOnly();
    h.tick();
    assertTrue(h.state().progress().history().isEmpty());
  }

  private static CoordinatedPolicyModel.Input withoutObservation(CoordinatedPolicyModel.Input i, long nowNanos) {
    return new CoordinatedPolicyModel.Input(nowNanos, i.settings(), null, i.progress(), i.resources(), i.applied(), i.active(),
        i.pending(), i.safety(), i.actionInFlight(), i.lastAction(), i.observationBarrier());
  }
}
