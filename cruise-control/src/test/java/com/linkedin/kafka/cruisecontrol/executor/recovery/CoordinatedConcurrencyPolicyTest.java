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

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.CONCURRENCY;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.NONE;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.RATE;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.ProbeOutcome;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;


/** Admission probes compare measured progress, not traffic or repeated cache reads. */
public class CoordinatedConcurrencyPolicyTest {
  private static final long MIB = 1024L * 1024;

  @Test
  public void testRateReductionPrecedesConcurrencyAndConcurrencyWaitsFifteenSeconds() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).rate(2 * MIB).concurrency(3)
        .activeAndPending(3, 10).freshEpoch(1, 3000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals(3, h.decision().target().concurrency());
    var minimum = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).concurrency(3)
        .activeAndPending(3, 10).freshEpoch(1, 3000, 100, 0, 0);
    assertEquals(NONE, minimum.tick().coordinate());
    minimum.advanceMillis(13000).freshEpoch(2, 3000, 100, 0, 0);
    assertEquals(NONE, minimum.tick().coordinate());
    minimum.advanceMillis(2000).freshEpoch(3, 3000, 100, 0, 0);
    assertEquals(CONCURRENCY, minimum.tick().coordinate());
    assertEquals(2, minimum.decision().target().concurrency());
    assertEquals(3, minimum.input().active());
  }

  @Test
  public void testUsefulProbeAcceptsExactlyTenPercentGainAndKeepsRateSteady() {
    var h = launchProbe();
    h.confirmDecision();
    after(h, 1100, 8);
    assertEquals(ProbeOutcome.USEFUL, h.state().probe().outcome());
    assertEquals(3, h.input().applied().concurrency());
    assertEquals(4 * MIB, h.input().applied().rateBytesPerSecond());
    assertEquals(NONE, h.decision().coordinate());
  }

  @Test
  public void testProbeDeadlineStartsAtConfirmationRatherThanProposal() {
    var h = launchProbe();
    h.advanceMillis(10000);
    h.confirmDecision();
    after(h, 1100, 3);
    assertEquals(ProbeOutcome.RUNNING, h.state().probe().outcome());
    assertEquals(NONE, h.decision().coordinate());
  }

  @Test
  public void testFirstProgressIntervalStraddlingConfirmationDoesNotMeasureTheNewProfile() {
    var h = launchProbe();
    h.advanceMillis(1000);
    h.confirmDecision();
    h.advanceMillis(1000).freshEpoch(10, 1000, 100, 0, 0).progressSamples(List.of(1100.0), true, "plan");
    assertEquals(NONE, h.tick().coordinate());
    var history = h.state().progress().history();
    assertNull(history.get(history.size() - 1).applied());
    next(h, 1100, "plan");
    history = h.state().progress().history();
    assertEquals(h.input().applied(), history.get(history.size() - 1).applied());
  }

  @Test
  public void testUnconfirmedApplicationDoesNotAttributeMixedProgressToTheOldOrReturnedProfile() {
    for (var status : List.of(CoordinatedPolicyModel.ActionStatus.REQUESTED, CoordinatedPolicyModel.ActionStatus.APPLYING)) {
      var h = ready(1000);
      var i = h.input();
      long now = i.nowNanos() + 2_000_000_000L;
      var target = new CoordinatedPolicyModel.Limits(i.applied().rateBytesPerSecond(), 3);
      var applying = new CoordinatedPolicyModel.Action("execution", 1, 1, CONCURRENCY, i.applied(), target, "PROBE", status,
          now, status == CoordinatedPolicyModel.ActionStatus.REQUESTED ? null : now, null, null, java.util.Map.of());
      var mixed = new AsyncRecoveryProgressSampler.ProgressSnapshot(1024L * 1024 * 1024, 9999.0, true, now, "plan", 2, 10);
      var during = new CoordinatedPolicyModel.Input(now, i.settings(), i.observation(), mixed, i.resources(), i.applied(),
          i.active(), i.pending(), i.safety(), true, applying, null);
      var policy = new CoordinatedRecoveryPolicy();
      var transition = policy.evaluate(during, h.state());
      var history = transition.state().progress().history();
      assertNull(history.get(history.size() - 1).applied());
      long confirmed = now + 1_000_000_000L;
      var returned = new CoordinatedPolicyModel.Action("execution", 2, 2, CONCURRENCY, target, i.applied(), "ROLLBACK",
          CoordinatedPolicyModel.ActionStatus.CONFIRMED, confirmed, confirmed, confirmed, null, java.util.Map.of());
      var after = new AsyncRecoveryProgressSampler.ProgressSnapshot(1024L * 1024 * 1024, 1000.0, true,
          now + 2_000_000_000L, "plan", 2, 10);
      var restored = new CoordinatedPolicyModel.Input(now + 2_000_000_000L, i.settings(), i.observation(), after, i.resources(),
          i.applied(), i.active(), i.pending(), i.safety(), false, returned, null);
      transition = policy.evaluate(restored, transition.state());
      assertFalse(transition.state().progress().history().stream()
          .anyMatch(point -> point.netBytesPerSecond() == 9999 && i.applied().equals(point.applied())));
    }
  }

  @Test
  public void testInitialConfirmationDoesNotTurnPreProfileHistoryIntoGrowthEvidence() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0)
        .advanceMillis(2000).freshEpoch(2, 1000, 100, 0, 0);
    h.confirmInitialProfile();
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(0, h.state().healthyEpochs());
    h.advanceMillis(4000).freshEpoch(3, 1000, 20, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(4, 1000, 20, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(5, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
  }

  @Test
  public void testInitialBadGlobalWindowCanProtectBeforeAnyPostProfileCohort() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).freshEpoch(1, 3000, 100, 0, 0);
    h.confirmInitialProfile();
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("SLO_LATENCY", h.decision().reason());
  }

  @Test
  public void testMissingCohortCannotMakeMeasuredGainAUsefulProbe() {
    var h = launchProbe();
    h.confirmDecision();
    h.hideBarrier(true);
    after(h, 1100, 8);
    assertEquals(ProbeOutcome.INCOMPARABLE, h.state().probe().outcome());
    assertEquals(CONCURRENCY, h.decision().coordinate());
  }

  @Test
  public void testUnknownRateEffectDoesNotBecomeNoGainAndCannotBlockGrowthForever() {
    var h = ready(1000, 2 * MIB).missingUpdate(false);
    next(h, 1000, "plan");
    assertEquals(RATE, h.decision().coordinate());
    h.confirmDecision();
    for (int i = 0; i < 4; i++) {
      h.advanceMillis(2000).freshEpoch(10 + i, 1000, 100, 0, 0);
      h.tick();
    }
    assertEquals(RATE, h.decision().coordinate());
    assertTrue(h.decision().qualityFlags().contains("RATE_EFFECT_UNKNOWN"));
  }

  @Test
  public void testNoGainRollsBackAdmissionAndBlocksIdenticalRepeat() {
    var h = launchProbe();
    h.confirmDecision();
    after(h, 1099, 8);
    assertEquals(ProbeOutcome.NO_GAIN, h.state().probe().outcome());
    assertEquals(CONCURRENCY, h.decision().coordinate());
    assertEquals(2, h.decision().target().concurrency());
    h.confirmDecision();
    after(h, 1000, 9);
    assertFalse(h.state().probe().outcome() == ProbeOutcome.RUNNING);
    assertEquals(NONE, h.decision().coordinate());
  }

  @Test
  public void testChangedTaskGroupAndTwoNewHealthyEpochsCanRearmBlockedProbe() {
    var h = launchProbe();
    h.confirmDecision();
    after(h, 1000, 8);
    h.confirmDecision();
    for (int i = 0; i < 8; i++) {
      next(h, 1000, "new-plan");
    }
    assertEquals(CONCURRENCY, h.decision().coordinate());
    assertEquals(3, h.decision().target().concurrency());
  }

  @Test
  public void testExactlyTwentyPercentOfferedChangeIsComparableButMoreIsNot() {
    var allowed = launchProbe();
    allowed.confirmDecision();
    allowed.offeredRps(120);
    after(allowed, 1100, 8);
    assertEquals(ProbeOutcome.USEFUL, allowed.state().probe().outcome());
    var changed = launchProbe();
    changed.confirmDecision();
    changed.offeredRps(120.01);
    next(changed, 1100, "plan");
    assertEquals(ProbeOutcome.INCOMPARABLE, changed.state().probe().outcome());
    assertEquals(CONCURRENCY, changed.decision().coordinate());
  }

  @Test
  public void testTaskCompletionAndQualityChangesInvalidateButAdmissionAloneDoesNot() {
    var admission = launchProbe();
    admission.confirmDecision();
    admission.activeAndPending(3, 9);
    after(admission, 1100, 8);
    assertEquals(ProbeOutcome.USEFUL, admission.state().probe().outcome());
    for (String changedGroup : List.of("completed-task", "plan-quality-generation-2")) {
      var h = launchProbe();
      h.confirmDecision();
      next(h, 1100, changedGroup);
      assertEquals(ProbeOutcome.INCOMPARABLE, h.state().probe().outcome());
      assertEquals(CONCURRENCY, h.decision().coordinate());
    }
  }

  @Test
  public void testEstimatedProgressAndMissingAfterSamplesNeverBecomeUsefulZeroes() {
    var h = launchProbe();
    h.confirmDecision();
    h.advanceMillis(2000).freshEpoch(10, 1000, 100, 0, 0).progressSamples(List.of(1100.0), false, "plan");
    h.tick();
    assertEquals(ProbeOutcome.INCOMPARABLE, h.state().probe().outcome());
    assertEquals(CONCURRENCY, h.decision().coordinate());
  }

  @Test
  public void testOnlyTwoAfterSamplesAtDeadlineAreIncomparableAndRollBack() {
    var h = launchProbe();
    h.confirmDecision();
    h.advanceMillis(10000).freshEpoch(10, 1000, 100, 0, 0).progressSamples(List.of(1100.0), true, "plan");
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(6000).freshEpoch(11, 1000, 100, 0, 0).progressSamples(List.of(1100.0), true, "plan");
    assertEquals(CONCURRENCY, h.tick().coordinate());
    assertEquals(ProbeOutcome.INCOMPARABLE, h.state().probe().outcome());
    assertEquals(2, h.decision().target().concurrency());
  }

  @Test
  public void testRollbackDrainsAlreadyActiveTasksWithoutCancellingThem() {
    var h = launchProbe();
    h.confirmDecision();
    h.activeAndPending(3, 9);
    after(h, 1000, 8);
    assertEquals(CONCURRENCY, h.decision().coordinate());
    h.confirmDecision();
    next(h, 1000, "plan");
    assertEquals(CoordinatedPolicyModel.AdmissionState.DRAINING_TO_LIMIT, h.state().admissionState());
    assertEquals(3, h.input().active());
    assertEquals(2, h.input().applied().concurrency());
  }

  @Test
  public void testZeroBaselineIsIncomparableRatherThanInfiniteGain() {
    var h = ready(0);
    next(h, 0, "plan");
    assertEquals(CONCURRENCY, h.decision().coordinate());
    h.confirmDecision();
    after(h, 1000, 8);
    assertEquals(ProbeOutcome.INCOMPARABLE, h.state().probe().outcome());
    assertEquals(2, h.decision().target().concurrency());
  }

  @Test
  public void testOnlyTwoBaselineSamplesCannotLaunchProbe() {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).rate(4 * MIB)
        .freshEpoch(1, 1000, 100, 0, 0).progressSamples(List.of(1000.0), true, "plan");
    h.tick();
    h.advanceMillis(16000).freshEpoch(2, 1000, 100, 0, 0).progressSamples(List.of(1000.0), true, "plan");
    assertEquals(NONE, h.tick().coordinate());
  }

  @Test
  public void testFreshSevereCohortSupersedesProbeAndBacksOffRateDuringEvaluation() {
    var h = launchProbe();
    h.confirmDecision();
    h.advanceMillis(2000).freshEpoch(10, 1000, 20, 0, 3).progressSamples(List.of(1000.0), true, "plan");
    assertEquals(RATE, h.tick().coordinate());
    assertEquals(ProbeOutcome.SUPERSEDED, h.state().probe().outcome());
    assertTrue(h.decision().target().rateBytesPerSecond() < 4 * MIB);
  }

  @Test
  public void testMeasuredNoGainAfterRateIncreaseCanProbeConcurrencyBelowMaximum() {
    var h = ready(1000, 2 * MIB).missingUpdate(false);
    next(h, 1000, "plan");
    assertEquals(RATE, h.decision().coordinate());
    assertEquals(3 * MIB, h.decision().target().rateBytesPerSecond());
    h.confirmDecision();
    next(h, 1000, "plan");
    assertEquals(NONE, h.decision().coordinate());
    next(h, 1000, "plan");
    assertEquals(NONE, h.decision().coordinate());
    next(h, 1000, "plan");
    assertEquals(CONCURRENCY, h.decision().coordinate());
    assertEquals(3 * MIB, h.decision().target().rateBytesPerSecond());
  }

  static CoordinatedPolicyHarness launchProbe() {
    var h = ready(1000);
    next(h, 1000, "plan");
    assertEquals(CONCURRENCY, h.decision().coordinate());
    assertEquals(3, h.decision().target().concurrency());
    return h;
  }

  static CoordinatedPolicyHarness ready(double progress) {
    return ready(progress, 4 * MIB);
  }

  private static CoordinatedPolicyHarness ready(double progress, long rate) {
    var h = CoordinatedPolicyHarness.pilot().mode(CoordinatedSettings.Mode.COORDINATED).rate(rate)
        .missingUpdate(rate < 4 * MIB)
        .startup(false)
        .freshEpoch(1, 1000, 100, 0, 0).progressSamples(List.of(progress), true, "plan");
    h.tick();
    for (int i = 0; i < 7; i++) {
      next(h, progress, "plan");
    }
    return h;
  }

  static void after(CoordinatedPolicyHarness h, double progress, int count) {
    for (int i = 0; i < count; i++) {
      next(h, progress, "plan");
    }
  }

  static void next(CoordinatedPolicyHarness h, double progress, String group) {
    h.advanceMillis(2000).freshEpoch(h.input().observation().value().snapshotSequence() + 1, 1000, 100, 0, 0)
        .progressSamples(List.of(progress), true, group);
    h.tick();
  }
}
