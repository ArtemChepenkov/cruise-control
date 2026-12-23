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

import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.NONE;
import static com.linkedin.kafka.cruisecontrol.executor.recovery.CoordinatedPolicyModel.Coordinate.RATE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;


/** Deterministic source-time examples of the complete rate-only decision path. */
public class CoordinatedRatePolicyTest {
  private static final long MIB = 1024L * 1024;

  @Test
  public void testStartupAndBackoffBounds() {
    assertEquals(2 * MIB, CoordinatedRecoveryPolicy.startupRate(MIB, 4 * MIB, 2 * MIB, 2));
    assertEquals(4 * MIB, CoordinatedRecoveryPolicy.startupRate(3 * MIB, 4 * MIB, 2 * MIB, 2));
    assertEquals(7 * MIB / 5, CoordinatedRecoveryPolicy.decreasedRate(2 * MIB, MIB, 2 * MIB, .7));
    assertEquals(8 * MIB, CoordinatedRecoveryPolicy.decreasedRate(10 * MIB, MIB, 2 * MIB, .1));
    assertEquals(MIB, CoordinatedRecoveryPolicy.decreasedRate(MIB, MIB, MIB, .7));
    assertEquals(Long.MAX_VALUE, CoordinatedRecoveryPolicy.startupRate(Long.MAX_VALUE - 1, Long.MAX_VALUE, 10, 2));
  }

  @Test
  public void testEwmaUsesElapsedTimeAndNoFixedTickWeight() {
    double one = CoordinatedRecoveryPolicy.updateEwma(10, 30, 2_000_000_000L, 4_000_000_000L);
    double two = CoordinatedRecoveryPolicy.updateEwma(one, 30, 2_000_000_000L, 4_000_000_000L);
    assertEquals(two, CoordinatedRecoveryPolicy.updateEwma(10, 30, 4_000_000_000L, 4_000_000_000L), 1e-12);
    assertEquals(10, CoordinatedRecoveryPolicy.updateEwma(10, 30, 0, 4_000_000_000L), 0);
  }

  @Test
  public void testTwoDistinctHealthyEpochsGrowStartupAndDuplicatesDoNotCount() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 60, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(1, h.state().healthyEpochs());
    h.advanceMillis(2000).freshEpoch(2, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals(2 * MIB, h.decision().target().rateBytesPerSecond());
    assertEquals(2, h.decision().target().concurrency());
  }

  @Test
  public void testBatchedEpochTailIsConsumedOnceRatherThanOncePerGet() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 60, 0, 0)
        .advanceMillis(2000).freshEpoch(2, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals(2, h.state().healthyEpochs());
    assertEquals(2, h.state().source().epochSequence());
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(2, h.state().healthyEpochs());
    h.snapshotOnly();
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(2, h.state().healthyEpochs());
  }

  @Test
  public void testThisPolicyDoesNotControlStockFixedOrLegacyAimdModes() {
    for (var mode : List.of(CoordinatedSettings.Mode.STOCK, CoordinatedSettings.Mode.FIXED, CoordinatedSettings.Mode.LEGACY_AIMD)) {
      var h = CoordinatedPolicyHarness.pilot().mode(mode).rate(3 * MIB)
          .freshEpoch(1, 3000, 100, 0, 3).advanceMillis(2000).freshEpoch(2, 3000, 100, 0, 3);
      assertEquals(mode.name(), NONE, h.tick().coordinate());
      assertEquals("NON_COORDINATED_MODE", h.decision().reason());
    }
  }

  @Test
  public void testNewOverdueProtectsBeforeGrowthPauseAndOrdinarySettleExpire() {
    var h = growing();
    h.confirmDecision();
    h.advanceMillis(2000).freshEpoch(3, 1000, 20, 0, 3);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("NEWLY_OVERDUE", h.decision().reason());
    assertEquals(7 * MIB / 5, h.decision().target().rateBytesPerSecond());
    assertTrue(h.state().startupExited());
  }

  @Test
  public void testFirstGlobalViolationProtectsButOldWindowCannotRepeatAfterConfirmation() {
    var h = CoordinatedPolicyHarness.pilot().rate(4 * MIB).freshEpoch(1, 3000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    h.confirmDecision();
    h.advanceMillis(6000).snapshotOnly();
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(NONE, h.tick().coordinate());
    h.freshEpoch(2, 3000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
  }

  @Test
  public void testPostBarrierOrdinaryViolationWaitsForSettleButNotMinIncreaseInterval() {
    var h = growing();
    h.confirmDecision();
    h.advanceMillis(2000).freshEpoch(3, 3000, 100, 0, 0).earlySignals(false);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(4, 3000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
  }

  @Test
  public void testMissingBarrierAndHealthyGlobalWithoutCohortCannotGrow() {
    var h = growing();
    h.confirmDecision();
    h.hideBarrier(true).advanceMillis(4000).freshEpoch(3, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(4, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(0, h.state().healthyEpochs());
  }

  @Test
  public void testAllErrorsProtectWithNullP99AndTwentyCompletions() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).freshEpoch(1, 0, 0, 20, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("SLO_ERRORS", h.decision().reason());
    assertEquals(null, h.observation().slo().p99Ms());
  }

  @Test
  public void testEarlyErrorsNeedTwentyTotalNotTwentySuccessful() {
    var h = growing();
    h.confirmDecision();
    h.advanceMillis(2000).freshEpoch(3, 1000, 17, 3, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("EARLY_ERRORS", h.decision().reason());
    var sparse = growing();
    sparse.confirmDecision();
    sparse.advanceMillis(2000).freshEpoch(3, 1000, 16, 3, 0);
    assertEquals(NONE, sparse.tick().coordinate());
  }

  @Test
  public void testSparseSuccessesAndNullP99DoNotMakeHealthyWindow() {
    var h = CoordinatedPolicyHarness.pilot().rollingSuccesses(99).freshEpoch(1, 1000, 50, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(2, 1000, 50, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.rollingSuccesses(100).nullP99(true).advanceMillis(2000).freshEpoch(3, 1000, 50, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
  }

  @Test
  public void testEitherSloBlocksGrowthAndEitherViolationCanProtect() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 2200, 100, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(2, 2200, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.rate(2 * MIB).advanceMillis(2000).freshEpoch(3, 1000, 97, 4, 0);
    assertEquals(RATE, h.tick().coordinate());
  }

  @Test
  public void testEarlySignalAblationRetainsFullWindowSloProtection() {
    var h = growing();
    h.confirmDecision();
    h.earlySignals(false).advanceMillis(2000).freshEpoch(3, 1000, 20, 0, 3);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(4, 3000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("SLO_LATENCY", h.decision().reason());
  }

  @Test
  public void testFirstProtectionPermanentlyExitsStartupThenUsesAdditiveGrowth() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).freshEpoch(1, 3000, 100, 0, 0);
    h.tick();
    h.confirmDecision();
    h.advanceMillis(4000).freshEpoch(2, 1000, 60, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(3, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals(h.input().applied().rateBytesPerSecond() + MIB, h.decision().target().rateBytesPerSecond());
    assertEquals("TRACKING_INCREASE", h.decision().reason());
  }

  @Test
  public void testNoWorkInFlightOrMissingUpdateNeverAllowGrowth() {
    for (String blocked : List.of("NO_WORK", "IN_FLIGHT", "MISSING_UPDATE")) {
      var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0);
      h.tick();
      h.advanceMillis(2000).freshEpoch(2, 1000, 100, 0, 0).blocked(blocked);
      assertEquals(blocked, NONE, h.tick().coordinate());
    }
  }

  @Test
  public void testSourceGenerationAndSequenceConsumptionResetStreaks() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0);
    h.tick();
    h.sourceGeneration(1).advanceMillis(2000).freshEpoch(2, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(1, h.state().healthyEpochs());
    assertTrue(h.state().startupExited());
    assertEquals(NONE, h.tick().coordinate());
  }

  @Test
  public void testStaleRecoveryDoesNotReenterStartup() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0);
    h.tick();
    h.advanceMillis(7000);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.METRICS_STALE, h.state().phase());
    h.freshEpoch(2, 1000, 100, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(3, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.TRACKING, h.state().phase());
    h.advanceMillis(2000).freshEpoch(4, 1000, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("TRACKING_INCREASE", h.decision().reason());
  }

  @Test
  public void testSourceRestartWaitsForNewSourceBarrierThenAcceptsItsNewCohort() {
    var h = growing();
    h.confirmDecision();
    h.sourceInstance("restarted").advanceMillis(2000).freshEpoch(1, 1000, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals("AWAITING_BARRIER_COHORT", h.decision().reason());
    h.recaptureBarrier().advanceMillis(2000).freshEpoch(2, 1000, 60, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(3, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("TRACKING_INCREASE", h.decision().reason());
  }

  @Test
  public void testCrossFrameEpochRegressionCannotCreateNegativeEwmaOrHealthyStreak() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0);
    h.tick();
    h.advanceMillis(2000).regressedEpoch(2);
    assertEquals(NONE, h.tick().coordinate());
    assertEquals(null, h.state().longEwma());
    assertEquals(0, h.state().healthyEpochs());
    assertTrue(h.decision().qualityFlags().contains("SOURCE_EPOCH_REGRESSION"));
  }

  @Test
  public void testEpochHistoryQualityDoesNotSuppressAccurateRollingSloProtection() {
    for (String quality : List.of("LATE_OBSERVATIONS", "EPOCH_HISTORY_GAP")) {
      var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).freshEpoch(1, 3000, 100, 0, 0).quality(quality);
      assertEquals(RATE, h.tick().coordinate());
      assertEquals("SLO_LATENCY", h.decision().reason());
    }
  }

  @Test
  public void testTrendUsesTwoNewSuitableEpochsAndEmptyEpochDoesNotInjectZero() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).blocked("NO_WORK").freshEpoch(1, 10, 100, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(2, 100, 19, 1, 0);
    h.tick();
    assertEquals(10, h.state().longEwma(), 0);
    assertEquals(0, h.state().trendEpochs());
    h.advanceMillis(2000).freshEpoch(3, 100, 100, 0, 0);
    assertEquals(NONE, h.tick().coordinate());
    h.advanceMillis(2000).freshEpoch(4, 100, 100, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    assertEquals("LATENCY_TREND", h.decision().reason());
    assertFalse(h.state().longEwma() == 0);
  }

  @Test
  public void testStopAndIntegrityLossHavePriorityAndUnknownAppliedIsNeverUsed() {
    var h = CoordinatedPolicyHarness.pilot().rate(3 * MIB).freshEpoch(1, 3000, 100, 0, 0).blocked("STOP");
    assertEquals(CoordinatedPolicyModel.Coordinate.STOP, h.tick().coordinate());
    var corrupted = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 100, 0, 0).blocked("CONTROL_ERROR");
    assertEquals(NONE, corrupted.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.CONTROL_ERROR, corrupted.state().phase());
    var unknown = CoordinatedPolicyHarness.pilot().blocked("UNKNOWN_APPLIED");
    assertEquals(NONE, unknown.tick().coordinate());
    assertEquals(CoordinatedPolicyModel.Phase.CONTROL_ERROR, unknown.state().phase());
  }

  private static CoordinatedPolicyHarness growing() {
    var h = CoordinatedPolicyHarness.pilot().freshEpoch(1, 1000, 60, 0, 0);
    h.tick();
    h.advanceMillis(2000).freshEpoch(2, 1000, 60, 0, 0);
    assertEquals(RATE, h.tick().coordinate());
    return h;
  }
}
