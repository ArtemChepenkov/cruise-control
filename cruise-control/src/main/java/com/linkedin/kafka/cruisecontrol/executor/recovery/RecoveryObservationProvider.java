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
import java.util.concurrent.CompletableFuture;


/** Asynchronous source transport; reading its cache never initiates I/O. */
public interface RecoveryObservationProvider extends AutoCloseable {
  /** Begin periodic polling. */
  void start();

  /** @return the last immutable observation, including transport and continuity diagnostics */
  CachedObservation latest();

  /**
   * Capture an idempotent source-local barrier for a confirmed action.
   * @param sessionId the expected load session
   * @param sourceId the source instance observed by the execution
   * @param generation the action generation
   * @return an identity-checked barrier, or an exceptional future
   */
  CompletableFuture<CoordinatedObservation.Barrier> captureBarrier(String sessionId, String sourceId, long generation);

  /** Cancel owned work without closing shared Kafka clients. */
  @Override
  void close();

  /** Continuity generation persists even if the controller misses the reset's first HTTP response. */
  record CachedObservation(CoordinatedObservation value, long receivedNanos, long advancedNanos,
                           boolean newSequence, String problem, long sourceGeneration) {
    public CachedObservation(CoordinatedObservation value, long receivedNanos, long advancedNanos,
                             boolean newSequence, String problem) {
      this(value, receivedNanos, advancedNanos, newSequence, problem, 0);
    }

    /** @return whether the pinned execution session or settings integrity was lost */
    public boolean controlError() {
      return "CONTROL_HASH_MISMATCH".equals(problem) || "SESSION_MISMATCH".equals(problem);
    }

    /**
     * Fresh transport data is distinct from statistically adequate or healthy SLO data.
     * @param nowNanos local monotonic time
     * @param maxAge configured maximum observation age
     * @return whether a valid observation has advanced recently and has no ownership mismatch
     */
    public boolean fresh(long nowNanos, Duration maxAge) {
      long age = nowNanos - advancedNanos;
      return value != null && age >= 0 && age <= maxAge.toNanos()
          && !controlError() && !"CLOSED".equals(problem);
    }
  }
}
