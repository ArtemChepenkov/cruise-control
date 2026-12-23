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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;


/** Validates observations outside the control thread and exposes an immutable cache. */
public final class AsyncRecoveryObservationProvider implements RecoveryObservationProvider {
  private final Object _lock = new Object();
  private final AsyncRecoveryJsonClient _transport;
  private final URI _barriers;
  private final String _session;
  private final String _hash;
  private final LongSupplier _nanos;
  private final AtomicReference<CachedObservation> _cached = new AtomicReference<>(
      new CachedObservation(null, 0, 0, false, "NO_OBSERVATION", 0));
  private boolean _closed;
  private String _terminalProblem;

  /**
   * Bind a provider to one execution's source session and immutable normalized settings.
   * @param metrics the GET source endpoint
   * @param barriers the source-local barrier endpoint
   * @param expectedSession the load session pinned by preflight
   * @param expectedHash the expected canonical control hash
   * @param period the nominal polling period
   * @param timeout the maximum HTTP request time
   * @param nanos the local monotonic clock
   */
  public AsyncRecoveryObservationProvider(URI metrics, URI barriers, String expectedSession, String expectedHash,
                                          Duration period, Duration timeout, LongSupplier nanos) {
    if (expectedSession == null || expectedSession.isBlank() || expectedHash == null || !expectedHash.matches("[0-9a-f]{64}")) {
      throw new IllegalArgumentException("expected load session and SHA-256 control hash are required");
    }
    _session = expectedSession;
    _hash = expectedHash;
    AsyncRecoveryJsonClient.validateEndpoint(barriers);
    _barriers = barriers;
    _nanos = Objects.requireNonNull(nanos);
    _transport = new AsyncRecoveryJsonClient(metrics, period, timeout, this::accept, this::failure);
  }

  @Override
  public void start() {
    _transport.start();
  }

  @Override
  public CachedObservation latest() {
    return _cached.get();
  }

  CompletableFuture<Void> pollOnce() {
    return _transport.fetchOnce();
  }

  private void accept(String json) {
    CoordinatedObservation next;
    try {
      next = CoordinatedObservation.parse(json);
    } catch (CoordinatedObservation.IntegrityException invalid) {
      synchronized (_lock) {
        if (!_closed) {
          _terminalProblem = "CONTROL_HASH_MISMATCH";
          failure(_terminalProblem);
        }
      }
      return;
    }
    synchronized (_lock) {
      if (_closed || _terminalProblem != null) {
        return;
      }
      if (!_hash.equals(next.controlHash()) || !_session.equals(next.loadSessionId())) {
        _terminalProblem = !_hash.equals(next.controlHash()) ? "CONTROL_HASH_MISMATCH" : "SESSION_MISMATCH";
        failure(_terminalProblem);
        return;
      }
      CachedObservation old = _cached.get();
      CoordinatedObservation previous = old.value();
      long now = _nanos.getAsLong();
      if (previous != null && previous.sourceInstanceId().equals(next.sourceInstanceId())
          && previous.snapshotSequence() == next.snapshotSequence()) {
        _cached.set(new CachedObservation(previous, now, old.advancedNanos(), false,
            previous.equals(next) ? "SOURCE_SEQUENCE_REPEATED" : "SOURCE_SEQUENCE_REUSED", old.sourceGeneration()));
        return;
      }
      boolean reset = previous != null && (!previous.sourceInstanceId().equals(next.sourceInstanceId())
          || next.snapshotSequence() < previous.snapshotSequence() || next.sourceElapsedNanos() < previous.sourceElapsedNanos()
          || epochRegression(previous.epochs(), next.epochs()));
      _cached.set(new CachedObservation(next, now, now, true, reset ? "SOURCE_RESET" : null,
                                       old.sourceGeneration() + (reset ? 1 : 0)));
    }
  }

  private static boolean epochRegression(List<CoordinatedObservation.Epoch> before, List<CoordinatedObservation.Epoch> after) {
    if (before.isEmpty() || after.isEmpty()) {
      return false;
    }
    CoordinatedObservation.Epoch frontier = before.get(before.size() - 1);
    if (after.get(after.size() - 1).sequence() < frontier.sequence()) {
      return true;
    }
    for (CoordinatedObservation.Epoch epoch : after) {
      if (epoch.sequence() > frontier.sequence() && epoch.startElapsedNanos() < frontier.endElapsedNanos()
          || epoch.sequence() == frontier.sequence() && (epoch.startElapsedNanos() != frontier.startElapsedNanos()
              || epoch.endElapsedNanos() != frontier.endElapsedNanos())) {
        return true;
      }
    }
    return false;
  }

  private void failure(String problem) {
    synchronized (_lock) {
      if (!_closed) {
        CachedObservation old = _cached.get();
        _cached.set(new CachedObservation(old.value(), _nanos.getAsLong(), old.advancedNanos(), false,
            _terminalProblem == null ? problem : _terminalProblem, old.sourceGeneration()));
      }
    }
  }

  @Override
  public CompletableFuture<CoordinatedObservation.Barrier> captureBarrier(String sessionId, String sourceId, long generation) {
    if (!Objects.equals(_session, sessionId) || sourceId == null || sourceId.isBlank() || generation < 0) {
      return CompletableFuture.failedFuture(new IllegalArgumentException("barrier identity or generation is invalid"));
    }
    final long sourceGeneration;
    final long earliestBoundary;
    final CoordinatedObservation.Barrier known;
    synchronized (_lock) {
      CachedObservation cache = _cached.get();
      if (_closed || _terminalProblem != null || cache.value() == null
          || !sourceId.equals(cache.value().sourceInstanceId())) {
        return CompletableFuture.failedFuture(new IllegalStateException("no active matching observation source"));
      }
      sourceGeneration = cache.sourceGeneration();
      earliestBoundary = cache.value().sourceElapsedNanos();
      known = cache.value().barrier();
    }
    // The provider lock is released before transport calls; completions take it in the reverse direction.
    try {
      String json = new ObjectMapper().writeValueAsString(Map.of("loadSessionId", sessionId,
          "sourceInstanceId", sourceId, "actionGeneration", generation));
      return _transport.post(_barriers, json).thenApply(body -> {
        CoordinatedObservation.Barrier barrier = CoordinatedObservation.parseBarrier(body);
        synchronized (_lock) {
          CachedObservation current = _cached.get();
          if (_closed || _terminalProblem != null || current.sourceGeneration() != sourceGeneration
              || !sourceId.equals(current.value().sourceInstanceId())) {
            throw new CancellationException("observation execution is no longer active");
          }
          if (!sessionId.equals(barrier.loadSessionId()) || !sourceId.equals(barrier.sourceInstanceId())
              || generation != barrier.actionGeneration()) {
            throw new IllegalArgumentException("barrier response does not match the requested identity and generation");
          }
          CoordinatedObservation.Barrier latestBarrier = current.value().barrier();
          if (latestBarrier != null && latestBarrier.actionGeneration() > generation) {
            throw new IllegalArgumentException("barrier response has been superseded");
          }
          if (latestBarrier != null && latestBarrier.actionGeneration() == generation && !latestBarrier.equals(barrier)) {
            throw new IllegalArgumentException("barrier response contradicts the already published generation");
          }
          if (latestBarrier != null && latestBarrier.actionGeneration() == generation && !latestBarrier.equals(barrier)) {
            throw new IllegalArgumentException("barrier response contradicts the already published generation");
          }
          if (known != null && known.actionGeneration() == generation) {
            if (!known.equals(barrier)) {
              throw new IllegalArgumentException("an idempotent barrier must retain its original boundary");
            }
          } else if (barrier.plannedAfterElapsedNanos() < earliestBoundary) {
            throw new IllegalArgumentException("a new barrier cannot precede already observed source time");
          }
        }
        return barrier;
      });
    } catch (com.fasterxml.jackson.core.JsonProcessingException impossible) {
      return CompletableFuture.failedFuture(impossible);
    }
  }

  @Override
  public void close() {
    synchronized (_lock) {
      _closed = true;
      CachedObservation old = _cached.get();
      _cached.set(new CachedObservation(old.value(), old.receivedNanos(), old.advancedNanos(), false,
                                       "CLOSED", old.sourceGeneration()));
    }
    _transport.close();
  }
}
