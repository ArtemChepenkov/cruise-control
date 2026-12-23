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

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;


/** Optional capacity-aware diagnostics, independent of client SLO freshness. */
public final class RecoveryResourceSampler implements AutoCloseable {
  private final String _expectedSession;
  private final LongSupplier _nanos;
  private final long _maxAgeNanos;
  private final AsyncRecoveryJsonClient _client;
  private final Object _lifecycle = new Object();
  private final AtomicReference<State> _state;
  private volatile boolean _closed;

  /**
   * Create an optional resource reader. A null endpoint creates no transport or worker.
   * @param endpoint the Runner resource endpoint, or null when diagnostics are unavailable
   * @param expectedSession the active load session identity
   * @param period the transport poll period
   * @param maxAge the maximum local age of an accepted resource sample
   * @param nanos the local monotonic receipt clock
   */
  public RecoveryResourceSampler(URI endpoint, String expectedSession, Duration period,
      Duration maxAge, LongSupplier nanos) {
    if (expectedSession == null || expectedSession.isBlank() || nanos == null) {
      throw new IllegalArgumentException("resource session and clock are required");
    }
    CoordinatedSettings.positiveDuration(period, "resource period");
    _maxAgeNanos = CoordinatedSettings.positiveDuration(maxAge, "resource maxAge");
    _expectedSession = expectedSession;
    _nanos = nanos;
    _state = new AtomicReference<>(new State(null, -1, null, empty(), endpoint == null ? "NOT_CONFIGURED" : "NOT_STARTED"));
    _client = endpoint == null ? null : new AsyncRecoveryJsonClient(endpoint, period, Duration.ofSeconds(5),
        this::accept, this::transportError);
  }

  /** Start the independent worker if diagnostics were configured. */
  public void start() {
    if (_client != null && !_closed) {
      _client.start();
    }
  }

  CompletableFuture<Void> pollOnce() {
    return _client == null || _closed ? CompletableFuture.completedFuture(null) : _client.fetchOnce();
  }

  /**
   * Read cached diagnostics without HTTP or source locks.
   * @return immutable evidence, with unknown ratios for expired samples
   */
  public ResourceEvidence latest() {
    State state = _state.get();
    long now = _nanos.getAsLong();
    boolean complete = state.evidence().complete() && !_closed;
    List<ResourceSample> samples = new ArrayList<>();
    for (ResourceSample sample : state.evidence().samples()) {
      if (_closed || stale(sample, now)) {
        samples.add(new ResourceSample(sample.brokerId(), sample.kind(), null, sample.capacitySource(),
            sample.sequence(), sample.receivedNanos(), false));
        complete = false;
      } else {
        samples.add(sample);
      }
    }
    return new ResourceEvidence(samples, complete, state.evidence().sourceGeneration());
  }

  /**
   * Return the diagnostic condition independently of the SLO metrics provider.
   * @return the current optional-source condition, or null for complete fresh data
   */
  public String problem() {
    if (_closed) {
      return "CLOSED";
    }
    State state = _state.get();
    long now = _nanos.getAsLong();
    if (state.evidence().samples().stream().anyMatch(sample -> stale(sample, now))) {
      return "STALE_RESOURCE_SAMPLE";
    }
    return state.problem();
  }

  @Override
  public void close() {
    synchronized (_lifecycle) {
      if (_closed) {
        return;
      }
      _closed = true;
    }
    if (_client != null) {
      _client.close();
    }
  }

  private void accept(String body) {
    try {
      JsonNode frame = CoordinatedJson.object(CoordinatedJson.parse(body), "resources");
      if (integer(frame, "schemaVersion") != 2) {
        throw new IllegalArgumentException("resource schemaVersion must equal 2");
      }
      String session = CoordinatedJson.text(CoordinatedJson.child(frame, "loadSessionId"), "loadSessionId");
      String source = CoordinatedJson.text(CoordinatedJson.child(frame, "sourceInstanceId"), "sourceInstanceId");
      long sequence = integer(frame, "sequence");
      Instant stamp = Instant.parse(CoordinatedJson.text(CoordinatedJson.child(frame, "sampledAt"), "sampledAt"));
      ResourceEvidence evidence = samples(frame, sequence, _nanos.getAsLong());
      synchronized (_lifecycle) {
        if (_closed) {
          return;
        }
        State previous = _state.get();
        if (!_expectedSession.equals(session)) {
          setProblem("FOREIGN_SESSION");
        } else if (previous.source() != null && !previous.source().equals(source)) {
          _state.set(new State(source, sequence, stamp,
              new ResourceEvidence(List.of(), false, previous.evidence().sourceGeneration() + 1), "SOURCE_RESET"));
        } else if (sequence < previous.sequence()) {
          _state.set(new State(source, sequence, stamp,
              new ResourceEvidence(List.of(), false, previous.evidence().sourceGeneration() + 1), "SEQUENCE_REGRESSION"));
        } else if (sequence == previous.sequence() || stamp.equals(previous.stamp())) {
          _state.set(new State(source, Math.max(sequence, previous.sequence()), previous.stamp(),
              previous.evidence(), "DUPLICATE_RESOURCE_SAMPLE"));
        } else {
          ResourceEvidence accepted = new ResourceEvidence(evidence.samples(), evidence.complete(), previous.evidence().sourceGeneration());
          _state.set(new State(source, sequence, stamp, accepted, evidence.complete() ? null : "INCOMPLETE_RESOURCES"));
        }
      }
    } catch (RuntimeException invalid) {
      transportError("INVALID_RESOURCE_PAYLOAD");
    }
  }

  private ResourceEvidence samples(JsonNode frame, long sequence, long receivedNanos) {
    JsonNode values = CoordinatedJson.child(frame, "samples");
    if (!values.isArray()) {
      throw new IllegalArgumentException("resource samples must be an array");
    }
    boolean complete = bool(frame, "complete");
    List<ResourceSample> result = new ArrayList<>();
    Set<String> keys = new HashSet<>();
    for (JsonNode value : values) {
      long broker = integer(value, "brokerId");
      String kind = CoordinatedJson.text(CoordinatedJson.child(value, "kind"), "kind");
      if (broker > Integer.MAX_VALUE || !Set.of("CPU", "NETWORK", "DISK").contains(kind)
          || !keys.add(broker + ":" + kind)) {
        throw new IllegalArgumentException("resource broker/kind must be valid and distinct");
      }
      Double usage = number(value, "usage");
      Double capacity = number(value, "capacity");
      JsonNode label = nullable(value, "capacitySource");
      String source = label.isNull() ? null : CoordinatedJson.text(label, "capacitySource");
      boolean measured = bool(value, "measured") && usage != null;
      boolean verified = bool(value, "capacityVerified");
      boolean known = measured && verified && capacity != null && capacity > 0
          && validCapacitySource(kind, source);
      Double ratio = known ? usage / capacity : null;
      if (ratio != null && !Double.isFinite(ratio)) {
        ratio = null;
      }
      complete &= ratio != null;
      result.add(new ResourceSample((int) broker, kind, ratio, source, sequence, receivedNanos, measured));
    }
    return new ResourceEvidence(result, complete && !result.isEmpty());
  }

  private static boolean validCapacitySource(String kind, String source) {
    if ("CPU".equals(kind)) {
      return "CPU_QUOTA".equals(source);
    }
    String prefix = "CALIBRATION:" + kind + ":";
    return source != null && source.startsWith(prefix) && source.length() > prefix.length();
  }

  private static Double number(JsonNode frame, String name) {
    JsonNode value = nullable(frame, name);
    if (value.isNull()) {
      return null;
    }
    if (!value.isNumber() || !Double.isFinite(value.doubleValue()) || value.doubleValue() < 0) {
      throw new IllegalArgumentException(name + " must be finite and non-negative or null");
    }
    return value.doubleValue();
  }

  private static JsonNode nullable(JsonNode frame, String name) {
    JsonNode value = frame.get(name);
    if (value == null) {
      throw new IllegalArgumentException(name + " is required, but may be null");
    }
    return value;
  }

  private static long integer(JsonNode frame, String name) {
    JsonNode value = CoordinatedJson.child(frame, name);
    if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
      throw new IllegalArgumentException(name + " must be a non-negative integer");
    }
    return value.longValue();
  }

  private static boolean bool(JsonNode frame, String name) {
    JsonNode value = CoordinatedJson.child(frame, name);
    if (!value.isBoolean()) {
      throw new IllegalArgumentException(name + " must be boolean");
    }
    return value.booleanValue();
  }

  private boolean stale(ResourceSample sample, long now) {
    long age = now - sample.receivedNanos();
    return age < 0 || age > _maxAgeNanos;
  }

  private void transportError(String error) {
    synchronized (_lifecycle) {
      if (!_closed) {
        setProblem(error);
      }
    }
  }

  private void setProblem(String problem) {
    State previous = _state.get();
    _state.set(new State(previous.source(), previous.sequence(), previous.stamp(), previous.evidence(), problem));
  }

  private static ResourceEvidence empty() {
    return new ResourceEvidence(List.of(), false);
  }

  /** Immutable optional diagnostic coverage. */
  public record ResourceEvidence(List<ResourceSample> samples, boolean complete, long sourceGeneration) {
    public ResourceEvidence {
      samples = List.copyOf(samples);
      if (sourceGeneration < 0) {
        throw new IllegalArgumentException("resource sourceGeneration must be non-negative");
      }
    }

    /** Create evidence before any source discontinuity has been observed. */
    public ResourceEvidence(List<ResourceSample> samples, boolean complete) {
      this(samples, complete, 0);
    }
  }

  /** One source sample; capacitySource identifies the validated denominator. */
  public record ResourceSample(int brokerId, String kind, Double utilizationRatio, String capacitySource,
      long sequence, long receivedNanos, boolean measured) { }

  /** Last accepted sample frontier and diagnostic state; receipt times live in evidence. */
  private record State(String source, long sequence, Instant stamp, ResourceEvidence evidence, String problem) { }
}
