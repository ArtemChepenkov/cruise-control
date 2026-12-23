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

import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/** Local ownership, not an atomic Kafka compare-and-set; unresolved cleanup retains the scope reservation. */
public final class RecoveryControlLease implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(RecoveryControlLease.class);
  private static final Map<Object, RecoveryControlLease> OWNERS = new IdentityHashMap<>();
  private final String _executionId;
  private final Object _scope;
  private Map<SettingKey, SettingValue> _original;
  private final Map<SettingKey, SettingValue> _lastOwned = new HashMap<>();
  private final Map<SettingKey, SettingValue> _attempted = new HashMap<>();
  private final Set<SettingKey> _touched = new HashSet<>();
  private long _generation = -1;
  private boolean _closed;
  private boolean _lost;
  private boolean _restored;
  private boolean _terminated;

  private RecoveryControlLease(String executionId, Object scope) {
    if (executionId == null || executionId.isBlank()) {
      throw new IllegalArgumentException("lease execution ID is required");
    }
    _executionId = executionId;
    _scope = Objects.requireNonNull(scope);
  }

  /**
   * Reserve a local concurrency-manager/backend identity before any initial writes.
   * @param executionId the owning execution token
   * @param scope the shared local manager/backend identity
   * @return the exclusive lease, before original settings have been collected
   */
  public static RecoveryControlLease acquire(String executionId, Object scope) {
    RecoveryControlLease lease = new RecoveryControlLease(executionId, scope);
    synchronized (OWNERS) {
      RecoveryControlLease owner = OWNERS.putIfAbsent(scope, lease);
      if (owner != null) {
        throw new IllegalStateException("recovery controls are owned by " + owner.executionId());
      }
    }
    return lease;
  }

  public String executionId() {
    return _executionId;
  }

  public synchronized long generation() {
    return _generation;
  }

  public synchronized boolean closed() {
    return _closed;
  }

  public synchronized boolean restored() {
    return _restored;
  }

  public synchronized Map<SettingKey, SettingValue> originalValues() {
    return _original == null ? Map.of() : _original;
  }

  public synchronized Map<SettingKey, SettingValue> lastOwnedValues() {
    return Map.copyOf(_lastOwned);
  }

  synchronized void capture(Map<SettingKey, SettingValue> original) {
    if (_original != null || _closed) {
      throw new IllegalStateException("lease capture is no longer permitted");
    }
    _original = Map.copyOf(original);
    _lastOwned.putAll(original);
  }

  synchronized boolean reserve(String executionId, long generation) {
    if (_closed || _lost || !_executionId.equals(executionId) || generation < 0 || generation < _generation) {
      return false;
    }
    _generation = generation;
    return true;
  }

  synchronized boolean active(long generation) {
    return !_closed && !_lost && generation == _generation;
  }

  /**
   * Invoke only a nonblocking dispatch under the lease fence; waiting belongs to the actor.
   * @param generation the latest admitted command generation
   * @param changes the settings whose attempted values must survive partial writes
   * @param dispatch the nonblocking backend invocation
   * @return the backend's acknowledgement future
   */
  synchronized CompletableFuture<Void> dispatch(long generation, Map<SettingKey, SettingValue> changes,
                                                Supplier<CompletableFuture<Void>> dispatch) {
    if (!active(generation) || _original == null) {
      throw new IllegalStateException("execution or generation was fenced");
    }
    _attempted.putAll(changes);
    _touched.addAll(changes.keySet());
    return dispatch.get();
  }

  /**
   * Classify each observed setting independently so partial writes remain cleanup candidates.
   * @param observed currently known settings; absent keys remain unknown
   * @return ownership quality without treating an absent value as a healthy default
   */
  synchronized Ownership reconcile(Map<SettingKey, SettingValue> observed) {
    boolean unknown = false;
    boolean lost = _lost;
    for (var entry : _lastOwned.entrySet()) {
      SettingValue current = observed.get(entry.getKey());
      if (current == null) {
        unknown = true;
      } else if (current.equals(_attempted.get(entry.getKey()))) {
        entry.setValue(current);
        _attempted.remove(entry.getKey());
      } else if (!current.equals(entry.getValue())) {
        if (!_lost) {
          LOG.warn("Recovery control ownership mismatch: execution={}, generation={}, key={}, original={}, lastOwned={}, attempted={}, current={}",
              _executionId, _generation, entry.getKey(), _original.get(entry.getKey()), entry.getValue(),
              _attempted.get(entry.getKey()), current);
        }
        lost = true;
      }
    }
    if (lost) {
      _lost = true;
      _closed = true;
      return Ownership.LOST;
    }
    return unknown ? Ownership.UNKNOWN : Ownership.VALID;
  }

  synchronized Map<SettingKey, SettingValue> restorationValues(Map<SettingKey, SettingValue> observed) {
    Map<SettingKey, SettingValue> result = new HashMap<>();
    for (SettingKey key : _touched) {
      SettingValue current = observed.get(key);
      if (current != null && (current.equals(_lastOwned.get(key)) || current.equals(_attempted.get(key)))
          && !matchesOriginal(key, current)) {
        result.put(key, _original.get(key));
      }
    }
    return Map.copyOf(result);
  }

  synchronized CompletableFuture<Void> dispatchRestore(Map<SettingKey, SettingValue> changes,
                                                        Supplier<CompletableFuture<Void>> dispatch) {
    if (!_closed || _restored || _terminated) {
      throw new IllegalStateException("restore requires a stopped, unrestored lease");
    }
    _attempted.putAll(changes);
    return dispatch.get();
  }

  synchronized void verifyRestored(Map<SettingKey, SettingValue> observed) {
    List<String> mismatched = _touched.stream().filter(key -> !matchesOriginal(key, observed.get(key)))
        .map(SettingKey::toString).sorted().toList();
    if (_lost || !mismatched.isEmpty()) {
      throw new IllegalStateException("ownership was lost or original controls are not confirmed; leaseLost=" + _lost
          + "; mismatchedManagedKeys=" + mismatched);
    }
    _closed = true;
    _restored = true;
    release();
  }

  private boolean matchesOriginal(SettingKey key, SettingValue current) {
    SettingValue original = _original.get(key);
    // DELETE restores inheritance; a newly changed external default need not equal the old effective value.
    return current != null && original != null && (!key.isConfig() || original.dynamic()
        ? original.equals(current) : !current.dynamic());
  }

  @Override
  public synchronized void close() {
    _closed = true;
    if (_touched.isEmpty()) {
      release();
    }
  }

  synchronized void terminate() {
    _terminated = true;
    close();
  }

  private void release() {
    synchronized (OWNERS) {
      OWNERS.remove(_scope, this);
    }
  }

  /** UNKNOWN differs from foreign modification and never grants another write. */
  public enum Ownership { VALID, UNKNOWN, LOST }

  public enum SettingKind { BROKER, TOPIC, GLOBAL_C, FLAG }

  /** Config resources and local control values share one immutable ownership journal. */
  public record SettingKey(SettingKind kind, String entity, String name) {
    public SettingKey {
      Objects.requireNonNull(kind);
      if (entity == null || entity.isBlank() || name == null || name.isBlank()) {
        throw new IllegalArgumentException("setting identity is required");
      }
    }

    /**
     * Identify a broker config entry.
     * @param broker a non-negative broker ID
     * @param name the Kafka configuration key
     * @return the detached config identity
     */
    public static SettingKey broker(int broker, String name) {
      if (broker < 0) {
        throw new IllegalArgumentException("broker ID must be non-negative");
      }
      return new SettingKey(SettingKind.BROKER, Integer.toString(broker), name);
    }

    public static SettingKey topic(String topic, String name) {
      return new SettingKey(SettingKind.TOPIC, topic, name);
    }

    public static SettingKey globalC() {
      return new SettingKey(SettingKind.GLOBAL_C, "cluster", "requestedGlobalC");
    }

    public static SettingKey flag(String name) {
      return new SettingKey(SettingKind.FLAG, "adjuster", name);
    }

    boolean isConfig() {
      return kind == SettingKind.BROKER || kind == SettingKind.TOPIC;
    }
  }

  /** Dynamic=false on a config means an inherited effective value, restored by DELETE. */
  public record SettingValue(String value, boolean dynamic) {
    public static SettingValue dynamic(String value) {
      return new SettingValue(value, true);
    }

    public static SettingValue inherited(String value) {
      return new SettingValue(value, false);
    }

    public static SettingValue local(String value) {
      return new SettingValue(value, false);
    }
  }
}
