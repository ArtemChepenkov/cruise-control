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

package com.linkedin.kafka.cruisecontrol.executor;

import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.common.MetadataClient;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import com.linkedin.kafka.cruisecontrol.exception.OngoingExecutionException;
import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.ListPartitionReassignmentsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.easymock.EasyMock;
import org.junit.Test;

import static org.junit.Assert.*;


/** Startup verifies fresh membership and every live broker; a stale cached dead broker is not a target. */
public class ExecutorStartupSanityTest {
  private static final List<Node> LIVE = List.of(new Node(1, "live-1", 9092), new Node(2, "live-2", 9092));

  @Test
  public void testFreshMembershipExcludesDeadBrokerFromStaleMetadataWithoutSkippingLiveChecks() throws Exception {
    Fixture fixture = new Fixture();
    fixture.nodes(KafkaFuture.completedFuture(LIVE));
    KafkaFutureImpl<Map<String, LogDirDescription>> dead = new KafkaFutureImpl<>();
    fixture.logDirs(Map.of(1, directory(false), 2, directory(false), 6, dead));
    fixture.replay();

    fixture.check();

    assertEquals(Set.of(1, 2), fixture._requestedBrokers);
    assertFalse("the stale broker's logdir request must never be awaited or cancelled", dead.isDone());
    fixture.verify();
  }

  @Test
  public void testFailedLiveMembershipQueryCannotAuthorizeStartup() throws Exception {
    Fixture fixture = new Fixture();
    KafkaFutureImpl<Collection<Node>> nodes = new KafkaFutureImpl<>();
    nodes.completeExceptionally(new IllegalStateException("membership unavailable"));
    fixture.nodes(nodes);
    fixture.replay();

    IllegalStateException failure = assertThrows(IllegalStateException.class, fixture::check);

    assertEquals(java.util.concurrent.ExecutionException.class, failure.getCause().getClass());
    assertEquals("membership unavailable", failure.getCause().getCause().getMessage());
    assertNull(fixture._requestedBrokers);
    fixture.verify();
  }

  @Test
  public void testEmptyLiveMembershipCannotAuthorizeStartup() throws Exception {
    Fixture fixture = new Fixture();
    fixture.nodes(KafkaFuture.completedFuture(List.of()));
    fixture.replay();

    assertThrows(IllegalStateException.class, fixture::check);

    assertNull(fixture._requestedBrokers);
    fixture.verify();
  }

  @Test
  public void testLiveMembershipTimeoutIsBoundedAndCancelsOnlyItsQuery() throws Exception {
    Fixture fixture = new Fixture();
    KafkaFutureImpl<Collection<Node>> nodes = new KafkaFutureImpl<>();
    fixture.nodes(nodes);
    fixture.replay();

    IllegalStateException failure = assertThrows(IllegalStateException.class, fixture::check);

    assertEquals(TimeoutException.class, failure.getCause().getClass());
    assertTrue(nodes.isCancelled());
    assertNull(fixture._requestedBrokers);
    fixture.verify();
  }

  @Test
  public void testOngoingLiveDiskMovementStillRejectsStartup() throws Exception {
    Fixture fixture = new Fixture();
    fixture.nodes(KafkaFuture.completedFuture(LIVE));
    fixture.logDirs(Map.of(1, directory(false), 2, directory(true)));
    fixture.replay();

    assertThrows(OngoingExecutionException.class, fixture::check);

    assertEquals(Set.of(1, 2), fixture._requestedBrokers);
    fixture.verify();
  }

  @Test
  public void testUnreadableLiveBrokerIsNotIgnoredAsAnOfflineBroker() throws Exception {
    Fixture fixture = new Fixture();
    fixture.nodes(KafkaFuture.completedFuture(LIVE));
    KafkaFutureImpl<Map<String, LogDirDescription>> blocked = new KafkaFutureImpl<>();
    fixture.logDirs(Map.of(1, directory(false), 2, blocked));
    fixture.replay();

    IllegalStateException failure = assertThrows(IllegalStateException.class, fixture::check);

    assertEquals(TimeoutException.class, failure.getCause().getClass());
    fixture.verify();
  }

  @Test
  public void testKnownOfflineDiskStillChecksReadableLiveDirectories() throws Exception {
    for (boolean ongoing : List.of(false, true)) {
      Fixture fixture = new Fixture();
      fixture.nodes(KafkaFuture.completedFuture(LIVE));
      fixture.logDirs(Map.of(1, KafkaFuture.completedFuture(Map.of(
          "/failed", new LogDirDescription(new KafkaStorageException("offline disk"), Map.of()),
          "/kafka", new LogDirDescription(null, Map.of(new TopicPartition("topic", 0), new ReplicaInfo(100, 0, ongoing))))),
          2, directory(false)));
      fixture.replay();

      if (ongoing) {
        assertThrows(OngoingExecutionException.class, fixture::check);
      } else {
        fixture.check();
      }

      assertEquals(Set.of(1, 2), fixture._requestedBrokers);
      fixture.verify();
    }
  }

  private static KafkaFuture<Map<String, LogDirDescription>> directory(boolean ongoing) {
    return KafkaFuture.completedFuture(Map.of("/kafka", new LogDirDescription(null,
        Map.of(new TopicPartition("topic", 0), new ReplicaInfo(100, 0, ongoing)))));
  }

  private static final class Fixture {
    private final Executor _executor = EasyMock.partialMockBuilder(Executor.class)
        .addMockedMethod("hasOngoingExecution").createMock();
    private final AdminClient _admin = EasyMock.mock(AdminClient.class);
    private final MetadataClient _metadata = EasyMock.niceMock(MetadataClient.class);
    private final ListPartitionReassignmentsResult _reassignments = EasyMock.mock(ListPartitionReassignmentsResult.class);
    private DescribeClusterResult _cluster;
    private DescribeLogDirsResult _logDirs;
    private Set<Integer> _requestedBrokers;

    private Fixture() throws Exception {
      var properties = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
      properties.put(ExecutorConfig.LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG, "50");
      var config = new KafkaCruiseControlConfig(properties);
      List<Node> stale = List.of(LIVE.get(0), LIVE.get(1), new Node(6, "stopped-6", 9092));
      EasyMock.expect(_metadata.cluster()).andReturn(new Cluster("cluster", stale, List.of(), Set.of(), Set.of())).anyTimes();
      EasyMock.expect(_admin.listPartitionReassignments()).andReturn(_reassignments);
      EasyMock.expect(_reassignments.reassignments()).andReturn(KafkaFuture.completedFuture(Map.of()));
      for (var entry : Map.<String, Object>of("_adminClient", _admin, "_metadataClient", _metadata, "_config", config).entrySet()) {
        var field = Executor.class.getDeclaredField(entry.getKey());
        field.setAccessible(true);
        field.set(_executor, entry.getValue());
      }
    }

    private void nodes(KafkaFuture<Collection<Node>> future) {
      _cluster = EasyMock.mock(DescribeClusterResult.class);
      EasyMock.expect(_admin.describeCluster(EasyMock.anyObject(DescribeClusterOptions.class))).andAnswer(() -> {
        DescribeClusterOptions options = EasyMock.getCurrentArgument(0);
        assertFalse(options.includeFencedBrokers());
        assertEquals(Integer.valueOf(50), options.timeoutMs());
        return _cluster;
      });
      EasyMock.expect(_cluster.nodes()).andReturn(future);
    }

    private void logDirs(Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> available) {
      _logDirs = EasyMock.mock(DescribeLogDirsResult.class);
      EasyMock.expect(_admin.describeLogDirs(EasyMock.anyObject(Collection.class))).andAnswer(() -> {
        Collection<Integer> brokers = EasyMock.getCurrentArgument(0);
        _requestedBrokers = Set.copyOf(brokers);
        return _logDirs;
      });
      EasyMock.expect(_logDirs.descriptions()).andAnswer(() -> {
        Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> result = new HashMap<>(available);
        result.keySet().retainAll(_requestedBrokers);
        return result;
      });
    }

    private void replay() {
      EasyMock.replay(_executor, _admin, _metadata, _reassignments);
      if (_cluster != null) {
        EasyMock.replay(_cluster);
      }
      if (_logDirs != null) {
        EasyMock.replay(_logDirs);
      }
    }

    private void verify() {
      EasyMock.verify(_executor, _admin, _metadata, _reassignments);
      if (_cluster != null) {
        EasyMock.verify(_cluster);
      }
      if (_logDirs != null) {
        EasyMock.verify(_logDirs);
      }
    }

    private void check() throws Exception {
      var sanity = Executor.class.getDeclaredMethod("sanityCheckOngoingMovement");
      sanity.setAccessible(true);
      try {
        sanity.invoke(_executor);
      } catch (InvocationTargetException failure) {
        if (failure.getCause() instanceof Exception exception) {
          throw exception;
        }
        if (failure.getCause() instanceof Error error) {
          throw error;
        }
        throw failure;
      }
    }
  }
}
