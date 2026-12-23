/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 */
package com.linkedin.kafka.cruisecontrol.executor;

import com.codahale.metrics.MetricRegistry;
import com.linkedin.kafka.cruisecontrol.KafkaCruiseControlUnitTestUtils;
import com.linkedin.kafka.cruisecontrol.common.MetadataClient;
import com.linkedin.kafka.cruisecontrol.common.TopicMinIsrCache;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig;
import com.linkedin.kafka.cruisecontrol.executor.strategy.ReplicaMovementStrategy;
import com.linkedin.kafka.cruisecontrol.executor.recovery.RecoveryController;
import com.linkedin.kafka.cruisecontrol.model.ReplicaPlacementInfo;
import com.linkedin.kafka.cruisecontrol.monitor.LoadMonitor;
import java.lang.reflect.InvocationTargetException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.common.utils.Time;
import org.easymock.EasyMock;
import org.junit.Test;

import static org.junit.Assert.*;


/** Exercise Executor initialization with its real task manager and planner, not a substitute planner. */
public class ExecutorCoordinatedMetadataTest {
  private static final Node SOURCE = new Node(1, "source", 9092, "zone-a");
  private static final Node TARGET = new Node(2, "target", 9092, "zone-b");
  private static final TopicPartition PARTITION = new TopicPartition("fixture", 0);

  @Test
  public void testStaleConsumerMetadataCannotDropRealProposedPartition() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", KafkaFuture.completedFuture(description(SOURCE))));
    fixture.initialize();
    assertEquals(1, fixture._manager.numRemainingInterBrokerPartitionMovements());
    assertEquals(193, fixture._manager.remainingInterBrokerDataToMoveInMB());
  }

  @Test
  public void testFreshAlreadyAppliedAssignmentIsStillANoop() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", KafkaFuture.completedFuture(description(TARGET))));
    fixture.initialize();
    assertEquals(0, fixture._manager.numRemainingInterBrokerPartitionMovements());
  }

  @Test
  public void testAuthoritativelyDeletedTopicIsStillANoop() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", failed(new UnknownTopicOrPartitionException("deleted"))));
    fixture.initialize();
    assertEquals(0, fixture._manager.numRemainingInterBrokerPartitionMovements());
  }

  @Test
  public void testUnreadableMetadataCannotAuthorizeSuccessfulNoop() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", failed(new TopicAuthorizationException("fixture"))));
    assertThrows(IllegalStateException.class, fixture::initialize);
    assertEquals(0, fixture._manager.numRemainingInterBrokerPartitionMovements());
  }

  @Test
  public void testPartialTopicResponseCannotAuthorizeSuccessfulNoop() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of());
    assertThrows(IllegalStateException.class, fixture::initialize);
  }

  @Test
  public void testMissingPartitionOfExistingTopicCannotAuthorizeSuccessfulNoop() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", KafkaFuture.completedFuture(new TopicDescription("fixture", false, List.of()))));
    assertThrows(IllegalStateException.class, fixture::initialize);
  }

  @Test
  public void testMetadataTimeoutCancelsOwnedQueryWithoutClosingSharedAdmin() throws Exception {
    Fixture fixture = new Fixture();
    KafkaFutureImpl<TopicDescription> unavailable = new KafkaFutureImpl<>();
    fixture.topics(Map.of("fixture", unavailable));
    assertThrows(IllegalStateException.class, fixture::initialize);
    assertTrue(unavailable.isCancelled());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testExecutionProgressRefreshSeesNewAssignmentInsteadOfStaleConsumerView() throws Exception {
    Fixture fixture = new Fixture();
    fixture.topics(Map.of("fixture", KafkaFuture.completedFuture(description(SOURCE))));
    fixture.initialize();
    fixture._topics = Map.of("fixture", KafkaFuture.completedFuture(description(TARGET)));

    Cluster progressed = fixture.progress();

    assertEquals(TARGET, progressed.leaderFor(PARTITION));
    assertEquals(TARGET, progressed.partition(PARTITION).replicas()[0]);
    assertEquals(progressed, value(fixture._executor, "_coordinatedExecutionCluster"));
    fixture._topics = Map.of("fixture", failed(new TopicAuthorizationException("fixture")));
    assertThrows("failed refresh cannot report completion or deletion using the stale view", IllegalStateException.class, fixture::progress);
  }

  @Test
  public void testFreshViewPreservesRacksIsrAndOfflineReplicaWithoutInventingDomains() throws Exception {
    Fixture fixture = new Fixture();
    Node dead = new Node(6, "offline", 9092, "zone-c");
    fixture.topics(Map.of("fixture", KafkaFuture.completedFuture(new TopicDescription("fixture", false,
        List.of(new TopicPartitionInfo(0, SOURCE, List.of(SOURCE, TARGET, dead), List.of(SOURCE, TARGET)))))));
    fixture.initialize();

    Cluster cluster = fixture.progress();

    assertEquals(Set.of(1, 2), cluster.nodes().stream().map(Node::id).collect(java.util.stream.Collectors.toSet()));
    assertArrayEquals(new Node[]{SOURCE, TARGET, dead}, cluster.partition(PARTITION).replicas());
    assertArrayEquals(new Node[]{SOURCE, TARGET}, cluster.partition(PARTITION).inSyncReplicas());
    assertArrayEquals(new Node[]{dead}, cluster.partition(PARTITION).offlineReplicas());
    assertEquals("zone-c", cluster.partition(PARTITION).offlineReplicas()[0].rack());
    assertEquals("zone-a", cluster.nodeById(1).rack());
  }

  @Test
  public void testLegacyPlanningRetainsConsumerMetadataPath() throws Exception {
    Fixture fixture = new Fixture();
    field(fixture._executor, "_coordinatedReservationId", null);
    fixture.initialize();
    assertEquals(0, fixture._manager.numRemainingInterBrokerPartitionMovements());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testMembershipAndTopicQueriesShareDeadlineAndCancelBothOwnedFutures() throws Exception {
    Fixture fixture = new Fixture();
    KafkaFutureImpl<Collection<Node>> nodes = new KafkaFutureImpl<>();
    KafkaFutureImpl<TopicDescription> topics = new KafkaFutureImpl<>();
    fixture._nodes = nodes;
    fixture.topics(Map.of("fixture", topics));
    assertThrows(IllegalStateException.class, fixture::initialize);
    assertTrue(nodes.isCancelled());
    assertTrue(topics.isCancelled());
    EasyMock.verify(fixture._admin);
  }

  @Test
  public void testInterruptedMetadataReadPreservesInterruptAndCancelsOwnedQuery() throws Exception {
    Fixture fixture = new Fixture();
    KafkaFutureImpl<TopicDescription> topics = new KafkaFutureImpl<>();
    fixture.topics(Map.of("fixture", topics));
    try {
      Thread.currentThread().interrupt();
      assertThrows(IllegalStateException.class, fixture::initialize);
      assertTrue(Thread.currentThread().isInterrupted());
      assertTrue(topics.isCancelled());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testLateMetadataCannotPopulateReplacedExecutionOrCreateTasks() throws Exception {
    Fixture fixture = new Fixture();
    @SuppressWarnings("unchecked")
    KafkaFuture<TopicDescription> delayed = EasyMock.mock(KafkaFuture.class);
    EasyMock.expect(delayed.get(EasyMock.anyLong(), EasyMock.eq(TimeUnit.NANOSECONDS))).andAnswer(() -> {
      field(fixture._executor, "_coordinatedReservationId", "next-owner");
      return description(SOURCE);
    });
    EasyMock.expect(delayed.isDone()).andReturn(true).anyTimes();
    EasyMock.replay(delayed);
    fixture.topics(Map.of("fixture", delayed));
    assertThrows(IllegalStateException.class, fixture::initialize);
    assertEquals(0, fixture._manager.numRemainingInterBrokerPartitionMovements());
    assertNull(value(fixture._executor, "_coordinatedExecutionCluster"));
    EasyMock.verify(delayed);
  }

  private static TopicDescription description(Node replica) {
    return new TopicDescription("fixture", false, List.of(new TopicPartitionInfo(0, replica, List.of(replica), List.of(replica))));
  }

  private static KafkaFuture<TopicDescription> failed(Throwable failure) {
    KafkaFutureImpl<TopicDescription> future = new KafkaFutureImpl<>();
    future.completeExceptionally(failure);
    return future;
  }

  private static void field(Object target, String name, Object value) throws Exception {
    var field = Executor.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(target, value);
  }

  private static Object value(Object target, String name) throws Exception {
    var field = Executor.class.getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private static final class Fixture {
    private final Executor _executor = EasyMock.partialMockBuilder(Executor.class)
        .addMockedMethod("hasOngoingExecution").addMockedMethod("setRequestedMaxInterBrokerPartitionMovements")
        .addMockedMethod("setRequestedExecutionProgressCheckIntervalMs").createNiceMock();
    private final AdminClient _admin = EasyMock.mock(AdminClient.class);
    private final ExecutionTaskManager _manager;
    private final MetadataClient _metadata = EasyMock.niceMock(MetadataClient.class);
    private final TopicMinIsrCache _minIsr = EasyMock.niceMock(TopicMinIsrCache.class);
    private final Executor.ConcurrencyAdjuster _adjuster = EasyMock.niceMock(Executor.ConcurrencyAdjuster.class);
    private Map<String, KafkaFuture<TopicDescription>> _topics;
    private KafkaFuture<Collection<Node>> _nodes = KafkaFuture.completedFuture(List.of(SOURCE, TARGET));

    private Fixture() throws Exception {
      var properties = KafkaCruiseControlUnitTestUtils.getKafkaCruiseControlProperties();
      properties.put(ExecutorConfig.LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG, "50");
      var config = new KafkaCruiseControlConfig(properties);
      _manager = new ExecutionTaskManager(_admin, new MetricRegistry(), Time.SYSTEM, config);
      Cluster stale = new Cluster("cluster", List.of(SOURCE, TARGET), List.of(), Set.of(), Set.of());
      EasyMock.expect(_metadata.refreshMetadata()).andReturn(new MetadataClient.ClusterAndGeneration(stale, 2)).anyTimes();
      EasyMock.expect(_metadata.cluster()).andReturn(stale).anyTimes();
      EasyMock.expect(_minIsr.minIsrWithTimeByTopic()).andReturn(Map.of()).anyTimes();
      for (var entry : Map.<String, Object>ofEntries(
          Map.entry("_config", config), Map.entry("_adminClient", _admin), Map.entry("_metadataClient", _metadata),
          Map.entry("_executionTaskManager", _manager), Map.entry("_topicMinIsrCache", _minIsr), Map.entry("_concurrencyAdjuster", _adjuster),
          Map.entry("_uuid", "owner"), Map.entry("_coordinatedReservationId", "owner"),
          Map.entry("_coordinatedPartitions", Set.of(PARTITION)),
          Map.entry("_reasonSupplier", (Supplier<String>) () -> "test"),
          Map.entry("_latestDemoteStartTimeMsByBrokerId", new ConcurrentHashMap<>()),
          Map.entry("_latestRemoveStartTimeMsByBrokerId", new ConcurrentHashMap<>())).entrySet()) {
        field(_executor, entry.getKey(), entry.getValue());
      }
    }

    private void topics(Map<String, KafkaFuture<TopicDescription>> topics) {
      _topics = topics;
      DescribeClusterResult membership = EasyMock.mock(DescribeClusterResult.class);
      EasyMock.expect(_admin.describeCluster(EasyMock.anyObject(DescribeClusterOptions.class))).andReturn(membership).anyTimes();
      EasyMock.expect(membership.nodes()).andReturn(_nodes).anyTimes();
      DescribeTopicsResult descriptions = EasyMock.mock(DescribeTopicsResult.class);
      EasyMock.expect(_admin.describeTopics(EasyMock.eq(Set.of("fixture")), EasyMock.anyObject(DescribeTopicsOptions.class)))
          .andReturn(descriptions).anyTimes();
      EasyMock.expect(descriptions.topicNameValues()).andAnswer(() -> _topics).anyTimes();
      EasyMock.replay(membership, descriptions);
    }

    private void initialize() throws Exception {
      EasyMock.replay(_executor, _admin, _metadata, _minIsr, _adjuster);
      var init = Executor.class.getDeclaredMethod("initProposalExecution", Collection.class, Collection.class,
          Integer.class, Integer.class, Integer.class, Integer.class, Integer.class, Long.class,
          ReplicaMovementStrategy.class, boolean.class, LoadMonitor.class);
      init.setAccessible(true);
      try {
        init.invoke(_executor, List.of(new ExecutionProposal(PARTITION, 193, new ReplicaPlacementInfo(1),
            List.of(new ReplicaPlacementInfo(1)), List.of(new ReplicaPlacementInfo(2)))), Set.of(),
            null, null, null, null, null, null, null, true, null);
      } catch (InvocationTargetException failure) {
        throw (Exception) failure.getCause();
      }
    }

    private Cluster progress() throws Exception {
      Class<?> runnable = java.util.Arrays.stream(Executor.class.getDeclaredClasses())
          .filter(type -> type.getSimpleName().equals("ProposalExecutionRunnable")).findFirst().orElseThrow();
      var constructor = runnable.getDeclaredConstructor(Executor.class, LoadMonitor.class, Collection.class, Collection.class,
          Long.class, boolean.class, RecoveryController.class);
      constructor.setAccessible(true);
      Object worker = constructor.newInstance(_executor, null, null, null, null, false, null);
      var check = runnable.getDeclaredMethod("getClusterForExecutionProgressCheck");
      check.setAccessible(true);
      try {
        return (Cluster) check.invoke(worker);
      } catch (InvocationTargetException failure) {
        throw (Exception) failure.getCause();
      }
    }
  }
}
