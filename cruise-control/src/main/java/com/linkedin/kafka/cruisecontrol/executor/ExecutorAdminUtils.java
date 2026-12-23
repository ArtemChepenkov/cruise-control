/*
 * Copyright 2019 LinkedIn Corp. Licensed under the BSD 2-Clause License (the "License"). See License in the project root for license information.
 */

package com.linkedin.kafka.cruisecontrol.executor;

import java.util.Collection;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import com.linkedin.kafka.cruisecontrol.config.KafkaCruiseControlConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionReplica;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.LogDirNotFoundException;
import org.apache.kafka.common.errors.ReplicaNotAvailableException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.linkedin.kafka.cruisecontrol.config.constants.ExecutorConfig.LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG;
import static org.apache.kafka.clients.admin.DescribeReplicaLogDirsResult.ReplicaLogDirInfo;

public final class ExecutorAdminUtils {
  private static final Logger LOG = LoggerFactory.getLogger(ExecutorAdminUtils.class);

  private ExecutorAdminUtils() {

  }

  /**
   * Fetch the logdir information for subject replicas in intra-broker replica movement tasks.
   *
   * @param tasks The tasks to check.
   * @param adminClient The adminClient to send describeReplicaLogDirs request.
   * @param config The config object that holds all the Cruise Control related configs
   * @return Replica logdir information by task.
   */
  static Map<ExecutionTask, ReplicaLogDirInfo> getLogdirInfoForExecutionTask(Collection<ExecutionTask> tasks,
                                                                             AdminClient adminClient,
                                                                             KafkaCruiseControlConfig config) {
    Set<TopicPartitionReplica> replicasToCheck = new HashSet<>();
    Map<ExecutionTask, ReplicaLogDirInfo> logdirInfoByTask = new HashMap<>();
    Map<TopicPartitionReplica, ExecutionTask> taskByReplica = new HashMap<>();
    tasks.forEach(t -> {
      TopicPartitionReplica tpr = new TopicPartitionReplica(t.proposal().topic(), t.proposal().partitionId(), t.brokerId());
      replicasToCheck.add(tpr);
      taskByReplica.put(tpr, t);
    });
    Map<TopicPartitionReplica, KafkaFuture<ReplicaLogDirInfo>> logDirsByReplicas = adminClient.describeReplicaLogDirs(replicasToCheck).values();
    for (Map.Entry<TopicPartitionReplica, KafkaFuture<ReplicaLogDirInfo>> entry : logDirsByReplicas.entrySet()) {
      try {
        ReplicaLogDirInfo info = entry.getValue().get(config.getLong(LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG), TimeUnit.MILLISECONDS);
        logdirInfoByTask.put(taskByReplica.get(entry.getKey()), info);
      } catch (InterruptedException | ExecutionException | TimeoutException e) {
        LOG.warn("Encounter exception {} when fetching logdir information for replica {}", e.getMessage(), entry.getKey());
      }
    }
    return logdirInfoByTask;
  }

  /**
   * Execute intra-broker replica movement tasks by sending alterReplicaLogDirs request.
   *
   * @param tasksToExecute The tasks to execute.
   * @param adminClient The adminClient to send alterReplicaLogDirs request.
   * @param executionTaskManager The task manager to do bookkeeping for task execution state.
   * @param config The config object that holds all the Cruise Control related configs
   */
  static void executeIntraBrokerReplicaMovements(List<ExecutionTask> tasksToExecute,
                                                 AdminClient adminClient,
                                                 ExecutionTaskManager executionTaskManager,
                                                 KafkaCruiseControlConfig config) {
    Map<TopicPartitionReplica, String> replicaAssignment = new HashMap<>();
    Map<TopicPartitionReplica, ExecutionTask> replicaToTask = new HashMap<>();
    tasksToExecute.forEach(t -> {
      TopicPartitionReplica tpr = new TopicPartitionReplica(t.proposal().topic(), t.proposal().partitionId(), t.brokerId());
      replicaAssignment.put(tpr, t.proposal().replicasToMoveBetweenDisksByBroker().get(t.brokerId()).logdir());
      replicaToTask.put(tpr, t);
    });
    for (Map.Entry<TopicPartitionReplica, KafkaFuture<Void>> entry: adminClient.alterReplicaLogDirs(replicaAssignment).values().entrySet()) {
      try {
        entry.getValue().get(config.getLong(LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG), TimeUnit.MILLISECONDS);
      } catch (InterruptedException | ExecutionException | TimeoutException | LogDirNotFoundException | KafkaStorageException
          | ReplicaNotAvailableException e) {
        LOG.warn("Encounter exception {} when trying to execute task {}, mark task dead.", e.getMessage(), replicaToTask.get(entry.getKey()));
        executionTaskManager.markTaskAborting(replicaToTask.get(entry.getKey()));
        executionTaskManager.markTaskDead(replicaToTask.get(entry.getKey()));
      }
    }
  }

  /**
   * Retrieve fresh unfenced membership instead of targeting stale cached offline brokers.
   * @param adminClient cluster query client
   * @param config bounded query timeout configuration
   * @return the nonempty set of brokers reported by the fresh cluster response
   */
  static Set<Integer> liveBrokerIdsForMovementCheck(AdminClient adminClient, KafkaCruiseControlConfig config)
      throws InterruptedException, ExecutionException, TimeoutException {
    long timeoutMs = config.getLong(LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG);
    KafkaFuture<Collection<Node>> nodes = adminClient.describeCluster(new DescribeClusterOptions()
        .includeFencedBrokers(false).timeoutMs((int) Math.min(Integer.MAX_VALUE, timeoutMs))).nodes();
    Set<Integer> brokers = new HashSet<>();
    try {
      for (Node node : nodes.get(timeoutMs, TimeUnit.MILLISECONDS)) {
        brokers.add(node.id());
      }
    } catch (InterruptedException | TimeoutException unavailable) {
      nodes.cancel(true);
      throw unavailable;
    }
    if (brokers.isEmpty()) {
      throw new IllegalStateException("Cannot verify ongoing movements without live brokers.");
    }
    return brokers;
  }

  /**
   * Read the V2 execution's assignments and live membership without the consumer metadata cache's stale fallback.
   * Only an explicit topic-not-found response permits a deleted-topic no-op. A partial or unreadable response fails closed.
   * @param adminClient borrowed client, which remains open
   * @param partitions all proposed partitions, including pending and active tasks
   * @param config bounded query timeout configuration
   * @return a fresh view for planning, risk ordering, task snapshots and completion/dead-broker checks
   */
  static Cluster coordinatedExecutionCluster(AdminClient adminClient, Set<TopicPartition> partitions,
                                             KafkaCruiseControlConfig config) {
    long timeoutMs = config.getLong(LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG);
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    int requestTimeout = (int) Math.min(Integer.MAX_VALUE, timeoutMs);
    Set<String> topics = new HashSet<>();
    partitions.forEach(partition -> topics.add(partition.topic()));
    List<KafkaFuture<?>> owned = new ArrayList<>();
    try {
      KafkaFuture<Collection<Node>> nodesFuture = adminClient.describeCluster(new DescribeClusterOptions()
          .includeFencedBrokers(false).timeoutMs(requestTimeout)).nodes();
      owned.add(nodesFuture);
      Map<String, KafkaFuture<TopicDescription>> descriptions = topics.isEmpty() ? Map.of()
          : adminClient.describeTopics(topics, new DescribeTopicsOptions().timeoutMs(requestTimeout)).topicNameValues();
      owned.addAll(descriptions.values());
      if (!descriptions.keySet().containsAll(topics)) {
        throw new IllegalStateException("Incomplete topic metadata for coordinated execution: " + topics);
      }
      Collection<Node> nodes = nodesFuture.get(remainingMetadataNanos(deadline), TimeUnit.NANOSECONDS);
      if (nodes.isEmpty()) {
        throw new IllegalStateException("Cannot verify coordinated execution without live brokers.");
      }
      Set<Integer> live = new HashSet<>();
      nodes.forEach(node -> live.add(node.id()));
      List<PartitionInfo> assignments = new ArrayList<>();
      Set<TopicPartition> confirmed = new HashSet<>();
      Set<String> deleted = new HashSet<>();
      Set<String> internal = new HashSet<>();
      for (String topic : topics) {
        TopicDescription description;
        try {
          description = descriptions.get(topic).get(remainingMetadataNanos(deadline), TimeUnit.NANOSECONDS);
        } catch (ExecutionException unavailable) {
          if (unavailable.getCause() instanceof UnknownTopicOrPartitionException) {
            deleted.add(topic);
            continue;
          }
          throw unavailable;
        }
        if (!topic.equals(description.name())) {
          throw new IllegalStateException("Mismatched topic metadata for coordinated execution: " + topic);
        }
        if (description.isInternal()) {
          internal.add(topic);
        }
        for (var partition : description.partitions()) {
          if (partition.replicas().isEmpty()) {
            throw new IllegalStateException("Empty assignment for " + topic + "-" + partition.partition());
          }
          Node[] replicas = partition.replicas().toArray(Node[]::new);
          Node[] offline = partition.replicas().stream().filter(node -> !live.contains(node.id())).toArray(Node[]::new);
          assignments.add(new PartitionInfo(topic, partition.partition(), partition.leader(), replicas,
              partition.isr().toArray(Node[]::new), offline));
          confirmed.add(new TopicPartition(topic, partition.partition()));
        }
      }
      for (TopicPartition partition : partitions) {
        if (!deleted.contains(partition.topic()) && !confirmed.contains(partition)) {
          throw new IllegalStateException("Missing partition metadata for coordinated execution: " + partition);
        }
      }
      return new Cluster(null, nodes, assignments, Set.of(), internal);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while verifying coordinated execution metadata", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("Cannot verify fresh coordinated execution metadata", unavailable);
    } finally {
      owned.stream().filter(future -> !future.isDone()).forEach(future -> future.cancel(true));
    }
  }

  private static long remainingMetadataNanos(long deadline) throws TimeoutException {
    long remaining = deadline - System.nanoTime();
    if (remaining <= 0) {
      throw new TimeoutException("Coordinated execution metadata deadline exceeded");
    }
    return remaining;
  }

  /**
   * Check whether there is ongoing intra-broker replica movement.
   * @param brokersToCheck List of broker to check.
   * @param adminClient The adminClient to send describeLogDirs request.
   * @param config The config object that holds all the Cruise Control related configs
   * @return {@code true} if there is ongoing intra-broker replica movement.
   */
  static boolean hasOngoingIntraBrokerReplicaMovement(Collection<Integer> brokersToCheck, AdminClient adminClient,
                                                      KafkaCruiseControlConfig config)
      throws InterruptedException, ExecutionException, TimeoutException {
    Map<Integer, KafkaFuture<Map<String, LogDirDescription>>> logDirsByBrokerId = adminClient.describeLogDirs(brokersToCheck).descriptions();
    for (Map.Entry<Integer, KafkaFuture<Map<String, LogDirDescription>>> entry : logDirsByBrokerId.entrySet()) {
      Map<String, LogDirDescription> logInfos = entry.getValue().get(config.getLong(LOGDIR_RESPONSE_TIMEOUT_MS_CONFIG), TimeUnit.MILLISECONDS);
      for (LogDirDescription info : logInfos.values()) {
        if (info.error() == null) {
          if (info.replicaInfos().values().stream().anyMatch(ReplicaInfo::isFuture)) {
            return true;
          }
        }
      }
    }
    return false;
  }
}

