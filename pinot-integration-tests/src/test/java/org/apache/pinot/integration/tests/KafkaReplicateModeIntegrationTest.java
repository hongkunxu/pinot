/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pinot.integration.tests;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.File;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.io.FileUtils;
import org.apache.helix.HelixManager;
import org.apache.helix.HelixManagerFactory;
import org.apache.helix.InstanceType;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.pinot.common.assignment.ReplicateModeAssignmentUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.core.realtime.PinotLLCRealtimeSegmentManager;
import org.apache.pinot.controller.util.SegmentArtifactUtils;
import org.apache.pinot.core.data.manager.realtime.RealtimeSegmentDataManager;
import org.apache.pinot.core.data.manager.realtime.RealtimeTableDataManager;
import org.apache.pinot.plugin.inputformat.json.JSONMessageDecoder;
import org.apache.pinot.segment.local.data.manager.SegmentDataManager;
import org.apache.pinot.server.realtime.ControllerLeaderLocator;
import org.apache.pinot.server.starter.helix.BaseServerStarter;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.StreamConfigProperties;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Server;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.pinot.util.TestUtils;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.CONSUMING;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status.COMMITTING;
import static org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status.DONE;
import static org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status.IN_PROGRESS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;


/// Verifies Kafka replicate-mode rollover and immutable fanout in an isolated Pinot cluster.
public class KafkaReplicateModeIntegrationTest extends BaseClusterIntegrationTest {
  private static final int ROWS_PER_PHASE = 50;
  private static final long WAIT_MS = 120_000L;

  private String _topic;
  private int _topicPartitions = 1;
  private HelixManager _locatorHelixManager;
  private Field _locatorSingletonField;
  private ControllerLeaderLocator _previousLocator;
  private boolean _locatorReplaced;

  @Override
  protected int getNumKafkaPartitions() {
    return _topicPartitions;
  }

  @Override
  protected String getKafkaTopic() {
    return _topic;
  }

  @Override
  protected void overrideControllerConf(Map<String, Object> properties) {
    properties.put(ControllerConf.DATA_DIR, new File(_tempDir, "deepStore").toURI().toString());
  }

  @Override
  protected void overrideServerConf(PinotConfiguration configuration) {
    configuration.setProperty("pinot.server.instance.segment.store.uri", _controllerConfig.getDataDir());
    configuration.setProperty(Server.CONFIG_OF_SHUTDOWN_ENABLE_QUERY_CHECK, false);
    configuration.setProperty(Server.CONFIG_OF_SHUTDOWN_ENABLE_RESOURCE_CHECK, false);
  }

  @BeforeClass
  public void setUp()
      throws Exception {
    TestUtils.ensureDirectoriesExistAndEmpty(_tempDir, _segmentDir, _tarDir);
    startZk();
    startKafkaWithoutTopic();
    startController();
    initializeTestControllerLocator();
    startBroker();
    startServers(3);
  }

  private void initializeTestControllerLocator()
      throws Exception {
    // The production singleton retains the first Server's manager. A separate spectator keeps discovery usable
    // when this single-JVM test stops that Server or restarts the Controller.
    _locatorHelixManager = HelixManagerFactory.getZKHelixManager(getHelixClusterName(),
        getClass().getSimpleName() + "-completion-locator", InstanceType.SPECTATOR, getZkUrl());
    _locatorHelixManager.connect();
    _locatorSingletonField = ControllerLeaderLocator.class.getDeclaredField("_instance");
    _locatorSingletonField.setAccessible(true);
    _previousLocator = (ControllerLeaderLocator) _locatorSingletonField.get(null);
    _locatorSingletonField.set(null, null);
    _locatorReplaced = true;
    ControllerLeaderLocator.create(_locatorHelixManager);
  }

  @DataProvider
  public Object[] completionModes() {
    return new Object[]{false, true};
  }

  @Test(dataProvider = "completionModes")
  public void testSingletonConsumerRollsAndFansOut(boolean pauseless)
      throws Exception {
    String rawTable = pauseless ? "replicatePauseless" : "replicateBlocking";
    String table = addReplicateTable(rawTable, pauseless);
    URI artifact = null;
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      IdealState initial = _helixResourceManager.getTableIdealState(table);
      assertEquals(initial.getPartitionSet().size(), 1);
      String segment = initial.getPartitionSet().iterator().next();
      String owner = awaitConsumer(table, segment);
      SegmentZKMetadata initialMetadata = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(initialMetadata.getStatus(), IN_PROGRESS);
      assertTrue(initialMetadata.isReplicateMode());
      assertEquals(initialMetadata.getNumReplicas(), 3);
      assertEquals(initialMetadata.getStartOffset(), "0");
      produceRows(0, ROWS_PER_PHASE);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      if (!pauseless) {
        verifyHandoff(table, rawTable, segment, owner, initialMetadata);
      }

      getOrCreateAdminClient().getTableClient().forceCommit(table);
      TestUtils.waitForCondition(() -> {
        SegmentZKMetadata metadata = _helixResourceManager.getSegmentZKMetadata(table, segment);
        return metadata != null && metadata.getStatus() == DONE;
      }, 100L, WAIT_MS, "The original segment did not commit", Duration.ofSeconds(10));
      SegmentZKMetadata completed = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(completed.getEndOffset(), Integer.toString(ROWS_PER_PHASE));
      assertNotNull(completed.getDownloadUrl());
      assertTrue(SegmentArtifactUtils.getReferencedFileName(completed).startsWith(segment + ".commit."));
      artifact = SegmentArtifactUtils.getOwnedArtifactUri(_controllerConfig.getDataDir(), rawTable, completed,
          _controllerConfig.generateVipUrl());
      assertNotNull(artifact);
      assertTrue(Files.isRegularFile(Path.of(artifact)), "The canonical file is missing");

      TestUtils.waitForCondition(() -> hasOnlineReplicas(table, segment, 3), 100L, WAIT_MS,
          "The completed range did not load on all three Servers", Duration.ofSeconds(10));
      IdealState rolled = _helixResourceManager.getTableIdealState(table);
      assertEquals(rolled.getPartitionSet().size(), 2);
      String successor = rolled.getPartitionSet().stream().filter(name -> !name.equals(segment)).findFirst()
          .orElseThrow();
      assertEquals(new LLCSegmentName(successor).getSequenceNumber(), 1);
      awaitConsumer(table, successor);
      SegmentZKMetadata successorMetadata = _helixResourceManager.getSegmentZKMetadata(table, successor);
      assertTrue(successorMetadata.isReplicateMode());
      assertEquals(successorMetadata.getStartOffset(), completed.getEndOffset());

      produceRows(ROWS_PER_PHASE, ROWS_PER_PHASE * 2);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, false);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, true);
      assertEquals(_helixResourceManager.getSegmentZKMetadata(table, segment).getDownloadUrl(),
          completed.getDownloadUrl());
      TestUtils.waitForCondition(
          () -> !_helixResourceManager.getSegmentZKMetadata(table, segment).isReplicateFanoutPending(), 100L,
          WAIT_MS, "Fanout was not retired after the replicas loaded", Duration.ofSeconds(10));
    } finally {
      setUseMultiStageQueryEngine(false);
      dropRealtimeTable(rawTable);
    }
    assertFalse(Files.exists(Path.of(artifact)), "Dropping the table left the canonical artifact in the live store");
  }

  @DataProvider
  public Object[][] healthyCommitRetentionCases() {
    return new Object[][]{{false, false}, {true, false}, {true, true}};
  }

  @Test(dataProvider = "healthyCommitRetentionCases")
  public void testHealthyCommitAfterKafkaPrefixTrim(boolean pauseless, boolean trimAfterFreeze)
      throws Exception {
    String rawTable = "replicateTrim" + (pauseless ? "Pauseless" : "Blocking") + (trimAfterFreeze ? "AfterFreeze" : "");
    String table = addReplicateTable(rawTable, pauseless);
    try {
      String segment = segmentAtSequence(table, 0);
      String owner = awaitConsumer(table, segment);
      SegmentZKMetadata initial = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(initial.getStartOffset(), "0");
      produceRows(0, ROWS_PER_PHASE);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      BaseServerStarter ownerServer = _serverStarters.stream().filter(s -> s.getInstanceId().equals(owner))
          .findFirst().orElseThrow();
      RealtimeTableDataManager ownerTableManager = (RealtimeTableDataManager) ownerServer.getServerInstance()
          .getInstanceDataManager().getTableDataManager(table);
      TestUtils.waitForCondition(() -> consumerAtOffset(ownerTableManager, segment, ROWS_PER_PHASE), 100L, WAIT_MS,
          "The healthy owner did not consume the full range", Duration.ofSeconds(10));

      if (trimAfterFreeze) {
        // Hold the original owner after it freezes the range but before it builds the artifact.
        Semaphore buildSemaphore = ownerTableManager.getSegmentBuildSemaphore();
        assertNotNull(buildSemaphore);
        int permits = buildSemaphore.availablePermits();
        assertTrue(permits > 0 && buildSemaphore.tryAcquire(permits, 5, TimeUnit.SECONDS));
        try {
          getOrCreateAdminClient().getTableClient().forceCommit(table);
          TestUtils.waitForCondition(
              () -> _helixResourceManager.getSegmentZKMetadata(table, segment).getStatus() == COMMITTING, 100L,
              WAIT_MS, "Pauseless did not freeze the original range", Duration.ofSeconds(10));
          trimKafkaPrefix(ROWS_PER_PHASE / 2);
        } finally {
          buildSemaphore.release(permits);
        }
      } else {
        trimKafkaPrefix(ROWS_PER_PHASE / 2);
        getOrCreateAdminClient().getTableClient().forceCommit(table);
      }

      TestUtils.waitForCondition(() -> _helixResourceManager.getSegmentZKMetadata(table, segment).getStatus() == DONE,
          100L, WAIT_MS, "The healthy owner did not commit after Kafka trimmed the prefix", Duration.ofSeconds(10));
      SegmentZKMetadata completed = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(completed.getReplicateSealedOwner(), owner);
      assertEquals(completed.getStartOffset(), initial.getStartOffset());
      assertEquals(completed.getEndOffset(), Integer.toString(ROWS_PER_PHASE));
      assertEquals(completed.getTotalDocs(), (long) ROWS_PER_PHASE);
      String artifactName = SegmentArtifactUtils.getReferencedFileName(completed);
      assertNotNull(artifactName);
      assertTrue(artifactName.startsWith(segment + ".commit."));
      URI artifact = SegmentArtifactUtils.getOwnedArtifactUri(_controllerConfig.getDataDir(), rawTable, completed,
          _controllerConfig.generateVipUrl());
      assertNotNull(artifact);
      assertTrue(Files.isRegularFile(Path.of(artifact)));
      TestUtils.waitForCondition(() -> hasOnlineReplicas(table, segment, 3), 100L, WAIT_MS,
          "The committed range did not load on all three Servers", Duration.ofSeconds(10));
      String successor = segmentAtSequence(table, 1);
      awaitConsumer(table, successor);
      assertEquals(_helixResourceManager.getSegmentZKMetadata(table, successor).getStartOffset(),
          completed.getEndOffset());
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);
    } finally {
      dropRealtimeTable(rawTable);
    }
  }

  private void trimKafkaPrefix(long earliestOffset)
      throws Exception {
    TopicPartition partition = new TopicPartition(_topic, 0);
    try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
        getKafkaBrokerList()))) {
      admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(earliestOffset))).all()
          .get(10, TimeUnit.SECONDS);
      assertEquals(admin.listOffsets(Map.of(partition, OffsetSpec.earliest())).partitionResult(partition)
          .get(10, TimeUnit.SECONDS).offset(), earliestOffset);
    }
  }

  @Test
  public void testParticipationChangesOnlyAtSegmentBoundary()
      throws Exception {
    String rawTable = "replicateModeToggle";
    String table = addReplicateTable(rawTable, false, false);
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      String nativeSegment = segmentAtSequence(table, 0);
      assertFalse(_helixResourceManager.getSegmentZKMetadata(table, nativeSegment).isReplicateMode());
      assertEquals(_helixResourceManager.getTableIdealState(table).getInstanceStateMap(nativeSegment).size(), 3);
      produceRows(0, ROWS_PER_PHASE);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      updateTableConfig(createReplicateTable(rawTable, false, true));
      assertFalse(_helixResourceManager.getSegmentZKMetadata(table, nativeSegment).isReplicateMode());
      getOrCreateAdminClient().getTableClient().forceCommit(table);
      String replicateSegment = segmentAtSequence(table, 1);
      awaitConsumer(table, replicateSegment);
      assertTrue(_helixResourceManager.getSegmentZKMetadata(table, replicateSegment).isReplicateMode());

      updateTableConfig(createReplicateTable(rawTable, false, false));
      assertTrue(_helixResourceManager.getSegmentZKMetadata(table, replicateSegment).isReplicateMode());
      produceRows(ROWS_PER_PHASE, ROWS_PER_PHASE * 2);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, false);
      getOrCreateAdminClient().getTableClient().forceCommit(table);
      String nativeSuccessor = segmentAtSequence(table, 2);
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      assertFalse(_helixResourceManager.getSegmentZKMetadata(table, nativeSuccessor).isReplicateMode());
      assertEquals(_helixResourceManager.getTableIdealState(table).getInstanceStateMap(nativeSuccessor).size(), 3);
      assertEquals(_helixResourceManager.getSegmentZKMetadata(table, nativeSuccessor).getStartOffset(),
          _helixResourceManager.getSegmentZKMetadata(table, replicateSegment).getEndOffset());
      TestUtils.waitForCondition(() -> hasOnlineReplicas(table, replicateSegment, 3), 100L, WAIT_MS,
          "Disabling replicate mode stranded pending fanout", Duration.ofSeconds(10));
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, true);
    } finally {
      setUseMultiStageQueryEngine(false);
      dropRealtimeTable(rawTable);
    }
  }

  private String segmentAtSequence(String table, int sequence) {
    AtomicReference<String> name = new AtomicReference<>();
    TestUtils.waitForCondition(() -> _helixResourceManager.getTableIdealState(table).getPartitionSet().stream()
        .filter(segment -> new LLCSegmentName(segment).getSequenceNumber() == sequence).findFirst()
        .map(segment -> {
          name.set(segment);
          return true;
        }).orElse(false), 100L, WAIT_MS, "Missing segment at sequence " + sequence, Duration.ofSeconds(10));
    return name.get();
  }

  @Test
  public void testKafkaPartitionsHaveBalancedLeadersAcrossRollover()
      throws Exception {
    String rawTable = "replicateBalancedPartitions";
    String table = addReplicateTable(rawTable, false, true, 3);
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      IdealState initial = _helixResourceManager.getTableIdealState(table);
      assertEquals(initial.getPartitionSet().size(), 3);
      Map<Integer, String> initialOwners = new LinkedHashMap<>();
      for (String segment : initial.getPartitionSet()) {
        int partition = new LLCSegmentName(segment).getPartitionGroupId();
        String owner = awaitConsumer(table, segment);
        initialOwners.put(partition, owner);
        List<String> candidates = ReplicateModeAssignmentUtils.getReplicas(initial, partition);
        assertEquals(new HashSet<>(candidates).size(), 3);
        assertTrue(candidates.contains(owner));
        produceRows(partition, partition * ROWS_PER_PHASE, (partition + 1) * ROWS_PER_PHASE);
      }
      assertEquals(new HashSet<>(initialOwners.values()).size(), 3,
          "Three Kafka partitions should have one leader on each Server");
      awaitExactRows(rawTable, ROWS_PER_PHASE * 3, false);
      getOrCreateAdminClient().getTableClient().forceCommit(table);
      for (String segment : initial.getPartitionSet()) {
        TestUtils.waitForCondition(() -> hasOnlineReplicas(table, segment, 3), 100L, WAIT_MS,
            "A completed partition did not fan out to all replicas", Duration.ofSeconds(10));
      }
      TestUtils.waitForCondition(() -> _helixResourceManager.getTableIdealState(table).getPartitionSet().size() == 6,
          100L, WAIT_MS, "Each Kafka partition must have a successor", Duration.ofSeconds(10));
      IdealState rolled = _helixResourceManager.getTableIdealState(table);
      for (String segment : rolled.getPartitionSet()) {
        LLCSegmentName name = new LLCSegmentName(segment);
        if (name.getSequenceNumber() == 1) {
          int partition = name.getPartitionGroupId();
          assertEquals(awaitConsumer(table, segment), initialOwners.get(partition));
          int start = (3 + partition) * ROWS_PER_PHASE;
          produceRows(partition, start, start + ROWS_PER_PHASE);
        }
      }
      awaitExactRows(rawTable, ROWS_PER_PHASE * 6, false);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 6, true);
    } finally {
      setUseMultiStageQueryEngine(false);
      dropRealtimeTable(rawTable);
    }
  }

  @Test
  public void testFailedServersPartitionsAreBalancedAcrossRemainingServers()
      throws Exception {
    String rawTable = "replicateBalancedFailover";
    String table = addReplicateTable(rawTable, false, true, 6);
    Map<String, PinotConfiguration> stopped = new LinkedHashMap<>();
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      IdealState initial = _helixResourceManager.getTableIdealState(table);
      assertEquals(initial.getPartitionSet().size(), 6);
      for (String segment : initial.getPartitionSet()) {
        awaitConsumer(table, segment);
        int partition = new LLCSegmentName(segment).getPartitionGroupId();
        produceRows(partition, partition * ROWS_PER_PHASE, (partition + 1) * ROWS_PER_PHASE);
      }
      Map<String, Integer> initialCounts = consumingOwnerCounts(table);
      assertEquals(initialCounts.size(), 3);
      assertTrue(initialCounts.values().stream().allMatch(count -> count == 2));
      awaitExactRows(rawTable, ROWS_PER_PHASE * 6, false);
      String failedOwner = initialCounts.keySet().iterator().next();
      stopTestServer(failedOwner, stopped);

      TestUtils.waitForCondition(() -> {
        Map<String, Integer> counts = consumingOwnerCounts(table);
        return counts.size() == 2 && !counts.containsKey(failedOwner)
            && counts.values().stream().allMatch(count -> count == 3);
      }, 100L, WAIT_MS, "The two displaced partitions did not split across the remaining Servers",
          Duration.ofSeconds(10));
      IdealState reassigned = _helixResourceManager.getTableIdealState(table);
      for (String segment : reassigned.getPartitionSet()) {
        awaitConsumer(table, segment);
        int partition = new LLCSegmentName(segment).getPartitionGroupId();
        assertEquals(new HashSet<>(ReplicateModeAssignmentUtils.getReplicas(reassigned, partition)),
            new HashSet<>(ReplicateModeAssignmentUtils.getReplicas(initial, partition)));
        assertTrue(ReplicateModeAssignmentUtils.getReplicas(reassigned, partition).contains(failedOwner));
      }
      awaitExactRows(rawTable, ROWS_PER_PHASE * 6, false);
      for (int partition = 0; partition < 6; partition++) {
        int start = (6 + partition) * ROWS_PER_PHASE;
        produceRows(partition, start, start + ROWS_PER_PHASE);
      }
      awaitExactRows(rawTable, ROWS_PER_PHASE * 12, false);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 12, true);

      restartTestServer(failedOwner, stopped);
      TestUtils.waitForCondition(() -> _helixResourceManager.getOnlineInstanceList().contains(failedOwner),
          100L, WAIT_MS, "The failed Server did not rejoin", Duration.ofSeconds(10));
      _helixResourceManager.getRealtimeSegmentManager().reconcileReplicateSegments(table);
      assertEquals(_helixResourceManager.getTableIdealState(table).getRecord().getMapFields(),
          reassigned.getRecord().getMapFields(), "A recovered Server must not automatically reclaim leadership");
      awaitExactRows(rawTable, ROWS_PER_PHASE * 12, false);
    } finally {
      setUseMultiStageQueryEngine(false);
      try {
        for (String instance : new ArrayList<>(stopped.keySet())) {
          restartTestServer(instance, stopped);
        }
      } finally {
        dropRealtimeTable(rawTable);
      }
    }
  }

  private Map<String, Integer> consumingOwnerCounts(String table) {
    Map<String, Integer> counts = new LinkedHashMap<>();
    _helixResourceManager.getTableIdealState(table).getRecord().getMapFields().values().forEach(states -> {
      if (states.size() == 1 && states.containsValue(CONSUMING)) {
        counts.merge(states.keySet().iterator().next(), 1, Integer::sum);
      }
    });
    return counts;
  }

  @Test
  public void testRepeatedHandoffReusesRecoveredOwnerAfterControllerRestart()
      throws Exception {
    String rawTable = "replicateRepeatedHandoff";
    String table = addReplicateTable(rawTable, false);
    Map<String, PinotConfiguration> stopped = new LinkedHashMap<>();
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      String segment = segmentAtSequence(table, 0);
      String firstOwner = awaitConsumer(table, segment);
      SegmentZKMetadata original = _helixResourceManager.getSegmentZKMetadata(table, segment);
      Set<String> candidates = new HashSet<>(ReplicateModeAssignmentUtils.getReplicas(
          _helixResourceManager.getTableIdealState(table), 0));
      assertEquals(candidates.size(), 3);
      produceRows(0, ROWS_PER_PHASE);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      stopTestServer(firstOwner, stopped);
      String secondOwner = awaitReplacement(table, segment, firstOwner);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);
      stopTestServer(secondOwner, stopped);
      String thirdOwner = awaitReplacement(table, segment, secondOwner);
      assertFalse(thirdOwner.equals(firstOwner));
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      restartTestServer(firstOwner, stopped);
      TestUtils.waitForCondition(() -> _helixResourceManager.getOnlineInstanceList().contains(firstOwner),
          100L, WAIT_MS, "The original Server did not rejoin", Duration.ofSeconds(10));
      stopTestServer(thirdOwner, stopped);
      assertEquals(awaitReplacement(table, segment, thirdOwner), firstOwner,
          "A recovered candidate must remain eligible for the same segment");
      SegmentZKMetadata reassigned = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(reassigned.getStartOffset(), original.getStartOffset());
      assertEquals(reassigned.getReplicateIncarnation(), original.getReplicateIncarnation());
      assertEquals(reassigned.getReplicateOwnerGeneration(), original.getReplicateOwnerGeneration() + 3);
      assertEquals(new HashSet<>(ReplicateModeAssignmentUtils.getReplicas(
          _helixResourceManager.getTableIdealState(table), 0)), candidates);

      // Replay an unfinished installation after Controller restart. An already-installed generation is idempotent.
      HelixHelper.updateIdealState(_helixManager, table, state -> {
        List<String> pending = state.getRecord().getListField("replicatePendingSegments");
        Set<String> work = pending != null ? new TreeSet<>(pending) : new TreeSet<>();
        work.add(segment);
        state.getRecord().setListField("replicatePendingSegments", new ArrayList<>(work));
        return state;
      });
      restartController();
      TestUtils.waitForCondition(() -> {
        List<String> pending = _helixResourceManager.getTableIdealState(table).getRecord()
            .getListField("replicatePendingSegments");
        return pending == null || !pending.contains(segment);
      }, 100L, WAIT_MS, "Controller restart stranded the durable handoff", Duration.ofSeconds(10));
      assertEquals(awaitConsumer(table, segment), firstOwner);
      assertEquals(_helixResourceManager.getSegmentZKMetadata(table, segment).getReplicateFence(),
          reassigned.getReplicateFence());
      assertEquals(_helixResourceManager.getTableIdealState(table).getPartitionSet().size(), 1);
      produceRows(ROWS_PER_PHASE, ROWS_PER_PHASE * 2);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, false);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, true);
    } finally {
      setUseMultiStageQueryEngine(false);
      try {
        for (String instance : new ArrayList<>(stopped.keySet())) {
          restartTestServer(instance, stopped);
        }
      } finally {
        dropRealtimeTable(rawTable);
      }
    }
  }

  private void stopTestServer(String instance, Map<String, PinotConfiguration> stopped) {
    BaseServerStarter server = _serverStarters.stream().filter(s -> s.getInstanceId().equals(instance))
        .findFirst().orElseThrow();
    stopped.put(instance, server.getConfig());
    server.stop();
    _serverStarters.remove(server);
  }

  private void restartTestServer(String instance, Map<String, PinotConfiguration> stopped)
      throws Exception {
    _serverStarters.add(startOneServer(stopped.get(instance)));
    stopped.remove(instance);
  }

  private String awaitReplacement(String table, String segment, String oldOwner) {
    TestUtils.waitForCondition(() -> {
      Map<String, String> states = _helixResourceManager.getTableIdealState(table).getInstanceStateMap(segment);
      return states != null && states.size() == 1 && states.containsValue(CONSUMING) && !states.containsKey(oldOwner);
    }, 100L, WAIT_MS, "The stopped owner was not replaced", Duration.ofSeconds(10));
    return awaitConsumer(table, segment);
  }

  @Test
  public void testPauselessFrozenRangeRecoversWithoutReplacingSuccessor()
      throws Exception {
    String rawTable = "replicateFrozenRange";
    String table = addReplicateTable(rawTable, true);
    String timeoutConfig = PinotLLCRealtimeSegmentManager.MAX_SEGMENT_COMPLETION_TIME_MILLIS_KEY;
    PinotLLCRealtimeSegmentManager segmentManager = _helixResourceManager.getRealtimeSegmentManager();
    long originalTimeoutMs = segmentManager.getMaxSegmentCompletionTimeMillis();
    BaseServerStarter stoppedServer = null;
    Semaphore buildSemaphore = null;
    int heldPermits = 0;
    try {
      waitForAllRealtimePartitionsConsuming(table, WAIT_MS);
      String segment = _helixResourceManager.getTableIdealState(table).getPartitionSet().iterator().next();
      String owner = awaitConsumer(table, segment);
      produceRows(0, ROWS_PER_PHASE);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);

      BaseServerStarter ownerServer = _serverStarters.stream().filter(s -> s.getInstanceId().equals(owner))
          .findFirst().orElseThrow();
      RealtimeTableDataManager ownerTableManager = (RealtimeTableDataManager) ownerServer.getServerInstance()
          .getInstanceDataManager().getTableDataManager(table);
      buildSemaphore = ownerTableManager.getSegmentBuildSemaphore();
      assertNotNull(buildSemaphore);
      int buildPermits = buildSemaphore.availablePermits();
      assertTrue(buildPermits > 0 && buildSemaphore.tryAcquire(buildPermits, 5, TimeUnit.SECONDS));
      heldPermits = buildPermits;
      getOrCreateAdminClient().getTableClient().forceCommit(table);
      TestUtils.waitForCondition(() -> {
        SegmentZKMetadata metadata = _helixResourceManager.getSegmentZKMetadata(table, segment);
        return metadata.getStatus() == COMMITTING
            && _helixResourceManager.getTableIdealState(table).getPartitionSet().size() == 2;
      }, 100L, WAIT_MS, "Pauseless did not freeze the old range and publish its successor", Duration.ofSeconds(10));
      SegmentZKMetadata frozen = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(frozen.getStartOffset(), "0");
      assertEquals(frozen.getEndOffset(), Integer.toString(ROWS_PER_PHASE));
      String successor = _helixResourceManager.getTableIdealState(table).getPartitionSet().stream()
          .filter(name -> !name.equals(segment)).findFirst().orElseThrow();
      assertEquals(awaitConsumer(table, successor), owner);
      produceRows(ROWS_PER_PHASE, ROWS_PER_PHASE * 2);
      TestUtils.waitForCondition(() -> consumerAtOffset(ownerTableManager, successor, ROWS_PER_PHASE * 2),
          100L, WAIT_MS, "The successor did not consume while the prior build was blocked", Duration.ofSeconds(10));

      // Interrupt the old build while its semaphore is still held, so the original owner cannot publish it.
      SegmentDataManager blocked = ownerTableManager.acquireSegment(segment);
      assertTrue(blocked instanceof RealtimeSegmentDataManager);
      try {
        ((RealtimeSegmentDataManager) blocked).stop();
      } finally {
        ownerTableManager.releaseSegment(blocked);
      }
      ownerServer.stop();
      _serverStarters.remove(ownerServer);
      stoppedServer = ownerServer;
      buildSemaphore.release(heldPermits);
      heldPermits = 0;

      updateClusterConfig(Map.of(timeoutConfig, "10000"));
      TestUtils.waitForCondition(() -> segmentManager.getMaxSegmentCompletionTimeMillis() == 10_000L, 100L,
          WAIT_MS, "The shorter test completion timeout was not applied", Duration.ofSeconds(10));
      TestUtils.waitForCondition(() -> {
        SegmentZKMetadata metadata = _helixResourceManager.getSegmentZKMetadata(table, segment);
        return metadata.getStatus() == DONE;
      }, 100L, WAIT_MS, "The frozen range was not recovered", Duration.ofSeconds(10));
      SegmentZKMetadata recovered = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(recovered.getStartOffset(), frozen.getStartOffset());
      assertEquals(recovered.getEndOffset(), frozen.getEndOffset());
      assertTrue(SegmentArtifactUtils.getReferencedFileName(recovered).startsWith(segment + ".recovery."));
      assertFalse(awaitConsumer(table, successor).equals(owner));
      assertEquals(_helixResourceManager.getSegmentZKMetadata(table, successor).getStartOffset(),
          frozen.getEndOffset());
      assertEquals(_helixResourceManager.getTableIdealState(table).getPartitionSet().size(), 2);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, false);
      awaitExactRows(rawTable, ROWS_PER_PHASE * 2, true);
    } finally {
      if (heldPermits > 0) {
        buildSemaphore.release(heldPermits);
      }
      setUseMultiStageQueryEngine(false);
      try {
        dropRealtimeTable(rawTable);
      } finally {
        updateClusterConfig(Map.of(timeoutConfig, Long.toString(originalTimeoutMs)));
        TestUtils.waitForCondition(() -> segmentManager.getMaxSegmentCompletionTimeMillis() == originalTimeoutMs,
            100L, WAIT_MS, "The original completion timeout was not restored", Duration.ofSeconds(10));
        if (stoppedServer != null) {
          _serverStarters.add(startOneServer(stoppedServer.getConfig()));
        }
      }
    }
  }

  private static boolean consumerAtOffset(RealtimeTableDataManager tableManager, String segment, int expectedOffset) {
    SegmentDataManager manager = tableManager.acquireSegment(segment);
    if (manager == null) {
      return false;
    }
    try {
      return manager instanceof RealtimeSegmentDataManager consumer
          && consumer.getCurrentOffset().toString().equals(Integer.toString(expectedOffset));
    } finally {
      tableManager.releaseSegment(manager);
    }
  }

  private void verifyHandoff(String table, String rawTable, String segment, String oldOwner,
      SegmentZKMetadata initialMetadata)
      throws Exception {
    BaseServerStarter stoppedServer = _serverStarters.stream().filter(s -> s.getInstanceId().equals(oldOwner))
        .findFirst().orElseThrow();
    stoppedServer.stop();
    _serverStarters.remove(stoppedServer);
    try {
      TestUtils.waitForCondition(() -> {
        Map<String, String> assignment = _helixResourceManager.getTableIdealState(table).getInstanceStateMap(segment);
        return assignment != null && assignment.size() == 1 && assignment.containsValue(CONSUMING)
            && !assignment.containsKey(oldOwner);
      }, 100L, WAIT_MS, "A follower did not take over the same segment", Duration.ofSeconds(10));
      String newOwner = awaitConsumer(table, segment);
      SegmentZKMetadata reassigned = _helixResourceManager.getSegmentZKMetadata(table, segment);
      assertEquals(reassigned.getStatus(), IN_PROGRESS);
      assertEquals(reassigned.getStartOffset(), initialMetadata.getStartOffset());
      assertTrue(reassigned.getReplicateOwnerGeneration() > initialMetadata.getReplicateOwnerGeneration());
      assertEquals(_helixResourceManager.getTableIdealState(table).getPartitionSet().size(), 1);
      awaitExactRows(rawTable, ROWS_PER_PHASE, false);
      assertFalse(newOwner.equals(oldOwner));
    } finally {
      _serverStarters.add(startOneServer(stoppedServer.getConfig()));
    }
  }

  private String awaitConsumer(String table, String segment) {
    TestUtils.waitForCondition(() -> {
      IdealState state = _helixResourceManager.getTableIdealState(table);
      ExternalView view = _helixResourceManager.getTableExternalView(table);
      Map<String, String> desired = state.getInstanceStateMap(segment);
      return desired != null && desired.size() == 1 && desired.containsValue(CONSUMING) && view != null
          && desired.equals(view.getStateMap(segment));
    }, 100L, WAIT_MS, "Expected an assigned and observed singleton consumer for " + segment, Duration.ofSeconds(10));
    return _helixResourceManager.getTableIdealState(table).getInstanceStateMap(segment).keySet().iterator().next();
  }

  private boolean hasOnlineReplicas(String table, String segment, int count) {
    IdealState state = _helixResourceManager.getTableIdealState(table);
    ExternalView view = _helixResourceManager.getTableExternalView(table);
    Map<String, String> desired = state.getInstanceStateMap(segment);
    return desired != null && desired.size() == count && desired.values().stream().allMatch(ONLINE::equals)
        && view != null && desired.equals(view.getStateMap(segment));
  }

  private String addReplicateTable(String rawTable, boolean pauseless)
      throws Exception {
    return addReplicateTable(rawTable, pauseless, true);
  }

  private String addReplicateTable(String rawTable, boolean pauseless, boolean replicate)
      throws Exception {
    return addReplicateTable(rawTable, pauseless, replicate, 1);
  }

  private String addReplicateTable(String rawTable, boolean pauseless, boolean replicate, int partitions)
      throws Exception {
    _topic = rawTable;
    _topicPartitions = partitions;
    createKafkaTopic(_topic, partitions);
    addSchema(new Schema.SchemaBuilder().setSchemaName(rawTable).addSingleValueDimension("id", DataType.INT)
        .addDateTime("ts", DataType.LONG, "1:MILLISECONDS:EPOCH", "1:MILLISECONDS").build());
    addTableConfig(createReplicateTable(rawTable, pauseless, replicate));
    return TableNameBuilder.REALTIME.tableNameWithType(rawTable);
  }

  private TableConfig createReplicateTable(String rawTable, boolean pauseless, boolean replicate) {
    Map<String, String> stream = getStreamConfigMap();
    stream.put(StreamConfigProperties.constructStreamProperty("kafka", StreamConfigProperties.STREAM_DECODER_CLASS),
        JSONMessageDecoder.class.getName());
    stream.put(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_ROWS, "10000");
    stream.put(StreamConfigProperties.SEGMENT_FLUSH_THRESHOLD_TIME, "1h");
    StreamIngestionConfig streamIngestion = new StreamIngestionConfig(List.of(stream));
    streamIngestion.setReplicateMode(replicate);
    streamIngestion.setPauselessConsumptionEnabled(pauseless);
    IngestionConfig ingestion = new IngestionConfig();
    ingestion.setStreamIngestionConfig(streamIngestion);
    TableConfig config = new TableConfigBuilder(TableType.REALTIME).setTableName(rawTable).setTimeColumnName("ts")
        .setNumReplicas(3).setBrokerTenant(getBrokerTenant()).setServerTenant(getServerTenant())
        .setIngestionConfig(ingestion).build();
    if (pauseless) {
      config.getValidationConfig().setPeerSegmentDownloadScheme(CommonConstants.HTTP_PROTOCOL);
    }
    return config;
  }

  private void produceRows(int start, int end)
      throws Exception {
    produceRows(0, start, end);
  }

  private void produceRows(int partition, int start, int end)
      throws Exception {
    Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, getKafkaBrokerList());
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(properties)) {
      for (int id = start; id < end; id++) {
        byte[] row = JsonUtils.objectToBytes(Map.of("id", id, "ts", System.currentTimeMillis()));
        producer.send(new ProducerRecord<>(_topic, partition, null, row)).get(10, TimeUnit.SECONDS);
      }
    }
  }

  private void awaitExactRows(String rawTable, int count, boolean multiStage) {
    setUseMultiStageQueryEngine(multiStage);
    TestUtils.waitForCondition(() -> {
      JsonNode response = postQuery("SELECT COUNT(*), DISTINCTCOUNT(id), SUM(id) FROM " + rawTable);
      JsonNode row = response.path("resultTable").path("rows").path(0);
      return response.path("exceptions").isEmpty() && !response.path("partialResult").asBoolean(true)
          && row.path(0).asLong(-1) == count && row.path(1).asLong(-1) == count
          && row.path(2).asLong(-1) == (long) count * (count - 1) / 2;
    }, 100L, WAIT_MS, "Expected exactly " + count + " unique rows in " + rawTable, Duration.ofSeconds(10));
  }

  @AfterClass(alwaysRun = true)
  public void tearDown()
      throws Exception {
    try {
      stopServer();
      stopBroker();
      stopController();
      stopKafka();
    } finally {
      try {
        if (_locatorReplaced) {
          _locatorSingletonField.set(null, _previousLocator);
        }
      } finally {
        if (_locatorHelixManager != null) {
          _locatorHelixManager.disconnect();
        }
        stopZk();
        FileUtils.deleteDirectory(_tempDir);
      }
    }
  }
}
