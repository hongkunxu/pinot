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
package org.apache.pinot.controller.helix.core.realtime;

import com.google.common.collect.ImmutableBiMap;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.helix.HelixAdmin;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.assignment.InstancePartitions;
import org.apache.pinot.common.assignment.ReplicateModeAssignmentUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignment;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignmentFactory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.apache.zookeeper.data.Stat;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.CONSUMING;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ERROR;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Exercises durable installation retries and concurrent ownership changes through the periodic reconciliation path.
/// Each test owns detached metadata snapshots; no cluster or Server endpoint is started.
public class ReplicateModeReconciliationTest {
  private static final String TABLE = "reconcile_REALTIME";
  private static final String SEGMENT = new LLCSegmentName("reconcile", 0, 0, 1_000L).getSegmentName();
  private static final String OWNER = "Server_owner_8098";
  private static final String FOLLOWER = "Server_follower_8098";
  private static final String ENDPOINT = "http://localhost:8097";
  private static final String PENDING = "replicatePendingSegments";
  private static final int METADATA_VERSION = 7;
  private static final int IDEAL_STATE_VERSION = 9;

  private PinotHelixResourceManager _resourceManager;
  private HelixAdmin _helixAdmin;
  private HelixManager _helixManager;
  private SegmentAssignment _assignment;
  private TableConfig _tableConfig;
  private AtomicReference<IdealState> _idealState;
  private AtomicReference<SegmentZKMetadata> _metadata;
  private List<PinotLLCRealtimeSegmentManager> _managers;
  private MockedStatic<SegmentAssignmentFactory> _assignmentFactory;
  private MockedStatic<HelixHelper> _helixHelper;

  @BeforeMethod
  public void setUp()
      throws Exception {
    _resourceManager = mock(PinotHelixResourceManager.class);
    _helixAdmin = mock(HelixAdmin.class);
    when(_resourceManager.getHelixAdmin()).thenReturn(_helixAdmin);
    _helixManager = mock(HelixManager.class);
    when(_resourceManager.getHelixZkManager()).thenReturn(_helixManager);
    when(_resourceManager.getHelixClusterName()).thenReturn("reconcileCluster");
    _tableConfig = new TableConfigBuilder(TableType.REALTIME).setTableName("reconcile").setNumReplicas(2).build();
    StreamIngestionConfig streamIngestion = new StreamIngestionConfig(List.of());
    streamIngestion.setReplicateMode(true);
    IngestionConfig ingestion = new IngestionConfig();
    ingestion.setStreamIngestionConfig(streamIngestion);
    _tableConfig.setIngestionConfig(ingestion);
    IdealState initial = new IdealState(TABLE);
    initial.enable(true);
    initial.getRecord().setBooleanField(Realtime.REPLICATE_MODE_ROUTING, true);
    initial.setInstanceStateMap(SEGMENT, Map.of(OWNER, CONSUMING));
    initial.getRecord().setListField(PENDING, List.of(SEGMENT));
    ReplicateModeAssignmentUtils.setReplicas(initial, 0, List.of(OWNER, FOLLOWER));
    _idealState = new AtomicReference<>(initial);
    SegmentZKMetadata metadata = new SegmentZKMetadata(SEGMENT);
    metadata.setReplicateMode(true);
    metadata.setReplicateIncarnation("incarnation");
    metadata.setReplicateOwnerGeneration(2);
    metadata.setStatus(Status.IN_PROGRESS);
    metadata.setStartOffset("100");
    _metadata = new AtomicReference<>(metadata);
    _managers = new ArrayList<>();
    when(_resourceManager.getSegmentZKMetadata(TABLE, SEGMENT)).thenAnswer(invocation -> metadataSnapshot());
    when(_resourceManager.readRealtimeIdealState(eq(TABLE), any(Stat.class))).thenAnswer(invocation -> {
      invocation.<Stat>getArgument(1).setVersion(IDEAL_STATE_VERSION);
      return idealStateSnapshot();
    });
    when(_resourceManager.getDataInstanceAdminEndpoints(anySet())).thenReturn(ImmutableBiMap.of(OWNER, ENDPOINT));
    ExternalView externalView = new ExternalView(TABLE);
    externalView.getRecord().setMapField(SEGMENT, Map.of(OWNER, CONSUMING));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(externalView);
    when(_resourceManager.updateRealtimeIdealStateIfSegmentUnchanged(eq(TABLE), any(), eq(METADATA_VERSION),
        any(), eq(IDEAL_STATE_VERSION))).thenAnswer(invocation -> {
          _idealState.set(new IdealState(new ZNRecord(invocation.<IdealState>getArgument(3).getRecord())));
          return true;
        });
    when(_resourceManager.updateRealtimeSegmentAndIdealState(eq(TABLE), any(), eq(METADATA_VERSION), any(),
        eq(IDEAL_STATE_VERSION), isNull())).thenAnswer(invocation -> {
          _metadata.set(new SegmentZKMetadata(new ZNRecord(invocation.<SegmentZKMetadata>getArgument(1).toZNRecord())));
          _idealState.set(new IdealState(new ZNRecord(invocation.<IdealState>getArgument(3).getRecord())));
          return true;
        });

    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    when(_helixManager.getHelixDataAccessor()).thenReturn(accessor);
    PropertyKey.Builder keys = new PropertyKey.Builder("reconcileCluster");
    when(accessor.keyBuilder()).thenReturn(keys);
    when(accessor.getChildNames(keys.liveInstances())).thenReturn(List.of(OWNER, FOLLOWER));
    InstanceConfig owner = new InstanceConfig(OWNER);
    InstanceConfig follower = new InstanceConfig(FOLLOWER);
    _helixHelper = mockStatic(HelixHelper.class);
    _helixHelper.when(() -> HelixHelper.getInstanceConfigs(_helixManager)).thenReturn(List.of(owner, follower));
    _helixHelper.when(() -> HelixHelper.updateIdealState(eq(_helixManager), eq(TABLE), any(), any(), eq(true)))
        .thenAnswer(invocation -> {
          Function<IdealState, IdealState> updater = invocation.getArgument(2);
          IdealState updated = updater.apply(idealStateSnapshot());
          _idealState.set(new IdealState(new ZNRecord(updated.getRecord())));
          return updated;
        });
    _assignment = mock(SegmentAssignment.class);
    when(_assignment.assignSegment(eq(SEGMENT), any(), anyMap())).thenReturn(List.of("Server_nativeFirst_8098"));
    _assignmentFactory = mockStatic(SegmentAssignmentFactory.class);
    _assignmentFactory.when(() -> SegmentAssignmentFactory.getSegmentAssignment(_helixManager, _tableConfig))
        .thenReturn(_assignment);
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown() {
    _managers.forEach(PinotLLCRealtimeSegmentManager::stop);
    _assignmentFactory.close();
    _helixHelper.close();
  }

  @Test
  public void testControllerRestartResumesDurablePendingInstallation()
      throws Exception {
    PinotLLCRealtimeSegmentManager first = newManager();
    doThrow(new IOException("Server unavailable")).when(first)
        .installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");
    first.reconcileReplicateSegments(TABLE);
    assertTrue(isPending());
    first.stop();
    _managers.remove(first);

    PinotLLCRealtimeSegmentManager restarted = newManager();
    restarted.reconcileReplicateSegments(TABLE);

    verify(restarted).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");
    assertFalse(isPending());
    assertEquals(_metadata.get().getReplicateFence(), "incarnation:2");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
  }

  @Test
  public void testPendingOwnerInErrorIsInstalledAndResetBeforeRetiringWork()
      throws Exception {
    ExternalView external = new ExternalView(TABLE);
    external.getRecord().setMapField(SEGMENT, Map.of(OWNER, ERROR));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    verify(manager).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");
    verify(_helixAdmin).resetPartition("reconcileCluster", OWNER, TABLE, List.of(SEGMENT));
    assertTrue(isPending());
    assertEquals(_metadata.get().getReplicateFence(), "incarnation:2");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    verify(_resourceManager, never())
        .updateRealtimeSegmentAndIdealState(any(), any(), anyInt(), any(), anyInt(), any());
    verify(_resourceManager, never())
        .updateRealtimeIdealStateIfSegmentUnchanged(any(), any(), anyInt(), any(), anyInt());

    external.getRecord().setMapField(SEGMENT, Map.of(OWNER, CONSUMING));
    manager.reconcileReplicateSegments(TABLE);

    verify(manager, times(2)).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");
    verify(_helixAdmin).resetPartition("reconcileCluster", OWNER, TABLE, List.of(SEGMENT));
    assertFalse(isPending());
    assertEquals(_metadata.get().getReplicateFence(), "incarnation:2");
  }

  @Test
  public void testMismatchedAcknowledgementKeepsPendingInstallation()
      throws Exception {
    PinotLLCRealtimeSegmentManager manager = newManager();
    doReturn("incarnation:1").when(manager).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");

    manager.reconcileReplicateSegments(TABLE);

    assertTrue(isPending());
    verify(_resourceManager, never())
        .updateRealtimeIdealStateIfSegmentUnchanged(any(), any(), anyInt(), any(), anyInt());
  }

  @DataProvider
  public Object[] concurrentPhases() {
    return new Object[]{Status.IN_PROGRESS, Status.COMMITTING, Status.DONE};
  }

  @Test(dataProvider = "concurrentPhases")
  public void testInstallationDoesNotRetireWorkForANewerGenerationOrPhase(Status status)
      throws Exception {
    PinotLLCRealtimeSegmentManager manager = newManager();
    doAnswer(invocation -> {
      SegmentZKMetadata changed = metadataSnapshot();
      changed.setStatus(status);
      if (status == Status.IN_PROGRESS) {
        changed.setReplicateOwnerGeneration(3);
        _idealState.get().setInstanceStateMap(SEGMENT, Map.of(FOLLOWER, CONSUMING));
      }
      _metadata.set(changed);
      return "incarnation:2";
    }).when(manager).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");

    manager.reconcileReplicateSegments(TABLE);

    assertTrue(isPending());
    verify(_resourceManager, never())
        .updateRealtimeIdealStateIfSegmentUnchanged(any(), any(), anyInt(), any(), anyInt());
  }

  @Test
  public void testChangedAssignmentKeepsPendingInstallation()
      throws Exception {
    PinotLLCRealtimeSegmentManager manager = newManager();
    doAnswer(invocation -> {
      _idealState.get().setInstanceStateMap(SEGMENT, Map.of(FOLLOWER, CONSUMING));
      return "incarnation:2";
    }).when(manager).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");

    manager.reconcileReplicateSegments(TABLE);

    assertTrue(isPending());
    verify(_resourceManager, never())
        .updateRealtimeIdealStateIfSegmentUnchanged(any(), any(), anyInt(), any(), anyInt());
  }

  @Test
  public void testConcurrentMetadataWriteKeepsPendingForRetry()
      throws Exception {
    when(_resourceManager.updateRealtimeIdealStateIfSegmentUnchanged(eq(TABLE), any(), eq(METADATA_VERSION),
        any(), eq(IDEAL_STATE_VERSION))).thenReturn(false);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertTrue(isPending());
    verify(_resourceManager).updateRealtimeIdealStateIfSegmentUnchanged(eq(TABLE), any(), eq(METADATA_VERSION),
        any(), eq(IDEAL_STATE_VERSION));
  }

  @Test
  public void testFanoutUsesPersistedCandidatesInsteadOfRecomputedAssignment()
      throws Exception {
    _metadata.get().setStatus(Status.DONE);
    _metadata.get().setReplicateFanoutPending(true);
    _idealState.get().setInstanceStateMap(SEGMENT, Map.of(OWNER, ONLINE));
    ExternalView external = new ExternalView(TABLE);
    external.getRecord().setMapField(SEGMENT, Map.of(OWNER, ONLINE, FOLLOWER, ONLINE));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, ONLINE, FOLLOWER, ONLINE));
    assertFalse(_metadata.get().isReplicateFanoutPending());
    assertFalse(isPending());
    verify(_assignment, never()).assignSegment(any(), any(), anyMap());
  }

  @Test
  public void testBackfillPreservesCurrentOwnerAndGeneration()
      throws Exception {
    ReplicateModeAssignmentUtils.removeReplicas(_idealState.get(), 0);
    when(_assignment.assignSegment(eq(SEGMENT), any(), anyMap())).thenReturn(List.of(OWNER, FOLLOWER));
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(Set.copyOf(ReplicateModeAssignmentUtils.getReplicas(_idealState.get(), 0)), Set.of(OWNER, FOLLOWER));
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    assertEquals(_metadata.get().getReplicateFence(), "incarnation:2");
    verify(_assignment).assignSegment(eq(SEGMENT), any(), anyMap());
  }

  @DataProvider
  public Object[] unresolvedPhases() {
    return new Object[]{Status.IN_PROGRESS, Status.COMMITTING, Status.DONE};
  }

  @Test(dataProvider = "unresolvedPhases")
  public void testDisableKeepsCandidatesRequiredByUnfinishedWork(Status status)
      throws Exception {
    _tableConfig.getIngestionConfig().getStreamIngestionConfig().setReplicateMode(false);
    _metadata.get().setStatus(status);
    _metadata.get().setReplicateFanoutPending(status == Status.DONE);
    _idealState.get().getRecord().setSimpleField("replicateBlocked." + SEGMENT, "TEST_BLOCKED");
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(Set.copyOf(ReplicateModeAssignmentUtils.getReplicas(_idealState.get(), 0)), Set.of(OWNER, FOLLOWER));
  }

  @Test
  public void testDisableKeepsCandidatesWhenSegmentMetadataIsUnresolved()
      throws Exception {
    _tableConfig.getIngestionConfig().getStreamIngestionConfig().setReplicateMode(false);
    when(_resourceManager.getSegmentZKMetadata(TABLE, SEGMENT)).thenReturn(null);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(Set.copyOf(ReplicateModeAssignmentUtils.getReplicas(_idealState.get(), 0)), Set.of(OWNER, FOLLOWER));
  }

  @DataProvider
  public Object[] retiredConsumers() {
    return new Object[]{false, true};
  }

  @Test(dataProvider = "retiredConsumers")
  public void testDisableRemovesUnusedCandidatesAfterFullPlacement(boolean nativeConsumer)
      throws Exception {
    _tableConfig.getIngestionConfig().getStreamIngestionConfig().setReplicateMode(false);
    _metadata.get().setReplicateMode(!nativeConsumer);
    _metadata.get().setStatus(nativeConsumer ? Status.IN_PROGRESS : Status.DONE);
    _idealState.get().getRecord().setListField(PENDING, List.of());
    if (!nativeConsumer) {
      _idealState.get().setInstanceStateMap(SEGMENT, Map.of(OWNER, ONLINE, FOLLOWER, ONLINE));
    }
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertTrue(ReplicateModeAssignmentUtils.getAllInstances(_idealState.get()).isEmpty());
    assertEquals(_metadata.get().getReplicateFence(), "incarnation:2");
  }

  @Test
  public void testOrdinaryTablesSkipConfigAndSegmentMetadataReads()
      throws Exception {
    _idealState.get().getRecord().getSimpleFields().remove(Realtime.REPLICATE_MODE_ROUTING);
    ReplicateModeAssignmentUtils.removeReplicas(_idealState.get(), 0);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    verify(manager, never()).getTableConfig(TABLE);
    verify(_resourceManager, never()).getSegmentZKMetadata(any(), any());
  }

  private PinotLLCRealtimeSegmentManager newManager()
      throws Exception {
    PinotLLCRealtimeSegmentManager manager = spy(new PinotLLCRealtimeSegmentManager(_resourceManager,
        new ControllerConf(), mock(ControllerMetrics.class)));
    _managers.add(manager);
    doAnswer(invocation -> idealStateSnapshot()).when(manager).getIdealState(TABLE);
    doReturn(_tableConfig).when(manager).getTableConfig(TABLE);
    doReturn(new InstancePartitions("reconcile_CONSUMING")).when(manager).getConsumingInstancePartitions(_tableConfig);
    doReturn(Set.of(OWNER, FOLLOWER)).when(manager).getEligibleReplicateInstances();
    doAnswer(invocation -> {
      invocation.<Stat>getArgument(2).setVersion(METADATA_VERSION);
      return metadataSnapshot();
    }).when(manager).getSegmentZKMetadata(eq(TABLE), eq(SEGMENT), any(Stat.class));
    doReturn("incarnation:2").when(manager).installReplicateConsumer(ENDPOINT, TABLE, SEGMENT, "incarnation:2");
    return manager;
  }

  private IdealState idealStateSnapshot() {
    return new IdealState(new ZNRecord(_idealState.get().getRecord()));
  }

  private SegmentZKMetadata metadataSnapshot() {
    return new SegmentZKMetadata(new ZNRecord(_metadata.get().toZNRecord()));
  }

  private boolean isPending() {
    return _idealState.get().getRecord().getListField(PENDING).contains(SEGMENT);
  }
}
