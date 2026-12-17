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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol.Request.Params;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.helix.HelixHelper;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.LeadControllerManager;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignment;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignmentFactory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.LongMsgOffsetFactory;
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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;


/// Exercises native consuming handoff and frozen-range recovery through the periodic reconciliation path.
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
  private AtomicLong _metadataZxid;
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
    initial.getRecord().setListField(PENDING, List.of());
    ReplicateModeAssignmentUtils.setReplicas(initial, 0, List.of(OWNER, FOLLOWER));
    _idealState = new AtomicReference<>(initial);
    SegmentZKMetadata metadata = new SegmentZKMetadata(SEGMENT);
    metadata.setReplicateMode(true);
    metadata.setReplicateFence("initial-fence");
    metadata.setStatus(Status.IN_PROGRESS);
    metadata.setStartOffset("100");
    _metadata = new AtomicReference<>(metadata);
    _metadataZxid = new AtomicLong(100);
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
          _metadataZxid.incrementAndGet();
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
  public void testControllerRestartLeavesHealthyNativeConsumerUnchanged()
      throws Exception {
    PinotLLCRealtimeSegmentManager first = newManager();
    first.reconcileReplicateSegments(TABLE);
    first.stop();
    _managers.remove(first);

    PinotLLCRealtimeSegmentManager restarted = newManager();
    restarted.reconcileReplicateSegments(TABLE);

    assertFalse(isPending());
    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    verify(_resourceManager, never())
        .updateRealtimeSegmentAndIdealState(any(), any(), anyInt(), any(), anyInt(), any());
  }

  @Test
  public void testReplacementErrorChoosesNextCandidateAfterPriorConsumerDrains()
      throws Exception {
    ExternalView external = new ExternalView(TABLE);
    external.setStateMap(SEGMENT, Map.of(OWNER, ERROR));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    String replacementFence = _metadata.get().getReplicateFence();
    assertNotEquals(replacementFence, "initial-fence");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(FOLLOWER, CONSUMING));
    assertFalse(isPending());
    verify(_helixAdmin, never()).resetPartition(any(), any(), any(), any());

    // Helix has to remove A's old CONSUMING or ERROR assignment before A can start serving the segment again.
    for (String oldState : List.of(CONSUMING, ERROR)) {
      external.setStateMap(SEGMENT, Map.of(OWNER, oldState, FOLLOWER, ERROR));
      manager.reconcileReplicateSegments(TABLE);
      assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(FOLLOWER, CONSUMING));
      assertEquals(_metadata.get().getReplicateFence(), replacementFence);
    }

    external.setStateMap(SEGMENT, Map.of(FOLLOWER, ERROR));
    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    assertNotEquals(_metadata.get().getReplicateFence(), replacementFence);
    assertNotEquals(_metadata.get().getReplicateFence(), "initial-fence");
    assertEquals(_metadata.get().getStartOffset(), "100");
    assertEquals(ReplicateModeAssignmentUtils.getReplicas(_idealState.get(), 0), List.of(FOLLOWER, OWNER));
    assertFalse(isPending());
    verify(_resourceManager, times(2))
        .updateRealtimeSegmentAndIdealState(eq(TABLE), any(), eq(METADATA_VERSION), any(),
            eq(IDEAL_STATE_VERSION), isNull());
  }

  @Test
  public void testDelayedOldOwnerRequestsCannotReachReplacementFsmOrStopItsConsumer()
      throws Exception {
    PinotLLCRealtimeSegmentManager manager = newManager();
    SegmentCompletionManager completion = newCompletionManager(manager);
    SegmentCompletionFSM original = mock(SegmentCompletionFSM.class);
    SegmentCompletionFSM replacement = mock(SegmentCompletionFSM.class);
    SegmentCompletionFSM reusedOwner = mock(SegmentCompletionFSM.class);
    for (SegmentCompletionFSM fsm : List.of(original, replacement, reusedOwner)) {
      when(fsm.getStreamPartitionMsgOffsetFactory()).thenReturn(new LongMsgOffsetFactory());
      when(fsm.segmentConsumed(any(), any(), any())).thenReturn(SegmentCompletionProtocol.RESP_PROCESSED);
    }
    try (MockedStatic<SegmentCompletionFSMFactory> factory = mockStatic(SegmentCompletionFSMFactory.class)) {
      factory.when(() -> SegmentCompletionFSMFactory.isFactoryTypeSupported(any())).thenReturn(true);
      factory.when(() -> SegmentCompletionFSMFactory.createFSM(any(), eq(completion), eq(manager), any(), any()))
          .thenReturn(original, replacement, reusedOwner);
      SegmentZKMetadata originalMetadata = metadataSnapshot();
      long originalZxid = _metadataZxid.get();
      Params oldRequest = request(OWNER, "initial-fence");
      assertEquals(completion.segmentConsumed(oldRequest), SegmentCompletionProtocol.RESP_PROCESSED);

      ExternalView external = new ExternalView(TABLE);
      external.setStateMap(SEGMENT, Map.of(OWNER, ERROR));
      when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
      manager.reconcileReplicateSegments(TABLE);
      String fence = _metadata.get().getReplicateFence();
      assertEquals(completion.segmentConsumed(request(FOLLOWER, fence)), SegmentCompletionProtocol.RESP_PROCESSED);

      assertEquals(completion.segmentConsumed(oldRequest), SegmentCompletionProtocol.RESP_DISCARD);
      assertEquals(completion.segmentCommitStart(oldRequest), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(completion.segmentConsumed(request(FOLLOWER, "initial-fence")),
          SegmentCompletionProtocol.RESP_DISCARD);
      assertEquals(completion.segmentConsumed(request(OWNER, fence)), SegmentCompletionProtocol.RESP_DISCARD);
      verify(original, times(1)).segmentConsumed(any(), any(), any());
      verify(replacement, times(1)).segmentConsumed(any(), any(), any());
      verify(replacement, never()).segmentCommitStart(any());

      external.setStateMap(SEGMENT, Map.of(FOLLOWER, ERROR));
      manager.reconcileReplicateSegments(TABLE);
      String returnedFence = _metadata.get().getReplicateFence();
      assertNotEquals(returnedFence, fence);
      assertEquals(completion.segmentConsumed(request(OWNER, returnedFence)),
          SegmentCompletionProtocol.RESP_PROCESSED);
      // An old request may have read metadata before A -> B -> A. Its Server name is current again, but its
      // captured ZK revision must not displace the FSM already serving A's new authorization.
      AtomicBoolean staleRead = new AtomicBoolean(true);
      doAnswer(invocation -> {
        Stat stat = invocation.getArgument(2);
        stat.setVersion(METADATA_VERSION);
        if (staleRead.getAndSet(false)) {
          stat.setMzxid(originalZxid);
          return originalMetadata;
        }
        stat.setMzxid(_metadataZxid.get());
        return metadataSnapshot();
      }).when(manager).getSegmentZKMetadata(eq(TABLE), eq(SEGMENT), any(Stat.class));
      assertEquals(completion.segmentConsumed(oldRequest), SegmentCompletionProtocol.RESP_DISCARD);
      assertEquals(completion.segmentCommitStart(oldRequest), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(completion.segmentConsumed(request(OWNER, returnedFence)),
          SegmentCompletionProtocol.RESP_PROCESSED);
      verify(reusedOwner, times(2)).segmentConsumed(any(), any(), any());
      verify(reusedOwner, never()).segmentCommitStart(any());
      factory.verify(() -> SegmentCompletionFSMFactory.createFSM(any(), eq(completion), eq(manager), any(), any()),
          times(3));

      clearInvocations(_resourceManager);
      manager.stopReplicateConsumer(new LLCSegmentName(SEGMENT), OWNER, "initial-fence");
      assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
      assertEquals(_metadata.get().getReplicateFence(), returnedFence);
      verify(_resourceManager, never())
          .updateRealtimeSegmentAndIdealState(any(), any(), anyInt(), any(), anyInt(), any());
    }
  }

  @Test
  public void testControllerRestartRestoresFrozenPauselessFsmDespiteBlockingTableConfig()
      throws Exception {
    _tableConfig.getIngestionConfig().getStreamIngestionConfig().setPauselessConsumptionEnabled(false);
    _metadata.get().setStatus(Status.COMMITTING);
    _metadata.get().setReplicateSealedOwner(OWNER);
    _metadata.get().setEndOffset("200");
    _idealState.get().setInstanceStateMap(SEGMENT, Map.of(OWNER, ONLINE));
    PinotLLCRealtimeSegmentManager manager = newManager();
    SegmentCompletionManager completion = newCompletionManager(manager);
    SegmentCompletionFSM frozen = mock(SegmentCompletionFSM.class);
    when(frozen.segmentCommitStart(any())).thenReturn(SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    try (MockedStatic<SegmentCompletionFSMFactory> factory = mockStatic(SegmentCompletionFSMFactory.class)) {
      factory.when(() -> SegmentCompletionFSMFactory.isFactoryTypeSupported(any())).thenReturn(true);
      factory.when(() -> SegmentCompletionFSMFactory.createFSM(eq(SegmentCompletionConfig.PAUSELESS_FSM_SCHEME),
          eq(completion), eq(manager), any(), any())).thenReturn(frozen);

      assertEquals(completion.segmentCommitStart(request(OWNER, "initial-fence")),
          SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);

      factory.verify(() -> SegmentCompletionFSMFactory.createFSM(eq(SegmentCompletionConfig.PAUSELESS_FSM_SCHEME),
          eq(completion), eq(manager), any(), any()));
    }
  }

  @DataProvider
  public Object[] concurrentPhases() {
    return new Object[]{Status.IN_PROGRESS, Status.COMMITTING, Status.DONE};
  }

  @Test(dataProvider = "concurrentPhases")
  public void testHandoffDoesNotOverwriteANewerFenceOrSealedPhase(Status status)
      throws Exception {
    ExternalView external = new ExternalView(TABLE);
    external.setStateMap(SEGMENT, Map.of(OWNER, ERROR));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    PinotLLCRealtimeSegmentManager manager = newManager();
    doAnswer(invocation -> {
      invocation.<Stat>getArgument(2).setVersion(METADATA_VERSION);
      SegmentZKMetadata changed = metadataSnapshot();
      changed.setStatus(status);
      if (status == Status.IN_PROGRESS) {
        changed.setReplicateFence("newer-fence");
      }
      _metadata.set(changed);
      return metadataSnapshot();
    }).when(manager).getSegmentZKMetadata(eq(TABLE), eq(SEGMENT), any(Stat.class));

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_metadata.get().getStatus(), status);
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    verify(_resourceManager, never())
        .updateRealtimeSegmentAndIdealState(any(), any(), anyInt(), any(), anyInt(), any());
  }

  @Test
  public void testChangedAssignmentPreventsHandoffFromStaleObservation()
      throws Exception {
    ExternalView external = new ExternalView(TABLE);
    external.setStateMap(SEGMENT, Map.of(OWNER, ERROR));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    when(_resourceManager.readRealtimeIdealState(eq(TABLE), any(Stat.class))).thenAnswer(invocation -> {
      invocation.<Stat>getArgument(1).setVersion(IDEAL_STATE_VERSION);
      _idealState.get().setInstanceStateMap(SEGMENT, Map.of(FOLLOWER, CONSUMING));
      return idealStateSnapshot();
    });
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
    verify(_resourceManager, never())
        .updateRealtimeSegmentAndIdealState(any(), any(), anyInt(), any(), anyInt(), any());
  }

  @Test
  public void testConcurrentMetadataWriteLeavesObservedOwnerAndFenceUnchanged()
      throws Exception {
    ExternalView external = new ExternalView(TABLE);
    external.setStateMap(SEGMENT, Map.of(OWNER, ERROR));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(external);
    when(_resourceManager.updateRealtimeSegmentAndIdealState(eq(TABLE), any(), eq(METADATA_VERSION), any(),
        eq(IDEAL_STATE_VERSION), isNull())).thenReturn(false);
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    verify(_resourceManager).updateRealtimeSegmentAndIdealState(eq(TABLE), any(), eq(METADATA_VERSION),
        any(), eq(IDEAL_STATE_VERSION), isNull());
  }

  @Test
  public void testFrozenRangeStagesAColdWorkerThroughNativeOnlineTransition()
      throws Exception {
    _metadata.get().setStatus(Status.COMMITTING);
    _metadata.get().setEndOffset("200");
    _idealState.get().setInstanceStateMap(SEGMENT, Map.of(OWNER, ONLINE));
    _idealState.get().getRecord().setListField(PENDING, List.of(SEGMENT));
    when(_resourceManager.getTableExternalView(TABLE)).thenReturn(new ExternalView(TABLE));
    PinotLLCRealtimeSegmentManager manager = newManager();
    doReturn(true).when(manager).isExceededMaxSegmentCompletionTime(eq(TABLE), eq(SEGMENT), anyLong());

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(_metadata.get().getStatus(), Status.COMMITTING);
    assertEquals(_metadata.get().getStartOffset(), "100");
    assertEquals(_metadata.get().getEndOffset(), "200");
    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, ONLINE, FOLLOWER, ONLINE));
    assertTrue(isPending());
  }

  @Test
  public void testFrozenRangeUsesNativeReingestionAndRetainsPendingFanout()
      throws Exception {
    _metadata.get().setStatus(Status.COMMITTING);
    _metadata.get().setEndOffset("200");
    _idealState.get().setInstanceStateMap(SEGMENT, Map.of(OWNER, ONLINE));
    _idealState.get().getRecord().setListField(PENDING, List.of(SEGMENT));
    PinotLLCRealtimeSegmentManager manager = newManager();
    doReturn(true).when(manager).isExceededMaxSegmentCompletionTime(eq(TABLE), eq(SEGMENT), anyLong());
    doNothing().when(manager).triggerReplicateReingestion(eq(ENDPOINT), any());

    manager.reconcileReplicateSegments(TABLE);

    verify(manager).triggerReplicateReingestion(eq(ENDPOINT), any());
    assertEquals(_metadata.get().getStatus(), Status.COMMITTING);
    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
    assertTrue(isPending());
    // A later validation pass respects the retry backoff while the native worker publishes its result.
    manager.reconcileReplicateSegments(TABLE);
    verify(manager, times(1)).triggerReplicateReingestion(eq(ENDPOINT), any());
  }

  @Test
  public void testFanoutUsesPersistedCandidatesInsteadOfRecomputedAssignment()
      throws Exception {
    _metadata.get().setStatus(Status.DONE);
    _metadata.get().setReplicateFanoutPending(true);
    _idealState.get().getRecord().setListField(PENDING, List.of(SEGMENT));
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
  public void testBackfillPreservesCurrentOwnerAndFence()
      throws Exception {
    ReplicateModeAssignmentUtils.removeReplicas(_idealState.get(), 0);
    when(_assignment.assignSegment(eq(SEGMENT), any(), anyMap())).thenReturn(List.of(OWNER, FOLLOWER));
    PinotLLCRealtimeSegmentManager manager = newManager();

    manager.reconcileReplicateSegments(TABLE);

    assertEquals(Set.copyOf(ReplicateModeAssignmentUtils.getReplicas(_idealState.get(), 0)), Set.of(OWNER, FOLLOWER));
    assertEquals(_idealState.get().getInstanceStateMap(SEGMENT), Map.of(OWNER, CONSUMING));
    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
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
    assertEquals(_metadata.get().getReplicateFence(), "initial-fence");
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

  private SegmentCompletionManager newCompletionManager(PinotLLCRealtimeSegmentManager manager) {
    LeadControllerManager leader = mock(LeadControllerManager.class);
    when(leader.isLeaderForTable("reconcile")).thenReturn(true);
    when(_helixManager.isConnected()).thenReturn(true);
    return new SegmentCompletionManager(_helixManager, manager, mock(ControllerMetrics.class), leader, 60,
        new SegmentCompletionConfig(new PinotConfiguration()));
  }

  private static Params request(String instance, String fence) {
    return new Params().withInstanceId(instance).withSegmentName(SEGMENT).withReplicateFence(fence)
        .withStreamPartitionMsgOffset("150").withReason(SegmentCompletionProtocol.REASON_ROW_LIMIT);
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
    doReturn(false).when(manager).isExceededMaxSegmentCompletionTime(eq(TABLE), eq(SEGMENT), anyLong());
    doAnswer(invocation -> {
      Stat stat = invocation.getArgument(2);
      stat.setVersion(METADATA_VERSION);
      stat.setMzxid(_metadataZxid.get());
      return metadataSnapshot();
    }).when(manager).getSegmentZKMetadata(eq(TABLE), eq(SEGMENT), any(Stat.class));
    return manager;
  }

  private IdealState idealStateSnapshot() {
    return new IdealState(new ZNRecord(_idealState.get().getRecord()));
  }

  private SegmentZKMetadata metadataSnapshot() {
    return new SegmentZKMetadata(new ZNRecord(_metadata.get().toZNRecord()));
  }

  private boolean isPending() {
    List<String> pending = _idealState.get().getRecord().getListField(PENDING);
    return pending != null && pending.contains(SEGMENT);
  }
}
