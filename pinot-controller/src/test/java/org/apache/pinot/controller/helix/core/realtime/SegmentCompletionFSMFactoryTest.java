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

import java.util.Map;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol.ControllerResponseStatus;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol.Request.Params;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.controller.helix.core.realtime.BaseSegmentCompletionFSM.State;
import org.apache.pinot.controller.helix.core.realtime.CommitParticipationPolicy.CommitterSelection;
import org.apache.pinot.controller.helix.core.realtime.SegmentCompletionFSMFactory.ParticipationMode;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.LongMsgOffsetFactory;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.mockito.InOrder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.BLOCKING_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.BLOCKING_REPLICATE_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_FSM_SCHEME_KEY;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_PAUSELESS_FSM_SCHEME_KEY;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.PAUSELESS_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.PAUSELESS_REPLICATE_FSM_SCHEME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


public class SegmentCompletionFSMFactoryTest {
  private static final LLCSegmentName SEGMENT = new LLCSegmentName("tableName__0__0__20250228T1903Z");
  private static final String TABLE_NAME = TableNameBuilder.REALTIME.tableNameWithType(SEGMENT.getTableName());
  private static final String WINNER = "winner";
  private static final String PEER = "peer";
  private static final LongMsgOffset WINNING_OFFSET = new LongMsgOffset(100);
  private static final LongMsgOffset LOWER_OFFSET = new LongMsgOffset(90);

  private SegmentCompletionManager _completionManager;
  private SegmentZKMetadata _metadata;

  @BeforeMethod
  public void setUp() {
    _completionManager = mock(SegmentCompletionManager.class);
    when(_completionManager.getCurrentTimeMs()).thenReturn(100L);
    when(_completionManager.getStreamPartitionMsgOffsetFactory(SEGMENT)).thenReturn(new LongMsgOffsetFactory());
    _metadata = new SegmentZKMetadata(SEGMENT.getSegmentName());
    _metadata.setNumReplicas(3);
    _metadata.setStatus(Status.IN_PROGRESS);
  }

  @AfterMethod
  public void tearDown() {
    SegmentCompletionFSMFactory.shutdown();
    SegmentCompletionFSMFactory.registerBuiltInSchemes();
  }

  @DataProvider
  public Object[][] commitPolicies() {
    return new Object[][]{
        {false, false},
        {false, true},
        {true, false},
        {true, true}
    };
  }

  @Test(dataProvider = "commitPolicies")
  public void testBuiltInSchemesComposeParticipationAndCommitSequence(boolean pauseless, boolean replicateMode)
      throws Exception {
    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    long llcTimeMs = 200L;
    when(segmentManager.getCurrentTimeMs()).thenReturn(llcTimeMs);
    BaseSegmentCompletionFSM fsm = createBuiltInFsm(pauseless, replicateMode, segmentManager);
    assertEquals(fsm.segmentCommitStart(commitParams()).getStatus(), ControllerResponseStatus.HOLD);
    assertEquals(fsm._state, State.HOLDING);

    String reason = SegmentCompletionProtocol.REASON_TIME_LIMIT;
    SegmentCompletionProtocol.Response report = fsm.segmentConsumed(WINNER, WINNING_OFFSET, reason);
    if (!replicateMode) {
      assertEquals(report.getStatus(), ControllerResponseStatus.HOLD);
      assertEquals(fsm.segmentConsumed(PEER, LOWER_OFFSET, reason).getStatus(), ControllerResponseStatus.HOLD);
      report = fsm.segmentConsumed("third", LOWER_OFFSET, reason);
      assertEquals(report.getStatus(), ControllerResponseStatus.CATCH_UP);
      assertEquals(report.getStreamPartitionMsgOffset(), WINNING_OFFSET.toString());
      assertEquals(fsm._state, State.COMMITTER_DECIDED);
      report = fsm.segmentConsumed(WINNER, WINNING_OFFSET, reason);
    }
    assertEquals(report.getStatus(), ControllerResponseStatus.COMMIT);
    assertEquals(report.getStreamPartitionMsgOffset(), WINNING_OFFSET.toString());
    assertEquals(fsm._state, State.COMMITTER_NOTIFIED);

    SegmentCompletionProtocol.Response foreignExtension = !pauseless && !replicateMode
        ? SegmentCompletionProtocol.RESP_PROCESSED
        : SegmentCompletionProtocol.RESP_FAILED;
    assertEquals(fsm.extendBuildTime(PEER, WINNING_OFFSET, 1), foreignExtension);
    assertEquals(fsm.extendBuildTime(WINNER, LOWER_OFFSET, 1), foreignExtension);
    assertEquals(fsm.extendBuildTime(WINNER, WINNING_OFFSET, 1),
        pauseless ? SegmentCompletionProtocol.RESP_FAILED : SegmentCompletionProtocol.RESP_PROCESSED);

    Params endParams = commitParams().withSegmentLocation("s3://bucket/segment");
    CommittingSegmentDescriptor descriptor = CommittingSegmentDescriptor.fromSegmentCompletionReqParams(endParams);
    if (replicateMode) {
      assertEquals(fsm.segmentCommitEnd(endParams, descriptor), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(fsm._state, State.COMMITTER_NOTIFIED);
    }
    assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    assertEquals(fsm._state, State.COMMITTER_UPLOADING);
    assertEquals(fsm.extendBuildTime(PEER, WINNING_OFFSET, 1), SegmentCompletionProtocol.RESP_FAILED);
    assertEquals(fsm.extendBuildTime(WINNER, LOWER_OFFSET, 1), SegmentCompletionProtocol.RESP_FAILED);
    assertEquals(fsm.extendBuildTime(WINNER, WINNING_OFFSET, 1),
        pauseless ? SegmentCompletionProtocol.RESP_PROCESSED : SegmentCompletionProtocol.RESP_FAILED);

    if (replicateMode) {
      Params staleEnd = commitParams().withInstanceId(PEER);
      assertEquals(fsm.segmentCommitEnd(staleEnd, descriptor), SegmentCompletionProtocol.RESP_FAILED);
      Params wrongOffsetEnd = commitParams().withStreamPartitionMsgOffset(LOWER_OFFSET.toString());
      assertEquals(fsm.segmentCommitEnd(wrongOffsetEnd, descriptor), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(fsm._state, State.COMMITTER_UPLOADING);
    }
    verify(segmentManager, never()).commitSegmentFile(anyString(), any());
    verify(segmentManager, never()).commitSegmentMetadata(anyString(), any());
    verify(segmentManager, never()).commitSegmentMetadataToDone(anyString(), any());
    verify(segmentManager, never()).getSegmentZKMetadata(TABLE_NAME, SEGMENT.getSegmentName(), null);
    InOrder order = inOrder(segmentManager);
    if (pauseless) {
      order.verify(segmentManager).commitSegmentMetadataToCommitting(eq(TABLE_NAME), any());
      stubCommittingMetadata(segmentManager);
    } else {
      verify(segmentManager, never()).commitSegmentMetadataToCommitting(anyString(), any());
    }
    assertEquals(fsm.segmentCommitEnd(endParams, descriptor), SegmentCompletionProtocol.RESP_COMMIT_SUCCESS);
    assertEquals(fsm._state, State.COMMITTED);
    if (pauseless) {
      order.verify(segmentManager).getSegmentZKMetadata(TABLE_NAME, SEGMENT.getSegmentName(), null);
      order.verify(segmentManager).isExceededMaxSegmentCompletionTime(TABLE_NAME, SEGMENT.getSegmentName(), llcTimeMs);
    }
    order.verify(segmentManager).commitSegmentFile(TABLE_NAME, descriptor);
    if (pauseless) {
      order.verify(segmentManager).commitSegmentMetadataToDone(TABLE_NAME, descriptor);
    } else {
      order.verify(segmentManager).commitSegmentMetadata(TABLE_NAME, descriptor);
    }
  }

  @Test(dataProvider = "commitPolicies")
  public void testCommitStartFromNonWinner(boolean pauseless, boolean replicateMode)
      throws Exception {
    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    BaseSegmentCompletionFSM fsm = createBuiltInFsm(pauseless, replicateMode, segmentManager);
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, SegmentCompletionProtocol.REASON_ROW_LIMIT).getStatus(),
        ControllerResponseStatus.COMMIT);

    Params nonWinnerStart = commitParams().withInstanceId(PEER);
    if (replicateMode) {
      assertEquals(fsm.segmentCommitStart(nonWinnerStart), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(fsm._state, State.COMMITTER_NOTIFIED);
      verify(segmentManager, never()).commitSegmentMetadataToCommitting(anyString(), any());
      assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    } else {
      assertEquals(fsm.segmentCommitStart(nonWinnerStart), SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
    }
    assertEquals(fsm._state, State.COMMITTER_UPLOADING);
  }

  @Test(dataProvider = "commitPolicies")
  public void testCommitEndFromStoppedWinner(boolean pauseless, boolean replicateMode)
      throws Exception {
    when(_completionManager.getControllerMetrics()).thenReturn(mock(ControllerMetrics.class));
    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    BaseSegmentCompletionFSM fsm = createBuiltInFsm(pauseless, replicateMode, segmentManager);
    startCommit(fsm);
    assertEquals(fsm.stoppedConsuming(WINNER, WINNING_OFFSET, "stopped"), SegmentCompletionProtocol.RESP_PROCESSED);
    verify(segmentManager).segmentStoppedConsuming(SEGMENT, WINNER);
    assertEquals(fsm._state, State.COMMITTER_UPLOADING);

    if (pauseless && replicateMode) {
      stubCommittingMetadata(segmentManager);
    }
    Params endParams = commitParams().withSegmentLocation("s3://bucket/segment");
    CommittingSegmentDescriptor descriptor = CommittingSegmentDescriptor.fromSegmentCompletionReqParams(endParams);
    if (replicateMode) {
      assertEquals(fsm.segmentCommitEnd(endParams, descriptor), SegmentCompletionProtocol.RESP_COMMIT_SUCCESS);
      assertEquals(fsm._state, State.COMMITTED);
      verify(segmentManager).commitSegmentFile(TABLE_NAME, descriptor);
    } else {
      assertEquals(fsm.segmentCommitEnd(endParams, descriptor), SegmentCompletionProtocol.RESP_FAILED);
      assertEquals(fsm._state, State.ABORTED);
      verify(segmentManager, never()).commitSegmentFile(anyString(), any());
    }
  }

  @Test
  public void testPauselessCommitEndUsesLlcManagerClock()
      throws Exception {
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    when(_completionManager.getControllerMetrics()).thenReturn(controllerMetrics);
    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    long expiredLlcTimeMs = 200L;
    when(segmentManager.getCurrentTimeMs()).thenReturn(expiredLlcTimeMs);
    when(segmentManager.isExceededMaxSegmentCompletionTime(TABLE_NAME, SEGMENT.getSegmentName(), expiredLlcTimeMs))
        .thenReturn(true);
    stubCommittingMetadata(segmentManager);
    SegmentCompletionFSM fsm = createFsm(PAUSELESS_FSM_SCHEME, segmentManager);
    startCommit(fsm);

    Params endParams = commitParams().withSegmentLocation("s3://bucket/segment");
    CommittingSegmentDescriptor descriptor = CommittingSegmentDescriptor.fromSegmentCompletionReqParams(endParams);
    assertEquals(fsm.segmentCommitEnd(endParams, descriptor), SegmentCompletionProtocol.RESP_FAILED);
    assertTrue(fsm.isDone());
    verify(segmentManager, never()).commitSegmentFile(anyString(), any());
    verify(segmentManager, never()).commitSegmentMetadataToDone(anyString(), any());
  }

  @Test
  public void testBlockingNonWinnerReportsAfterCommitStart() {
    ControllerMetrics controllerMetrics = mock(ControllerMetrics.class);
    when(_completionManager.getControllerMetrics()).thenReturn(controllerMetrics);
    SegmentCompletionFSM fsm = createFsm(BLOCKING_FSM_SCHEME, mock(PinotLLCRealtimeSegmentManager.class));
    startCommit(fsm);

    String peer = "other";
    String stopReason = SegmentCompletionProtocol.REASON_TIME_LIMIT;
    LongMsgOffset lowerOffset = new LongMsgOffset(90);
    SegmentCompletionProtocol.Response response = fsm.segmentConsumed(peer, lowerOffset, stopReason);
    assertEquals(response.getStatus(), ControllerResponseStatus.CATCH_UP);
    assertEquals(response.getStreamPartitionMsgOffset(), WINNING_OFFSET.toString());
    assertEquals(fsm.segmentConsumed(peer, WINNING_OFFSET, stopReason).getStatus(), ControllerResponseStatus.HOLD);
    assertEquals(fsm.segmentConsumed(peer, new LongMsgOffset(110), stopReason).getStatus(),
        ControllerResponseStatus.HOLD);
    assertFalse(fsm.isDone());

    // An expired deadline takes precedence over catching up a peer at a lower offset.
    when(_completionManager.getCurrentTimeMs()).thenReturn(Long.MAX_VALUE);
    response = fsm.segmentConsumed(peer, lowerOffset, stopReason);
    assertEquals(response.getStatus(), ControllerResponseStatus.HOLD);
    assertEquals(response.getStreamPartitionMsgOffset(), lowerOffset.toString());
    assertTrue(fsm.isDone());
  }

  @Test
  public void testSameParticipationPolicyWorksWithBothCommitSequences() {
    // Choose after two reports even though the native policy would wait for all three at the time limit.
    LongMsgOffset boundaryOffset = new LongMsgOffset(WINNING_OFFSET.getOffset()) {
      @Override
      public String toString() {
        return "0" + super.toString();
      }
    };
    CommitParticipationPolicy participationPolicy =
        (instance, reason, offsets, expected, expired) ->
            offsets.size() == 2 ? new CommitterSelection(WINNER, boundaryOffset) : null;
    SegmentCompletionFSMFactory.registerComposition("test-blocking", ParticipationMode.NATIVE,
        BlockingCommitSequencePolicy.INSTANCE, participationPolicy);
    SegmentCompletionFSMFactory.registerComposition("test-pauseless", ParticipationMode.NATIVE,
        PauselessCommitSequencePolicy.INSTANCE, participationPolicy);

    PinotLLCRealtimeSegmentManager blockingManager = mock(PinotLLCRealtimeSegmentManager.class);
    startCommitAfterTwoReports(createFsm("test-blocking", blockingManager), boundaryOffset);
    verify(blockingManager, never()).commitSegmentMetadataToCommitting(anyString(), any());

    PinotLLCRealtimeSegmentManager pauselessManager = mock(PinotLLCRealtimeSegmentManager.class);
    startCommitAfterTwoReports(createFsm("test-pauseless", pauselessManager), boundaryOffset);
    verify(pauselessManager).commitSegmentMetadataToCommitting(eq(TABLE_NAME), any());
  }

  @Test
  public void testConfiguredCustomFsmOverridesBuiltInScheme() {
    SegmentCompletionFSMFactory.init(new SegmentCompletionConfig(new PinotConfiguration(
        Map.of(DEFAULT_PAUSELESS_FSM_SCHEME_KEY, FakeCustomFSM.class.getName()))));

    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    SegmentCompletionFSM fsm = createFsm(PAUSELESS_FSM_SCHEME, segmentManager);
    assertEquals(fsm.getClass(), FakeCustomFSM.class);
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, SegmentCompletionProtocol.REASON_ROW_LIMIT).getStatus(),
        ControllerResponseStatus.COMMIT);
    assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_PROCESSED);
    verify(segmentManager, never()).commitSegmentMetadataToCommitting(anyString(), any());

    _metadata.setReplicateMode(true);
    assertEquals(createFsm(PAUSELESS_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);
  }

  @Test
  public void testLegacyDefaultOverrideAppliesToBothBlockingModes() {
    SegmentCompletionFSMFactory.init(new SegmentCompletionConfig(new PinotConfiguration(
        Map.of(DEFAULT_FSM_SCHEME_KEY, FakeCustomFSM.class.getName()))));

    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    assertTrue(SegmentCompletionFSMFactory.isFactoryTypeSupported(DEFAULT_FSM_SCHEME));
    assertEquals(createFsm(DEFAULT_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);
    assertEquals(createFsm(BLOCKING_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);

    _metadata.setReplicateMode(true);
    assertEquals(createFsm(DEFAULT_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);
    assertEquals(createFsm(BLOCKING_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);
  }

  @Test
  public void testCanonicalBlockingOverrideTakesPrecedenceOverLegacyDefault() {
    SegmentCompletionFSMFactory.init(new SegmentCompletionConfig(new PinotConfiguration(
        Map.of(DEFAULT_FSM_SCHEME_KEY, FakeCustomFSM.class.getName(),
            FSM_SCHEME + BLOCKING_FSM_SCHEME, FakeAlternateFSM.class.getName()))));

    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    assertEquals(createFsm(DEFAULT_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);
    assertEquals(createFsm(BLOCKING_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);
  }

  @Test
  public void testReplicateOverridesApplyOnlyToMatchingMode() {
    SegmentCompletionFSMFactory.init(new SegmentCompletionConfig(new PinotConfiguration(
        Map.of(FSM_SCHEME + BLOCKING_FSM_SCHEME, FakeCustomFSM.class.getName(),
            FSM_SCHEME + BLOCKING_REPLICATE_FSM_SCHEME, FakeAlternateFSM.class.getName(),
            FSM_SCHEME + PAUSELESS_REPLICATE_FSM_SCHEME, FakeAlternateFSM.class.getName()))));

    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    assertEquals(createFsm(BLOCKING_FSM_SCHEME, segmentManager).getClass(), FakeCustomFSM.class);
    assertEquals(createFsm(PAUSELESS_FSM_SCHEME, segmentManager).getClass(), BaseSegmentCompletionFSM.class);
    assertEquals(createFsm(BLOCKING_REPLICATE_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);
    assertEquals(createFsm(PAUSELESS_REPLICATE_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);

    _metadata.setReplicateMode(true);
    assertEquals(createFsm(BLOCKING_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);
    assertEquals(createFsm(PAUSELESS_FSM_SCHEME, segmentManager).getClass(), FakeAlternateFSM.class);
  }

  @Test
  public void testCustomSchemeAppliesToBothModes() {
    String scheme = "custom.replicate";
    SegmentCompletionFSMFactory.register(scheme, FakeCustomFSM.class);

    PinotLLCRealtimeSegmentManager segmentManager = mock(PinotLLCRealtimeSegmentManager.class);
    assertTrue(SegmentCompletionFSMFactory.isFactoryTypeSupported(scheme));
    assertEquals(createFsm(scheme, segmentManager).getClass(), FakeCustomFSM.class);

    _metadata.setReplicateMode(true);
    assertEquals(createFsm(scheme, segmentManager).getClass(), FakeCustomFSM.class);
  }

  private SegmentCompletionFSM createFsm(String scheme, PinotLLCRealtimeSegmentManager segmentManager) {
    return SegmentCompletionFSMFactory.createFSM(scheme, _completionManager, segmentManager, SEGMENT, _metadata);
  }

  private BaseSegmentCompletionFSM createBuiltInFsm(boolean pauseless, boolean replicateMode,
      PinotLLCRealtimeSegmentManager segmentManager) {
    if (replicateMode) {
      _metadata.setReplicateMode(true);
    }
    SegmentCompletionFSM fsm = createFsm(pauseless ? PAUSELESS_FSM_SCHEME : BLOCKING_FSM_SCHEME, segmentManager);
    assertEquals(fsm.getClass(), BaseSegmentCompletionFSM.class);
    return (BaseSegmentCompletionFSM) fsm;
  }

  private static void stubCommittingMetadata(PinotLLCRealtimeSegmentManager segmentManager) {
    SegmentZKMetadata committingMetadata = new SegmentZKMetadata(SEGMENT.getSegmentName());
    committingMetadata.setStatus(Status.COMMITTING);
    committingMetadata.setEndOffset(WINNING_OFFSET.toString());
    when(segmentManager.getSegmentZKMetadata(TABLE_NAME, SEGMENT.getSegmentName(), null))
        .thenReturn(committingMetadata);
  }

  private static Params commitParams() {
    return new Params().withInstanceId(WINNER).withSegmentName(SEGMENT.getSegmentName())
        .withStreamPartitionMsgOffset(WINNING_OFFSET.toString());
  }

  private static void startCommit(SegmentCompletionFSM fsm) {
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, SegmentCompletionProtocol.REASON_ROW_LIMIT).getStatus(),
        ControllerResponseStatus.COMMIT);
    assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
  }

  private static void startCommitAfterTwoReports(SegmentCompletionFSM fsm, LongMsgOffset boundaryOffset) {
    String reason = SegmentCompletionProtocol.REASON_TIME_LIMIT;
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, reason).getStatus(), ControllerResponseStatus.HOLD);
    SegmentCompletionProtocol.Response second = fsm.segmentConsumed("other", new LongMsgOffset(90), reason);
    assertEquals(second.getStatus(), ControllerResponseStatus.CATCH_UP);
    assertEquals(second.getStreamPartitionMsgOffset(), boundaryOffset.toString());
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, reason).getStatus(), ControllerResponseStatus.COMMIT);
    assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_COMMIT_CONTINUE);
  }

  public static class FakeCustomFSM extends BaseSegmentCompletionFSM {
    public FakeCustomFSM(PinotLLCRealtimeSegmentManager segmentManager,
        SegmentCompletionManager segmentCompletionManager, LLCSegmentName segmentName,
        SegmentZKMetadata segmentMetadata) {
      super(segmentManager, segmentCompletionManager, segmentName, segmentMetadata,
          BlockingCommitSequencePolicy.INSTANCE, CommitParticipationPolicy.BY_REPLICA_OFFSET);
    }

    @Override
    protected SegmentCompletionProtocol.Response committerNotifiedCommit(Params params, long now) {
      return SegmentCompletionProtocol.RESP_PROCESSED;
    }
  }

  /// A distinct custom FSM used to verify precedence between two configured schemes.
  public static class FakeAlternateFSM extends FakeCustomFSM {
    public FakeAlternateFSM(PinotLLCRealtimeSegmentManager segmentManager,
        SegmentCompletionManager segmentCompletionManager, LLCSegmentName segmentName,
        SegmentZKMetadata segmentMetadata) {
      super(segmentManager, segmentCompletionManager, segmentName, segmentMetadata);
    }
  }
}
