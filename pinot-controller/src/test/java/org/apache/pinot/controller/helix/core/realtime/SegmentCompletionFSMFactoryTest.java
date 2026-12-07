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
import org.apache.pinot.controller.helix.core.realtime.CommitParticipationPolicy.CommitterSelection;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.stream.LongMsgOffset;
import org.apache.pinot.spi.stream.LongMsgOffsetFactory;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.mockito.InOrder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_PAUSELESS_FSM_SCHEME;
import static org.apache.pinot.controller.helix.core.realtime.SegmentCompletionConfig.DEFAULT_PAUSELESS_FSM_SCHEME_KEY;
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
  private static final LongMsgOffset WINNING_OFFSET = new LongMsgOffset(100);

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
    SegmentCompletionFSMFactory.registerDefaultSchemes();
  }

  @Test
  public void testBuiltInSchemesUseSameFsmWithDifferentCommitSequences()
      throws Exception {
    Params endParams = commitParams().withSegmentLocation("s3://bucket/segment");

    PinotLLCRealtimeSegmentManager blockingManager = mock(PinotLLCRealtimeSegmentManager.class);
    SegmentCompletionFSM blocking = createFsm(DEFAULT_FSM_SCHEME, blockingManager);
    assertEquals(blocking.getClass(), BaseSegmentCompletionFSM.class);
    startNativeCommit(blocking);
    verify(blockingManager, never()).commitSegmentMetadataToCommitting(anyString(), any());
    verify(blockingManager, never()).commitSegmentMetadata(anyString(), any());
    CommittingSegmentDescriptor blockingDescriptor =
        CommittingSegmentDescriptor.fromSegmentCompletionReqParams(endParams);
    assertEquals(blocking.segmentCommitEnd(endParams, blockingDescriptor),
        SegmentCompletionProtocol.RESP_COMMIT_SUCCESS);
    InOrder blockingOrder = inOrder(blockingManager);
    blockingOrder.verify(blockingManager).commitSegmentFile(TABLE_NAME, blockingDescriptor);
    blockingOrder.verify(blockingManager).commitSegmentMetadata(TABLE_NAME, blockingDescriptor);

    PinotLLCRealtimeSegmentManager pauselessManager = mock(PinotLLCRealtimeSegmentManager.class);
    long llcTimeMs = 200L;
    when(pauselessManager.getCurrentTimeMs()).thenReturn(llcTimeMs);
    SegmentCompletionFSM pauseless = createFsm(DEFAULT_PAUSELESS_FSM_SCHEME, pauselessManager);
    assertEquals(pauseless.getClass(), BaseSegmentCompletionFSM.class);
    startNativeCommit(pauseless);
    InOrder pauselessOrder = inOrder(pauselessManager);
    pauselessOrder.verify(pauselessManager).commitSegmentMetadataToCommitting(eq(TABLE_NAME), any());
    stubCommittingMetadata(pauselessManager);

    CommittingSegmentDescriptor pauselessDescriptor =
        CommittingSegmentDescriptor.fromSegmentCompletionReqParams(endParams);
    assertEquals(pauseless.segmentCommitEnd(endParams, pauselessDescriptor),
        SegmentCompletionProtocol.RESP_COMMIT_SUCCESS);
    pauselessOrder.verify(pauselessManager).getSegmentZKMetadata(TABLE_NAME, SEGMENT.getSegmentName(), null);
    pauselessOrder.verify(pauselessManager).isExceededMaxSegmentCompletionTime(TABLE_NAME, SEGMENT.getSegmentName(),
        llcTimeMs);
    pauselessOrder.verify(pauselessManager).commitSegmentFile(TABLE_NAME, pauselessDescriptor);
    pauselessOrder.verify(pauselessManager).commitSegmentMetadataToDone(TABLE_NAME, pauselessDescriptor);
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
    SegmentCompletionFSM fsm = createFsm(DEFAULT_PAUSELESS_FSM_SCHEME, segmentManager);
    startNativeCommit(fsm);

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
    SegmentCompletionFSM fsm = createFsm(DEFAULT_FSM_SCHEME, mock(PinotLLCRealtimeSegmentManager.class));
    startNativeCommit(fsm);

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
    SegmentCompletionFSMFactory.registerComposition("test-blocking", BlockingCommitSequencePolicy.INSTANCE,
        participationPolicy);
    SegmentCompletionFSMFactory.registerComposition("test-pauseless", PauselessCommitSequencePolicy.INSTANCE,
        participationPolicy);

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
    SegmentCompletionFSM fsm = createFsm(DEFAULT_PAUSELESS_FSM_SCHEME, segmentManager);
    assertEquals(fsm.getClass(), FakeCustomFSM.class);
    assertEquals(fsm.segmentConsumed(WINNER, WINNING_OFFSET, SegmentCompletionProtocol.REASON_ROW_LIMIT).getStatus(),
        ControllerResponseStatus.COMMIT);
    assertEquals(fsm.segmentCommitStart(commitParams()), SegmentCompletionProtocol.RESP_PROCESSED);
    verify(segmentManager, never()).commitSegmentMetadataToCommitting(anyString(), any());
  }

  private SegmentCompletionFSM createFsm(String scheme, PinotLLCRealtimeSegmentManager segmentManager) {
    return SegmentCompletionFSMFactory.createFSM(scheme, _completionManager, segmentManager, SEGMENT, _metadata);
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

  private static void startNativeCommit(SegmentCompletionFSM fsm) {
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
}
