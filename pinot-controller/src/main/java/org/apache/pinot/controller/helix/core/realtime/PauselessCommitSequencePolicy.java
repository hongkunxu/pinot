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

import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.controller.helix.core.realtime.BaseSegmentCompletionFSM.State;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffsetFactory;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.slf4j.Logger;


/// Assigns the next consumer as part of commit start and completes publication of the old segment at commit end.
final class PauselessCommitSequencePolicy implements CommitSequencePolicy {
  static final PauselessCommitSequencePolicy INSTANCE = new PauselessCommitSequencePolicy();

  private PauselessCommitSequencePolicy() {
  }

  @Override
  public void prepareCommitStart(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, SegmentCompletionProtocol.Request.Params params, Logger logger) {
    CommittingSegmentDescriptor descriptor = CommittingSegmentDescriptor.fromSegmentCompletionReqParams(params);
    logger.info("Starting to commit changes to ZK and ideal state for the segment:{} during pauseless ingestion as the "
        + "leader has been selected", segmentName);
    segmentManager.commitSegmentMetadataToCommitting(realtimeTableName, descriptor);
  }

  /// Validate before moving the file. The validation manager may have already published a replacement.
  @Override
  public boolean validateBeforePublish(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, StreamPartitionMsgOffset offset, StreamPartitionMsgOffsetFactory offsetFactory,
      Logger logger) {
    try {
      SegmentZKMetadata metadata = segmentManager.getSegmentZKMetadata(realtimeTableName, segmentName, null);
      String endOffset = metadata.getEndOffset();
      if (metadata.getStatus() != Status.COMMITTING || endOffset == null
          || offsetFactory.create(endOffset).compareTo(offset) != 0) {
        logger.warn("Rejecting commit end of segment: {} at offset: {}, segment ZK status: {}, end offset: {}",
            segmentName, offset, metadata.getStatus(), endOffset);
        return false;
      }
      if (segmentManager.isExceededMaxSegmentCompletionTime(realtimeTableName, segmentName,
          segmentManager.getCurrentTimeMs())) {
        logger.warn("Rejecting commit end of segment: {} after the max segment completion time", segmentName);
        return false;
      }
    } catch (Exception e) {
      logger.error("Caught exception while checking segment ZK metadata before the commit end of segment: {}",
          segmentName, e);
      return false;
    }
    return true;
  }

  @Override
  public void completeMetadata(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      CommittingSegmentDescriptor descriptor) {
    segmentManager.commitSegmentMetadataToDone(realtimeTableName, descriptor);
  }

  @Override
  public BuildTimeExtension evaluateBuildTimeExtension(State state, String instanceId, StreamPartitionMsgOffset offset,
      String winner, StreamPartitionMsgOffset winningOffset, int extraTimeSec, long now, long startTimeMs,
      long currentDeadlineMs) {
    if (state != State.COMMITTER_UPLOADING || !instanceId.equals(winner) || offset.compareTo(winningOffset) != 0) {
      return new BuildTimeExtension(BuildTimeExtensionStatus.REJECT, 0);
    }
    return new BuildTimeExtension(BuildTimeExtensionStatus.EXTEND_AND_LOG_IF_LATE, now + extraTimeSec * 1000L);
  }

  @Override
  public CommitDeadlineAction onExpiredDeadlineAfterCommitStart() {
    // Once commit start has fixed the range, the durable completion window governs publication.
    return CommitDeadlineAction.LOG_AND_CONTINUE;
  }

  @Override
  public boolean canKeepNonWinnerAfterCommitStart() {
    return true;
  }
}
