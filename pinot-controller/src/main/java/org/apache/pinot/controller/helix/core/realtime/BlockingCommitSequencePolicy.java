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

import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.controller.helix.core.realtime.BaseSegmentCompletionFSM.State;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffsetFactory;
import org.slf4j.Logger;


/// Completes publication before assigning the next consuming segment.
final class BlockingCommitSequencePolicy implements CommitSequencePolicy {
  static final BlockingCommitSequencePolicy INSTANCE = new BlockingCommitSequencePolicy();

  private BlockingCommitSequencePolicy() {
  }

  @Override
  public void prepareCommitStart(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, SegmentCompletionProtocol.Request.Params params, Logger logger) {
    // Rollover is part of the metadata commit after publication.
  }

  @Override
  public boolean validateBeforePublish(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, StreamPartitionMsgOffset offset, StreamPartitionMsgOffsetFactory offsetFactory,
      Logger logger) {
    return true;
  }

  @Override
  public void completeMetadata(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      CommittingSegmentDescriptor descriptor) {
    segmentManager.commitSegmentMetadata(realtimeTableName, descriptor);
  }

  @Override
  public BuildTimeExtension evaluateBuildTimeExtension(State state, String instanceId, StreamPartitionMsgOffset offset,
      String winner, StreamPartitionMsgOffset winningOffset, int extraTimeSec, long now, long startTimeMs,
      long currentDeadlineMs) {
    if (state != State.COMMITTER_NOTIFIED) {
      return new BuildTimeExtension(BuildTimeExtensionStatus.REJECT, 0);
    }
    if (now > currentDeadlineMs) {
      return new BuildTimeExtension(BuildTimeExtensionStatus.ABORT_AND_HOLD, 0);
    }
    long deadlineMs = now + extraTimeSec * 1000;
    BuildTimeExtensionStatus status =
        deadlineMs > startTimeMs + SegmentCompletionManager.getMaxCommitTimeForAllSegmentsSeconds() * 1000L
            ? BuildTimeExtensionStatus.ABORT_AND_FAIL : BuildTimeExtensionStatus.EXTEND;
    return new BuildTimeExtension(status, deadlineMs);
  }

  @Override
  public CommitDeadlineAction onExpiredDeadlineAfterCommitStart() {
    return CommitDeadlineAction.ABORT_AND_HOLD;
  }

  @Override
  public boolean canKeepNonWinnerAfterCommitStart() {
    return false;
  }
}
