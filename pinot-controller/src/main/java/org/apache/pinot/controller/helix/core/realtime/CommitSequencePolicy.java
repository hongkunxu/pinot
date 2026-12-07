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


/// Defines the commit sequence and phase-specific rules for blocking and pauseless segment completion.
/// Implementations are stateless and can be shared by FSMs.
/// The FSM invokes the policy while holding its own monitor and owns state changes and protocol responses.
interface CommitSequencePolicy {
  /// Performs the durable work required before the Server may continue the commit.
  void prepareCommitStart(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, SegmentCompletionProtocol.Request.Params params, Logger logger);

  /// Checks the persisted conditions for publishing the verified commit offset.
  boolean validateBeforePublish(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      String segmentName, StreamPartitionMsgOffset offset, StreamPartitionMsgOffsetFactory offsetFactory,
      Logger logger);

  /// Completes the segment metadata after the FSM publishes the file.
  void completeMetadata(PinotLLCRealtimeSegmentManager segmentManager, String realtimeTableName,
      CommittingSegmentDescriptor descriptor);

  /// Determines whether the request can replace the current build deadline and how to handle a rejection.
  BuildTimeExtension evaluateBuildTimeExtension(State state, String instanceId, StreamPartitionMsgOffset offset,
      String winner, StreamPartitionMsgOffset winningOffset, int extraTimeSec, long now, long startTimeMs,
      long currentDeadlineMs);

  /// Determines how to handle a local commit deadline that expires after commit start.
  CommitDeadlineAction onExpiredDeadlineAfterCommitStart();

  /// Determines whether a non-winner at the winning offset can keep its segment before commit end.
  boolean canKeepNonWinnerAfterCommitStart();

  enum CommitDeadlineAction {
    ABORT_AND_HOLD, LOG_AND_CONTINUE
  }

  enum BuildTimeExtensionStatus {
    EXTEND, EXTEND_AND_LOG_IF_LATE, REJECT, ABORT_AND_HOLD, ABORT_AND_FAIL
  }

  record BuildTimeExtension(BuildTimeExtensionStatus status, long deadlineMs) {
  }
}
