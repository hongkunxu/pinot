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
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;


/// Determines how many replicas can participate in segment completion, who wins, and which requests can proceed.
/// A scheme can share its policy across concurrent FSMs, so implementations must be thread-safe.
@FunctionalInterface
interface CommitParticipationPolicy {
  CommitParticipationPolicy BY_REPLICA_OFFSET = CommitParticipationPolicy::selectByReplicaOffset;

  /// Returns the selected committer and boundary offset, or null to wait for more reports.
  /// The reported offsets are a read-only view valid for the duration of this call.
  @Nullable
  CommitterSelection selectCommitter(String reportingInstance, String stopReason,
      Map<String, StreamPartitionMsgOffset> offsets, int expectedReportCount, boolean selectionDeadlineExceeded);

  /// Returns the number of replicas expected to report before accounting for stopped replicas.
  default int reportingReplicaCount(int replicationFactor) {
    return replicationFactor;
  }

  /// Checks the caller before the FSM processes the commit start in its current state.
  default boolean allowsCommitStart(String requester, @Nullable String winner) {
    return true;
  }

  /// Checks the caller and offset before the sequence policy evaluates the requested extension.
  default boolean allowsBuildTimeExtension(String requester, StreamPartitionMsgOffset offset, @Nullable String winner,
      @Nullable StreamPartitionMsgOffset winningOffset) {
    return true;
  }

  /// Checks participation before the FSM validates the commit end phase.
  /// Evaluate the accepted-attempt check during this call only if the policy needs it.
  default CommitEndDecision checkCommitEnd(boolean excluded, BooleanSupplier matchesAcceptedAttempt) {
    return excluded ? CommitEndDecision.REJECT_AND_ABORT : CommitEndDecision.CONTINUE;
  }

  @Nullable
  private static CommitterSelection selectByReplicaOffset(String reportingInstance, String stopReason,
      Map<String, StreamPartitionMsgOffset> offsets, int expectedReportCount, boolean selectionDeadlineExceeded) {
    if ((SegmentCompletionProtocol.REASON_ROW_LIMIT.equals(stopReason)
        || SegmentCompletionProtocol.REASON_END_OF_PARTITION_GROUP.equals(stopReason)) && offsets.size() == 1) {
      return new CommitterSelection(reportingInstance, offsets.get(reportingInstance));
    }
    if (!selectionDeadlineExceeded && offsets.size() != expectedReportCount) {
      return null;
    }

    StreamPartitionMsgOffset maxOffset = null;
    String winner = null;
    for (Map.Entry<String, StreamPartitionMsgOffset> entry : offsets.entrySet()) {
      if (maxOffset == null || entry.getValue().compareTo(maxOffset) > 0) {
        maxOffset = entry.getValue();
        winner = entry.getKey();
      }
    }
    // Prefer the current reporter on a tie while keeping the first maximum offset as the boundary.
    if (offsets.get(reportingInstance).compareTo(maxOffset) == 0) {
      winner = reportingInstance;
    }
    return new CommitterSelection(winner, maxOffset);
  }

  enum CommitEndDecision {
    CONTINUE, REJECT, REJECT_AND_ABORT
  }

  /// The selected reporter and the offset used as the completion boundary.
  record CommitterSelection(String instanceId, StreamPartitionMsgOffset offset) {
  }
}
