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
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;


/// Admits requests for the single consuming replica in replicate mode. This policy is stateless and thread-safe.
final class ReplicateCommitParticipationPolicy implements CommitParticipationPolicy {
  static final ReplicateCommitParticipationPolicy INSTANCE = new ReplicateCommitParticipationPolicy();

  private ReplicateCommitParticipationPolicy() {
  }

  @Override
  public int reportingReplicaCount(int replicationFactor) {
    return 1;
  }

  @Override
  @Nullable
  public CommitterSelection selectCommitter(String reportingInstance, String stopReason,
      Map<String, StreamPartitionMsgOffset> offsets, int expectedReportCount, boolean selectionDeadlineExceeded) {
    return BY_REPLICA_OFFSET.selectCommitter(reportingInstance, stopReason, offsets, expectedReportCount,
        selectionDeadlineExceeded);
  }

  @Override
  public boolean allowsCommitStart(String requester, @Nullable String winner) {
    return winner == null || requester.equals(winner);
  }

  @Override
  public boolean allowsBuildTimeExtension(String requester, StreamPartitionMsgOffset offset, @Nullable String winner,
      @Nullable StreamPartitionMsgOffset winningOffset) {
    return requester.equals(winner) && winningOffset != null && offset.compareTo(winningOffset) == 0;
  }

  @Override
  public CommitEndDecision checkCommitEnd(boolean excluded, BooleanSupplier matchesAcceptedAttempt) {
    // A stopped committer can still finish its accepted attempt.
    return matchesAcceptedAttempt.getAsBoolean() ? CommitEndDecision.CONTINUE : CommitEndDecision.REJECT;
  }
}
