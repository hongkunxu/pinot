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
package org.apache.pinot.common.assignment;

import com.google.common.base.Preconditions;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.apache.helix.model.IdealState;


/// Persists complete replicate-mode replica candidates in auxiliary IdealState list fields. The consuming segment's
/// singleton assignment remains the authority for its owner; candidate membership does not imply liveness or readiness.
/// Callers must persist candidate changes together with segment assignments in a version-checked IdealState update.
/// These helpers do not synchronize access to the supplied IdealState. Non-numeric keys are independent of the native
/// partition-pinned assignment, so ordinary table rebalance does not remove them.
public final class ReplicateModeAssignmentUtils {
  private static final String REPLICAS_KEY_PREFIX = "replicateMode.replicas.";

  private ReplicateModeAssignmentUtils() {
  }

  /// Returns a detached immutable candidate list, or an empty list when the partition has no recorded candidates.
  public static List<String> getReplicas(IdealState idealState, int partitionId) {
    List<String> replicas = idealState.getRecord().getListField(REPLICAS_KEY_PREFIX + partitionId);
    return replicas != null ? List.copyOf(replicas) : List.of();
  }

  /// Records the latest complete native replica targets in deterministic order. An existing owner can temporarily
  /// remain outside new targets until rollover or an explicit handoff applies the placement change.
  public static void setReplicas(IdealState idealState, int partitionId, Collection<String> replicas) {
    Preconditions.checkArgument(partitionId >= 0, "Invalid partition id: %s", partitionId);
    Preconditions.checkArgument(!replicas.isEmpty(), "No replica candidates for partition: %s", partitionId);
    Preconditions.checkArgument(replicas.stream().noneMatch(Objects::isNull),
        "Replica candidates must not contain null");
    Preconditions.checkArgument(new HashSet<>(replicas).size() == replicas.size(),
        "Replica candidates must be distinct");
    idealState.getRecord().setListField(REPLICAS_KEY_PREFIX + partitionId,
        PartitionAssignmentUtils.toInstanceList(replicas));
  }

  /// Returns a detached candidate snapshot keyed by Pinot partition id, including the stream index when applicable.
  public static Map<Integer, List<String>> getReplicasByPartition(IdealState idealState) {
    Map<Integer, List<String>> replicas = new TreeMap<>();
    idealState.getRecord().getListFields().forEach((key, instances) -> {
      if (key.startsWith(REPLICAS_KEY_PREFIX)) {
        try {
          int partitionId = Integer.parseInt(key.substring(REPLICAS_KEY_PREFIX.length()));
          if (partitionId >= 0) {
            replicas.put(partitionId, List.copyOf(instances));
          }
        } catch (NumberFormatException e) {
          // Ignore auxiliary keys that do not identify a partition.
        }
      }
    });
    return replicas;
  }

  /// Includes followers with no segment assignment. A temporarily unavailable instance remains a recorded candidate.
  public static Set<String> getAllInstances(IdealState idealState) {
    Set<String> instances = new HashSet<>();
    getReplicasByPartition(idealState).values().forEach(instances::addAll);
    return instances;
  }

  public static void removeReplicas(IdealState idealState, int partitionId) {
    idealState.getRecord().getListFields().remove(REPLICAS_KEY_PREFIX + partitionId);
  }
}
