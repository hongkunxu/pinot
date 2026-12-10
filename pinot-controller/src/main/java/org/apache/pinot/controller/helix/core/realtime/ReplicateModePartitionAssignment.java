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

import com.google.common.base.Preconditions;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.helix.model.IdealState;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;


/// Plans consuming owners inside caller-provided eligible replica candidates. Healthy owners outside a planned batch
/// are fixed; only new or explicitly movable partitions participate in balancing. All planning state is local, and
/// inputs are not modified. Callers must provide stable snapshots and replan after a version-checked write conflicts.
public final class ReplicateModePartitionAssignment {
  private ReplicateModePartitionAssignment() {
  }

  /// Builds an owner snapshot once per IdealState read. Only the latest LLC segment of each partition can count as
  /// an active consumer, and only when its assignment is singleton CONSUMING. Older consuming entries are ignored even
  /// when the latest segment is ONLINE or OFFLINE; paused partitions and frozen ranges contribute no active owner.
  public static Map<Integer, String> getCurrentOwners(IdealState idealState) {
    Map<Integer, LLCSegmentName> latest = new HashMap<>();
    Map<Integer, String> owners = new TreeMap<>();
    idealState.getRecord().getMapFields().forEach((segment, states) -> {
      LLCSegmentName name = LLCSegmentName.of(segment);
      if (name == null) {
        return;
      }
      int partition = name.getPartitionGroupId();
      LLCSegmentName previous = latest.get(partition);
      if (previous == null || name.getSequenceNumber() > previous.getSequenceNumber()
          || (name.getSequenceNumber() == previous.getSequenceNumber()
          && name.getCreationTime().compareTo(previous.getCreationTime()) > 0)) {
        latest.put(partition, name);
        owners.remove(partition);
        if (states.size() == 1 && states.containsValue(SegmentStateModel.CONSUMING)) {
          owners.put(partition, states.keySet().iterator().next());
        }
      }
    });
    return owners;
  }

  public static Map<String, Integer> getOwnerCounts(Map<Integer, String> owners) {
    Map<String, Integer> counts = new HashMap<>();
    owners.values().forEach(server -> counts.merge(server, 1, Integer::sum));
    return counts;
  }

  /// Selects the least loaded eligible candidate in O(R), rotating ties across partitions. Normal rollover callers
  /// should retain their healthy incumbent instead of requesting a new selection. An empty candidate list throws
  /// IllegalArgumentException; callers must handle the absence of an eligible replacement before selecting an owner.
  public static String selectOwner(int partition, List<String> candidates, Map<String, Integer> counts) {
    Preconditions.checkArgument(!candidates.isEmpty(), "No eligible candidates for partition: %s", partition);
    int start = Math.floorMod(partition, candidates.size());
    String selected = candidates.get(start);
    int minimum = counts.getOrDefault(selected, 0);
    for (int i = 1; i < candidates.size(); i++) {
      String candidate = candidates.get((start + i) % candidates.size());
      int count = counts.getOrDefault(candidate, 0);
      if (count < minimum) {
        selected = candidate;
        minimum = count;
      }
    }
    return selected;
  }

  /// Plans the requested replacement together with a bounded batch of other unavailable owners. Joint planning
  /// avoids stranding a constrained partition through an earlier greedy choice; healthy owners remain fixed.
  public static String selectRecoveryOwner(int partition, List<String> eligibleForCurrent,
      Map<Integer, String> currentOwners, Map<Integer, List<String>> recordedCandidates, Set<String> eligible,
      int batchLimit) {
    Preconditions.checkArgument(batchLimit > 0, "Recovery batch limit must be positive");
    Map<Integer, List<String>> movable = new TreeMap<>();
    movable.put(partition, eligibleForCurrent);
    for (Map.Entry<Integer, String> entry : new TreeMap<>(currentOwners).entrySet()) {
      if (movable.size() >= batchLimit) {
        break;
      }
      if (entry.getKey() == partition || eligible.contains(entry.getValue())) {
        continue;
      }
      List<String> available = recordedCandidates.getOrDefault(entry.getKey(), List.of()).stream()
          .filter(eligible::contains).toList();
      if (!available.isEmpty()) {
        movable.put(entry.getKey(), available);
      }
    }
    return planOwners(currentOwners, movable).get(partition);
  }

  /// Plans a batch before its owners start consuming. Partitions absent from eligibleCandidates are fixed but count
  /// toward load. Existing eligible owners are retained unless an augmenting path strictly improves load balance;
  /// merely moving a healthy owner to break a tie is avoided. The returned snapshot includes the fixed owners.
  public static Map<Integer, String> planOwners(Map<Integer, String> currentOwners,
      Map<Integer, List<String>> eligibleCandidates) {
    Map<Integer, String> owners = new TreeMap<>(currentOwners);
    Map<Integer, List<String>> candidates = new TreeMap<>();
    eligibleCandidates.forEach((partition, eligible) -> {
      Preconditions.checkArgument(!eligible.isEmpty(), "No eligible candidates for partition: %s", partition);
      candidates.put(partition, List.copyOf(new TreeSet<>(eligible)));
      String incumbent = owners.get(partition);
      if (incumbent == null || !eligible.contains(incumbent)) {
        owners.remove(partition);
      }
    });
    Map<String, Integer> counts = getOwnerCounts(owners);
    candidates.forEach((partition, eligible) -> {
      if (!owners.containsKey(partition)) {
        String selected = selectOwner(partition, eligible, counts);
        owners.put(partition, selected);
        counts.merge(selected, 1, Integer::sum);
      }
    });
    Map<String, Set<Integer>> ownedPartitions = new HashMap<>();
    Set<String> allServers = new TreeSet<>(counts.keySet());
    candidates.forEach((partition, eligible) -> {
      allServers.addAll(eligible);
      ownedPartitions.computeIfAbsent(owners.get(partition), ignored -> new TreeSet<>()).add(partition);
    });
    List<String> serverOrder = new ArrayList<>(allServers);
    while (true) {
      serverOrder.sort(Comparator.comparingInt((String server) -> counts.getOrDefault(server, 0)).reversed()
          .thenComparing(Comparator.naturalOrder()));
      boolean improved = false;
      for (String source : serverOrder) {
        if (counts.getOrDefault(source, 0) < 2) {
          break;
        }
        List<Move> path = findPath(source, counts, ownedPartitions, candidates);
        if (path.isEmpty()) {
          continue;
        }
        for (Move move : path) {
          owners.put(move.partition(), move.to());
          ownedPartitions.get(move.from()).remove(move.partition());
          ownedPartitions.computeIfAbsent(move.to(), ignored -> new TreeSet<>()).add(move.partition());
        }
        counts.merge(source, -1, Integer::sum);
        counts.merge(path.getFirst().to(), 1, Integer::sum);
        improved = true;
        break;
      }
      if (!improved) {
        return owners;
      }
    }
  }

  /// Visits reachable Servers and their movable partitions once per search. Intermediate loads stay unchanged;
  /// transferring from a source to a reachable Server with at least two fewer owners reduces the squared load sum.
  private static List<Move> findPath(String source, Map<String, Integer> counts,
      Map<String, Set<Integer>> ownedPartitions, Map<Integer, List<String>> candidates) {
    Queue<String> pending = new ArrayDeque<>();
    Set<String> visited = new HashSet<>();
    Map<String, Move> previous = new HashMap<>();
    pending.add(source);
    visited.add(source);
    int sourceLoad = counts.get(source);
    while (!pending.isEmpty()) {
      String owner = pending.remove();
      for (int partition : ownedPartitions.getOrDefault(owner, Set.of())) {
        for (String candidate : candidates.get(partition)) {
          if (!visited.add(candidate)) {
            continue;
          }
          previous.put(candidate, new Move(partition, owner, candidate));
          if (sourceLoad - counts.getOrDefault(candidate, 0) >= 2) {
            List<Move> path = new ArrayList<>();
            String cursor = candidate;
            while (!cursor.equals(source)) {
              Move move = previous.get(cursor);
              path.add(move);
              cursor = move.from();
            }
            return path;
          }
          pending.add(candidate);
        }
      }
    }
    return List.of();
  }

  private record Move(int partition, String from, String to) {
  }
}
