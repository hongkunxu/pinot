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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.helix.model.IdealState;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Tests constrained owner placement independently of Controller RPCs, including fixed healthy owners.
public class ReplicateModePartitionAssignmentTest {
  @Test
  public void testThreePartitionsShareThreeReplicaCandidates() {
    Map<Integer, List<String>> candidates = Map.of(0, List.of("A", "B", "C"), 1, List.of("A", "B", "C"),
        2, List.of("A", "B", "C"));
    Map<Integer, String> owners = ReplicateModePartitionAssignment.planOwners(Map.of(), candidates);
    assertEquals(ReplicateModePartitionAssignment.getOwnerCounts(owners), Map.of("A", 1, "B", 1, "C", 1));
  }

  @Test
  public void testAugmentingPathPreservesFixedOwner() {
    Map<Integer, String> original = Map.of(0, "A", 1, "A", 2, "B");
    Map<Integer, List<String>> movable = Map.of(1, List.of("A", "B"), 2, List.of("B", "C"));
    // Moving 1 to B alone would not improve balance; the path 1:A->B, 2:B->C is required.
    assertEquals(ReplicateModePartitionAssignment.planOwners(original, movable), Map.of(0, "A", 1, "B", 2, "C"));
    assertEquals(original, Map.of(0, "A", 1, "A", 2, "B"));
  }

  @Test
  public void testCountsUseOnlyLatestSingletonConsumingAssignment() {
    IdealState idealState = new IdealState("table_REALTIME");
    addSegment(idealState, 0, 0, "A", SegmentStateModel.CONSUMING);
    addSegment(idealState, 0, 1, "B", SegmentStateModel.ONLINE);
    addSegment(idealState, 1, 0, "A", SegmentStateModel.CONSUMING);
    addSegment(idealState, 1, 1, "B", SegmentStateModel.CONSUMING);
    addSegment(idealState, 2, 0, "A", SegmentStateModel.CONSUMING);
    addSegment(idealState, 2, 1, "B", SegmentStateModel.OFFLINE);
    addSegment(idealState, 10_001, 0, "C", SegmentStateModel.CONSUMING);
    String nativeSegment = new LLCSegmentName("table", 3, 0, 0).getSegmentName();
    idealState.setInstanceStateMap(nativeSegment,
        Map.of("A", SegmentStateModel.CONSUMING, "B", SegmentStateModel.CONSUMING));
    idealState.setInstanceStateMap("uploadedSegment", Map.of("D", SegmentStateModel.CONSUMING));

    assertEquals(ReplicateModePartitionAssignment.getCurrentOwners(idealState), Map.of(1, "B", 10_001, "C"));
  }

  @Test
  public void testSingleSelectionUsesLoadAndRotatesTies() {
    assertEquals(ReplicateModePartitionAssignment.selectOwner(0, List.of("A", "B", "C"), Map.of("A", 2)), "B");
    assertEquals(ReplicateModePartitionAssignment.selectOwner(1, List.of("A", "B", "C"), Map.of()), "B");
    assertThrows(IllegalArgumentException.class,
        () -> ReplicateModePartitionAssignment.selectOwner(0, List.of(), Map.of()));
  }

  @Test
  public void testBatchReplacesIneligibleOwnerWithoutMovingHealthyPartitions() {
    Map<Integer, String> owners = Map.of(0, "stopped", 100, "B");
    assertEquals(ReplicateModePartitionAssignment.planOwners(owners, Map.of(0, List.of("B", "C"))),
        Map.of(0, "C", 100, "B"));
    assertThrows(IllegalArgumentException.class,
        () -> ReplicateModePartitionAssignment.planOwners(owners, Map.of(0, List.of())));
  }

  @Test
  public void testSequentialRecoveryBalancesOverlappingCandidatesAndKeepsHealthyOwners() {
    Set<String> eligible = Set.of("B", "C", "D", "E");
    Map<Integer, String> owners = new TreeMap<>(Map.of(0, "A", 1, "A", 2, "A", 100, "E"));
    Map<Integer, List<String>> candidates = Map.of(0, List.of("A", "B", "C"),
        1, List.of("A", "B", "D"), 2, List.of("A", "B", "D"), 100, List.of("B", "E"));
    for (int partition = 0; partition < 3; partition++) {
      List<String> available = candidates.get(partition).stream().filter(eligible::contains).toList();
      String replacement = ReplicateModePartitionAssignment.selectRecoveryOwner(partition, available, owners,
          candidates, eligible, 8);
      owners.put(partition, replacement);
      assertEquals(owners.get(100), "E");
    }
    assertEquals(ReplicateModePartitionAssignment.getOwnerCounts(owners), Map.of("B", 1, "C", 1, "D", 1, "E", 1));
  }

  @Test
  public void testRecoverySkipsUnavailablePartitionsWithoutEligibleCandidates() {
    Map<Integer, String> owners = Map.of(0, "stopped", 1, "stopped", 2, "stopped", 100, "A");
    Map<Integer, List<String>> candidates = Map.of(0, List.of("A", "B"), 1, List.of("stopped"));
    assertEquals(ReplicateModePartitionAssignment.selectRecoveryOwner(0, List.of("A", "B"), owners,
        candidates, Set.of("A", "B"), 8), "B");
    assertEquals(owners, Map.of(0, "stopped", 1, "stopped", 2, "stopped", 100, "A"));
  }

  @DataProvider
  public Object[][] candidateGraphs() {
    return new Object[][]{
        {Map.of(0, List.of("A", "B"), 1, List.of("A", "C"), 2, List.of("A", "C")), Map.of()},
        {Map.of(0, List.of("A"), 1, List.of("A", "B"), 2, List.of("B", "C"),
            3, List.of("A", "C")), Map.of(100, "A", 101, "D")},
        {Map.of(0, List.of("A", "B"), 1, List.of("B", "C"), 2, List.of("C", "D"),
            3, List.of("D"), 4, List.of("A")), Map.of(100, "D", 101, "D")},
        {Map.of(0, List.of("A", "B")), Map.of(100, "A", 101, "A")},
        {Map.of(), Map.of()}
    };
  }

  @Test(dataProvider = "candidateGraphs")
  public void testBatchMatchesExhaustiveOptimum(Map<Integer, List<String>> candidates,
      Map<Integer, String> fixedOwners) {
    List<Map<Integer, String>> feasible = new ArrayList<>();
    enumerate(candidates.keySet().stream().sorted().toList(), candidates, 0, new TreeMap<>(fixedOwners), feasible);
    int optimum = feasible.stream().mapToInt(ReplicateModePartitionAssignmentTest::squaredLoad).min().orElseThrow();
    Map<Integer, String> initial = ReplicateModePartitionAssignment.planOwners(fixedOwners, candidates);
    assertEquals(squaredLoad(initial), optimum);
    for (Map<Integer, String> original : feasible) {
      Map<Integer, String> before = Map.copyOf(original);
      Map<Integer, String> balanced = ReplicateModePartitionAssignment.planOwners(original, candidates);
      assertEquals(squaredLoad(balanced), optimum, "Non-optimal balance from " + original);
      fixedOwners.forEach((partition, owner) -> assertEquals(balanced.get(partition), owner));
      candidates.forEach((partition, eligible) -> assertTrue(eligible.contains(balanced.get(partition))));
      assertEquals(original, before, "Planning must not mutate its input snapshot");
      if (squaredLoad(original) == optimum) {
        assertEquals(balanced, original, "An optimal assignment must not churn its owners");
      }
      assertEquals(ReplicateModePartitionAssignment.planOwners(balanced, candidates), balanced);
    }
  }

  private static void enumerate(List<Integer> partitions, Map<Integer, List<String>> candidates, int index,
      Map<Integer, String> current, List<Map<Integer, String>> assignments) {
    if (index == partitions.size()) {
      assignments.add(Map.copyOf(current));
      return;
    }
    int partition = partitions.get(index);
    for (String server : candidates.get(partition)) {
      current.put(partition, server);
      enumerate(partitions, candidates, index + 1, current, assignments);
    }
    current.remove(partition);
  }

  private static int squaredLoad(Map<Integer, String> owners) {
    return ReplicateModePartitionAssignment.getOwnerCounts(owners).values().stream()
        .mapToInt(count -> count * count).sum();
  }

  private static void addSegment(IdealState idealState, int partition, int sequence, String owner, String state) {
    idealState.setInstanceStateMap(new LLCSegmentName("table", partition, sequence, 0).getSegmentName(),
        Map.of(owner, state));
  }
}
