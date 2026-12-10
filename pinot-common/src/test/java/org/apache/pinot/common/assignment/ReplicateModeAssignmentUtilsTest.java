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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.helix.model.IdealState;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordSerializer;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Verifies durable candidates remain independent of native segment and partition-pinned assignments.
public class ReplicateModeAssignmentUtilsTest {
  @Test
  public void testCandidatesSurvivePersistenceAndNativePartitionCleanup() {
    IdealState idealState = new IdealState("table_REALTIME");
    idealState.setInstanceStateMap("segment", Map.of("B", "CONSUMING"));
    idealState.getRecord().setListField("pendingWork", List.of("segment"));
    PartitionAssignmentUtils.setInstances(idealState, 0, List.of("native"));
    assertTrue(ReplicateModeAssignmentUtils.getReplicas(idealState, 0).isEmpty());
    List<String> candidates = new ArrayList<>(List.of("C", "A", "B"));
    ReplicateModeAssignmentUtils.setReplicas(idealState, 0, candidates);
    ReplicateModeAssignmentUtils.setReplicas(idealState, 10_001, List.of("D", "B"));
    candidates.clear();

    ZNRecordSerializer serializer = new ZNRecordSerializer();
    IdealState restored =
        new IdealState((ZNRecord) serializer.deserialize(serializer.serialize(idealState.getRecord())));
    assertEquals(ReplicateModeAssignmentUtils.getReplicasByPartition(restored),
        Map.of(0, List.of("A", "B", "C"), 10_001, List.of("B", "D")));
    assertEquals(ReplicateModeAssignmentUtils.getAllInstances(restored), Set.of("A", "B", "C", "D"));
    assertEquals(restored.getInstanceStateMap("segment"), Map.of("B", "CONSUMING"));
    assertTrue(restored.getRecord().getSimpleFields().keySet().stream()
        .noneMatch(key -> key.startsWith("replicateMode.leader.")), "Do not persist a second leader authority");

    PartitionAssignmentUtils.setPartitionAssignment(restored, Map.of());
    assertEquals(ReplicateModeAssignmentUtils.getReplicas(restored, 0), List.of("A", "B", "C"));
    assertEquals(restored.getRecord().getListField("pendingWork"), List.of("segment"));
    assertThrows(UnsupportedOperationException.class,
        () -> ReplicateModeAssignmentUtils.getReplicas(restored, 0).clear());

    ReplicateModeAssignmentUtils.removeReplicas(restored, 0);
    assertTrue(ReplicateModeAssignmentUtils.getReplicas(restored, 0).isEmpty());
    assertEquals(ReplicateModeAssignmentUtils.getAllInstances(restored), Set.of("B", "D"));
  }

  @Test
  public void testRejectInvalidCandidatesAndIgnoreUnrelatedKeys() {
    IdealState idealState = new IdealState("table_REALTIME");
    assertThrows(IllegalArgumentException.class,
        () -> ReplicateModeAssignmentUtils.setReplicas(idealState, -1, List.of("A")));
    assertThrows(IllegalArgumentException.class,
        () -> ReplicateModeAssignmentUtils.setReplicas(idealState, 0, List.of()));
    assertThrows(IllegalArgumentException.class,
        () -> ReplicateModeAssignmentUtils.setReplicas(idealState, 0, List.of("A", "A")));
    idealState.getRecord().setListField("replicateMode.replicas.invalid", List.of("invalid"));
    idealState.getRecord().setListField("replicateMode.replicas.-1", List.of("negative"));
    assertTrue(ReplicateModeAssignmentUtils.getAllInstances(idealState).isEmpty());
  }
}
