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

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.helix.HelixManager;
import org.apache.helix.model.IdealState;
import org.apache.pinot.common.assignment.ReplicateModeAssignmentUtils;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.helix.core.assignment.segment.SegmentAssignment;
import org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;


/// Verifies the Controller integrates native replica candidates with balanced singleton consuming assignments.
public class ReplicateModeConsumingAssignmentTest {
  private static final String TABLE = "assignment_REALTIME";
  private static final List<String> CANDIDATES = List.of("C", "A", "B");

  private PinotHelixResourceManager _resourceManager;
  private PinotLLCRealtimeSegmentManager _manager;
  private SegmentAssignment _assignment;
  private IdealState _idealState;

  @BeforeMethod
  public void setUp() {
    _resourceManager = mock(PinotHelixResourceManager.class);
    when(_resourceManager.getHelixZkManager()).thenReturn(mock(HelixManager.class));
    when(_resourceManager.getHelixClusterName()).thenReturn("assignmentCluster");
    _manager = spy(new PinotLLCRealtimeSegmentManager(_resourceManager, new ControllerConf(),
        mock(ControllerMetrics.class)));
    doReturn(Set.of("A", "B", "C")).when(_manager).getEligibleReplicateInstances();
    _idealState = new IdealState(TABLE);
    _idealState.getRecord().setBooleanField(Realtime.REPLICATE_MODE_ROUTING, true);
    _assignment = mock(SegmentAssignment.class);
    when(_assignment.assignSegment(anyString(), eq(_idealState), anyMap())).thenReturn(CANDIDATES);
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown() {
    if (_manager != null) {
      _manager.stop();
    }
  }

  @Test
  public void testEnablingModeBalancesSuccessorsOfNativeThreeReplicaSegments() {
    for (int partition = 0; partition < 3; partition++) {
      _idealState.setInstanceStateMap(segment(partition, 0), Map.of("A", SegmentStateModel.CONSUMING,
          "B", SegmentStateModel.CONSUMING, "C", SegmentStateModel.CONSUMING));
    }

    for (int partition = 0; partition < 3; partition++) {
      rollOver(partition);
      assertEquals(_idealState.getInstanceStateMap(segment(partition, 0)),
          Map.of("A", SegmentStateModel.ONLINE, "B", SegmentStateModel.ONLINE, "C", SegmentStateModel.ONLINE));
      assertEquals(_idealState.getInstanceStateMap(segment(partition, 1)).size(), 1);
      assertEquals(ReplicateModeAssignmentUtils.getReplicas(_idealState, partition), List.of("A", "B", "C"));
    }

    assertEquals(ReplicateModePartitionAssignment.getOwnerCounts(
        ReplicateModePartitionAssignment.getCurrentOwners(_idealState)), Map.of("A", 1, "B", 1, "C", 1));
  }

  @Test
  public void testSingletonRolloverRetainsOwnerWhenOtherCandidatesAreLessLoaded() {
    for (int partition = 0; partition < 3; partition++) {
      _idealState.setInstanceStateMap(segment(partition, 0), Map.of("A", SegmentStateModel.CONSUMING));
    }

    rollOver(0);

    assertEquals(_idealState.getInstanceStateMap(segment(0, 1)), Map.of("A", SegmentStateModel.CONSUMING));
    assertEquals(ReplicateModeAssignmentUtils.getReplicas(_idealState, 0), List.of("A", "B", "C"));
    assertEquals(ReplicateModePartitionAssignment.getCurrentOwners(_idealState), Map.of(0, "A", 1, "A", 2, "A"));
  }

  @Test
  public void testUnavailableFollowersRemainInPersistedCandidates() {
    doReturn(Set.of("A")).when(_manager).getEligibleReplicateInstances();
    _idealState.setInstanceStateMap(segment(0, 0), Map.of("A", SegmentStateModel.CONSUMING));

    rollOver(0);

    assertEquals(_idealState.getInstanceStateMap(segment(0, 1)), Map.of("A", SegmentStateModel.CONSUMING));
    assertEquals(ReplicateModeAssignmentUtils.getReplicas(_idealState, 0), List.of("A", "B", "C"));
  }

  private void rollOver(int partition) {
    String successor = segment(partition, 1);
    SegmentZKMetadata metadata = new SegmentZKMetadata(successor);
    metadata.setReplicateMode(true);
    when(_resourceManager.getSegmentZKMetadata(TABLE, successor)).thenReturn(metadata);
    _manager.updateInstanceStatesForNewConsumingSegment(_idealState, segment(partition, 0), successor,
        _assignment, Map.of());
  }

  private static String segment(int partition, int sequence) {
    return new LLCSegmentName("assignment", partition, sequence, 0).getSegmentName();
  }
}
