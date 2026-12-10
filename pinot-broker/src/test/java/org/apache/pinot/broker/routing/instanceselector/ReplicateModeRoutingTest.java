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
package org.apache.pinot.broker.routing.instanceselector;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.BrokerMetrics;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.core.transport.ServerInstance;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.CONSUMING;
import static org.apache.pinot.spi.utils.CommonConstants.Helix.StateModel.SegmentStateModel.ONLINE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;


/// Exercises the snapshot used by Broker routing during replicate-mode segment completion.
public class ReplicateModeRoutingTest {
  private static final String TABLE = "testTable_REALTIME";
  private static final String A = "Server_a_1234";
  private static final String B = "Server_b_1234";
  private static final String C = "Server_c_1234";
  private static final Set<String> SERVERS = Set.of(A, B, C);
  private static final long NOW_MS = 1_000_000L;

  private final Map<String, ZNRecord> _metadata = new HashMap<>();
  private IdealState _idealState;
  private ExternalView _externalView;
  private ZkHelixPropertyStore<ZNRecord> _propertyStore;

  @BeforeMethod
  @SuppressWarnings("unchecked")
  public void setUp() {
    _metadata.clear();
    _idealState = new IdealState(TABLE);
    _idealState.getRecord().setBooleanField(Realtime.REPLICATE_MODE_ROUTING, true);
    _externalView = new ExternalView(TABLE);
    _propertyStore = mock(ZkHelixPropertyStore.class);
    when(_propertyStore.get(anyList(), any(), anyInt(), anyBoolean())).thenAnswer(invocation -> {
      List<String> paths = invocation.getArgument(0);
      List<ZNRecord> records = new ArrayList<>(paths.size());
      for (String path : paths) {
        records.add(_metadata.get(path.substring(path.lastIndexOf('/') + 1)));
      }
      return records;
    });
  }

  @DataProvider
  public Object[] selectorTypes() {
    return new Object[]{"balanced", "replicaGroup", "strictReplicaGroup"};
  }

  @Test(dataProvider = "selectorTypes")
  public void testRolloverRetiresPredecessorAndKeepsSuccessorOptional(String type) {
    String predecessor = new LLCSegmentName("testTable", 0, 0, NOW_MS).getSegmentName();
    String successor = new LLCSegmentName("testTable", 0, 1, NOW_MS).getSegmentName();
    saveMode(predecessor, true);
    saveMode(successor, true);
    _idealState.setInstanceStateMap(predecessor, Map.of(A, CONSUMING));
    BaseInstanceSelector selector = initSelector(type);
    assertEquals(selector.selectOnAllInstances(List.of(predecessor)).getOptionalSegments(), List.of(predecessor));

    _idealState.setInstanceStateMap(predecessor, Map.of(A, ONLINE));
    _externalView.setStateMap(predecessor, Map.of(A, CONSUMING));
    _idealState.setInstanceStateMap(successor, Map.of(A, CONSUMING));
    refresh(selector);
    assertEquals(selector.selectOnAllInstances(List.of(predecessor, successor)).getOptionalSegments(),
        List.of(successor));
    assertEquals(selector.select(new BrokerRequest(), List.of(predecessor), 0).getUnavailableSegments(),
        List.of(predecessor));
    assertEquals(initSelector(type).select(new BrokerRequest(), List.of(predecessor), 0).getUnavailableSegments(),
        List.of(predecessor));
  }

  @Test(dataProvider = "selectorTypes")
  public void testBrokerRestartRejectsStaleConsumingFormerOwnerDuringFanout(String type) {
    String segment = new LLCSegmentName("testTable", 0, 0, NOW_MS).getSegmentName();
    saveMode(segment, true);
    _idealState.setInstanceStateMap(segment, Map.of(A, ONLINE, B, ONLINE, C, ONLINE));
    _externalView.setStateMap(segment, Map.of(A, CONSUMING, B, ONLINE));
    BaseInstanceSelector selector = initSelector(type);
    assertReadyReplica(selector, segment, B);
    assertFalse(selector.hasPendingSegmentMetadata());
  }

  @Test(dataProvider = "selectorTypes")
  public void testUnresolvedModeRequiresReadinessAndCanRecoverNativeRouting(String type) {
    String segment = new LLCSegmentName("testTable", 0, 0, NOW_MS).getSegmentName();
    _idealState.setInstanceStateMap(segment, Map.of(A, ONLINE));
    _externalView.setStateMap(segment, Map.of(A, CONSUMING));
    BaseInstanceSelector selector = initSelector(type);
    assertTrue(selector.hasPendingSegmentMetadata());
    assertEquals(selector.select(new BrokerRequest(), List.of(segment), 0).getUnavailableSegments(), List.of(segment));

    saveMode(segment, false);
    refresh(selector);
    assertFalse(selector.hasPendingSegmentMetadata());
    assertReadyReplica(selector, segment, A);
  }

  private void saveMode(String segment, boolean replicateMode) {
    SegmentZKMetadata metadata = new SegmentZKMetadata(segment);
    metadata.setCreationTime(NOW_MS - 10);
    metadata.setReplicateMode(replicateMode);
    _metadata.put(segment, metadata.toZNRecord());
  }

  private BaseInstanceSelector initSelector(String type) {
    BaseInstanceSelector selector = switch (type) {
      case "balanced" -> new BalancedInstanceSelector();
      case "replicaGroup" -> new ReplicaGroupInstanceSelector();
      case "strictReplicaGroup" -> new StrictReplicaGroupInstanceSelector();
      default -> throw new IllegalArgumentException(type);
    };
    Map<String, ServerInstance> serverMap = new HashMap<>();
    for (String server : SERVERS) {
      serverMap.put(server, new ServerInstance(new InstanceConfig(server)));
    }
    TableConfig tableConfig = mock(TableConfig.class);
    when(tableConfig.getTableName()).thenReturn(TABLE);
    selector.init(tableConfig, _propertyStore, mock(BrokerMetrics.class), null,
        Clock.fixed(Instant.ofEpochMilli(NOW_MS), ZoneOffset.UTC), new InstanceSelectorConfig(false, 300, false),
        SERVERS, serverMap, _idealState, _externalView, _idealState.getRecord().getMapFields().keySet());
    return selector;
  }

  private void refresh(BaseInstanceSelector selector) {
    selector.onAssignmentChange(_idealState, _externalView, _idealState.getRecord().getMapFields().keySet());
  }

  private static void assertReadyReplica(BaseInstanceSelector selector, String segment, String ready) {
    for (int requestId = 0; requestId < SERVERS.size(); requestId++) {
      InstanceSelector.SelectionResult result = selector.select(new BrokerRequest(), List.of(segment), requestId);
      assertTrue(result.getUnavailableSegments().isEmpty());
      assertEquals(result.getInstanceToSegmentsMap().keySet(), Set.of(ready));
      assertEquals(result.getInstanceToSegmentsMap().get(ready).getSegments(), List.of(segment));
      assertTrue(result.getInstanceToSegmentsMap().get(ready).getOptionalSegments().isEmpty());
    }
  }
}
