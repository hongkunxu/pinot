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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.helix.HelixManager;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerGauge;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.PauselessConsumptionUtils;
import org.apache.pinot.controller.LeadControllerManager;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.stream.StreamConsumerFactoryProvider;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffsetFactory;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// This is a singleton class in the controller that drives the state machines for segments that are in the
/// committing stage.
///
/// SegmentCompletionManager has a sub-class that represents the FSM that the segment goes through while
/// executing the segment completion protocol between pinot servers and pinot controller. The protocol is
/// described in SegmentCompletionProtocol.
public class SegmentCompletionManager {
  // TODO Can we log using the segment name in the log message?
  public static final Logger LOGGER = LoggerFactory.getLogger(SegmentCompletionManager.class);

  private final HelixManager _helixManager;
  // A map that holds the FSM for each segment.
  private final Map<String, FsmEntry> _fsmMap = new ConcurrentHashMap<>();
  private final Map<String, Long> _commitTimeMap = new ConcurrentHashMap<>();
  private final PinotLLCRealtimeSegmentManager _segmentManager;
  private final ControllerMetrics _controllerMetrics;
  private final LeadControllerManager _leadControllerManager;
  private final SegmentCompletionConfig _segmentCompletionConfig;


  // Half hour max commit time for all segments
  private static final int MAX_COMMIT_TIME_FOR_ALL_SEGMENTS_SECONDS = 1800;

  public static int getMaxCommitTimeForAllSegmentsSeconds() {
    return MAX_COMMIT_TIME_FOR_ALL_SEGMENTS_SECONDS;
  }

  // TODO keep some history of past committed segments so that we can avoid looking up PROPERTYSTORE if some server
  //  comes in late.

  public SegmentCompletionManager(HelixManager helixManager, PinotLLCRealtimeSegmentManager segmentManager,
      ControllerMetrics controllerMetrics, LeadControllerManager leadControllerManager,
      int segmentCommitTimeoutSeconds, SegmentCompletionConfig segmentCompletionConfig) {
    _helixManager = helixManager;
    _segmentManager = segmentManager;
    _controllerMetrics = controllerMetrics;
    _leadControllerManager = leadControllerManager;
    SegmentCompletionProtocol.setMaxSegmentCommitTimeMs(
        TimeUnit.MILLISECONDS.convert(segmentCommitTimeoutSeconds, TimeUnit.SECONDS));
    _segmentCompletionConfig = segmentCompletionConfig;

    // Initialize the FSM Factory
    SegmentCompletionFSMFactory.init(_segmentCompletionConfig);
  }

  public String getControllerVipUrl() {
    return _segmentManager.getControllerVipUrl();
  }

  protected long getCurrentTimeMs() {
    return System.currentTimeMillis();
  }


  protected StreamPartitionMsgOffsetFactory getStreamPartitionMsgOffsetFactory(LLCSegmentName llcSegmentName) {
    String rawTableName = llcSegmentName.getTableName();
    TableConfig tableConfig = _segmentManager.getTableConfig(TableNameBuilder.REALTIME.tableNameWithType(rawTableName));
    StreamConfig streamConfig = IngestionConfigUtils.getFirstStreamConfig(tableConfig);
    return StreamConsumerFactoryProvider.create(streamConfig).createStreamMsgOffsetFactory();
  }

  public Long getCommitTime(String tableName) {
    return _commitTimeMap.get(tableName);
  }

  public void setCommitTime(String tableName, long commitTime) {
    _commitTimeMap.put(tableName, commitTime);
  }

  public ControllerMetrics getControllerMetrics() {
    return _controllerMetrics;
  }

  private record FsmEntry(SegmentCompletionFSM fsm, String fence, long generation, int metadataVersion) {
  }

  @Nullable
  private FsmEntry lookupOrCreateFsm(LLCSegmentName segment, SegmentCompletionProtocol.Request.Params params,
      String msgType) {
    String segmentName = segment.getSegmentName();
    FsmEntry entry = _fsmMap.get(segmentName);
    if (entry != null && entry.fence() == null && params.getReplicateFence() == null) {
      return entry;
    }

    String table = TableNameBuilder.REALTIME.tableNameWithType(segment.getTableName());
    Stat stat = params.getReplicateFence() != null ? new Stat() : null;
    SegmentZKMetadata metadata = _segmentManager.getSegmentZKMetadata(table, segmentName, stat);
    if (metadata.isReplicateMode() && !_segmentManager.isReplicateRequestAuthorized(table, metadata, params)) {
      return null;
    }
    if (!metadata.isReplicateMode() && params.getReplicateFence() != null) {
      return null;
    }
    String fence = metadata.getReplicateFence();
    if (entry != null && Objects.equals(entry.fence(), fence)
        && (!metadata.isReplicateMode() || metadata.getStatus() != Status.DONE)) {
      return entry;
    }
    FsmEntry selected = _fsmMap.compute(segmentName, (key, existing) -> {
      long generation = metadata.getReplicateOwnerGeneration();
      int version = stat != null ? stat.getVersion() : 0;
      if (existing != null && !Objects.equals(existing.fence(), fence) && existing.generation() > generation) {
        return existing;
      }
      if (existing != null && Objects.equals(existing.fence(), fence)
          && (metadata.getStatus() != Status.DONE || existing.metadataVersion() >= version)) {
        return existing;
      }
      return new FsmEntry(createFsm(segment, msgType, metadata), fence, generation, version);
    });
    return Objects.equals(selected.fence(), fence) ? selected : null;
  }

  /// Parses an offset reported for the segment with the offset factory of its FSM, so that a request for an existing
  /// FSM does not read the table config from ZooKeeper.
  private StreamPartitionMsgOffset parseOffset(SegmentCompletionFSM fsm, LLCSegmentName llcSegmentName,
      String offset) {
    StreamPartitionMsgOffsetFactory factory = fsm.getStreamPartitionMsgOffsetFactory();
    if (factory == null) {
      factory = getStreamPartitionMsgOffsetFactory(llcSegmentName);
    }
    return factory.create(offset);
  }

  private SegmentCompletionFSM createFsm(LLCSegmentName llcSegmentName, String msgType,
      SegmentZKMetadata segmentMetadata) {
    String realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(llcSegmentName.getTableName());
    TableConfig tableConfig = _segmentManager.getTableConfig(realtimeTableName);
    String factoryName;
    boolean pauseless = segmentMetadata.isReplicateMode()
        ? segmentMetadata.isReplicatePauseless() : PauselessConsumptionUtils.isPauselessEnabled(tableConfig);
    if (pauseless) {
      factoryName = _segmentCompletionConfig.getDefaultPauselessFsmScheme();
      _controllerMetrics.setValueOfTableGauge(realtimeTableName, ControllerGauge.PAUSELESS_CONSUMPTION_ENABLED, 1);
    } else {
      factoryName = _segmentCompletionConfig.getDefaultFsmScheme();
      _controllerMetrics.setValueOfTableGauge(realtimeTableName, ControllerGauge.PAUSELESS_CONSUMPTION_ENABLED, 0);
    }

    if (segmentMetadata.isReplicateMode()) {
      factoryName = pauseless ? SegmentCompletionConfig.PAUSELESS_FSM_SCHEME
          : SegmentCompletionConfig.BLOCKING_FSM_SCHEME;
    }

    Preconditions.checkState(SegmentCompletionFSMFactory.isFactoryTypeSupported(factoryName),
        "No FSM registered for name: " + factoryName);

    SegmentCompletionFSM fsm =
        SegmentCompletionFSMFactory.createFSM(factoryName, this, _segmentManager, llcSegmentName, segmentMetadata);
    fsm.transitionToInitialState(msgType);

    LOGGER.info("Created FSM {}", fsm);
    return fsm;
  }

  /// This method is to be called when a server calls in with the segmentConsumed() API, reporting an offset in the
  /// stream
  /// that it currently has (i.e. next offset that it will consume, if it continues to consume).
  public SegmentCompletionProtocol.Response segmentConsumed(SegmentCompletionProtocol.Request.Params reqParams) {
    final String segmentNameStr = reqParams.getSegmentName();
    final LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
    final String tableName = segmentName.getTableName();
    if (!isLeader(tableName) || !_helixManager.isConnected()) {
      return SegmentCompletionProtocol.RESP_NOT_LEADER;
    }
    final String instanceId = reqParams.getInstanceId();
    final String stopReason = reqParams.getReason();

    SegmentCompletionProtocol.Response response = SegmentCompletionProtocol.RESP_FAILED;
    FsmEntry entry = null;
    try {
      entry = lookupOrCreateFsm(segmentName, reqParams, SegmentCompletionProtocol.MSG_TYPE_CONSUMED);
      if (entry == null) {
        return SegmentCompletionProtocol.RESP_DISCARD;
      }
      SegmentCompletionFSM fsm = entry.fsm();
      StreamPartitionMsgOffset offset = parseOffset(fsm, segmentName, reqParams.getStreamPartitionMsgOffset());
      response = fsm.segmentConsumed(instanceId, offset, stopReason);
    } catch (Exception e) {
      LOGGER.error("Caught exception in segmentConsumed for segment {}", segmentNameStr, e);
    }
    if (entry != null && entry.fsm().isDone()) {
      LOGGER.info("Removing FSM (if present): {}", entry.fsm());
      _fsmMap.remove(segmentNameStr, entry);
    }
    return response;
  }

  /// This method is to be called when a server calls in with the segmentCommit() API. The server sends in the segment
  /// along with the API, but it is the caller's responsibility to save the segment after this call (and before the
  /// segmentCommitEnd() call).
  ///
  /// If successful, this method will return Response.COMMIT_CONTINUE, in which case, the caller should save the
  /// incoming segment and then call segmentCommitEnd().
  ///
  /// Otherwise, this method will return a protocol response to be returned to the client right away (without saving the
  /// incoming segment).
  public SegmentCompletionProtocol.Response segmentCommitStart(
      final SegmentCompletionProtocol.Request.Params reqParams) {
    final String segmentNameStr = reqParams.getSegmentName();
    final LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
    final String tableName = segmentName.getTableName();
    if (!isLeader(tableName) || !_helixManager.isConnected()) {
      return SegmentCompletionProtocol.RESP_NOT_LEADER;
    }
    FsmEntry entry = null;
    SegmentCompletionProtocol.Response response = SegmentCompletionProtocol.RESP_FAILED;
    try {
      entry = lookupOrCreateFsm(segmentName, reqParams, SegmentCompletionProtocol.MSG_TYPE_COMMIT);
      if (entry == null) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      SegmentCompletionFSM fsm = entry.fsm();
      response = fsm.segmentCommitStart(reqParams);
    } catch (Exception e) {
      LOGGER.error("Caught exception in segmentCommitStart for segment {}", segmentNameStr, e);
    }
    if (entry != null && entry.fsm().isDone()) {
      LOGGER.info("Removing FSM (if present): {}", entry.fsm());
      _fsmMap.remove(segmentNameStr, entry);
    }
    return response;
  }

  public SegmentCompletionProtocol.Response extendBuildTime(final SegmentCompletionProtocol.Request.Params reqParams) {
    final String segmentNameStr = reqParams.getSegmentName();
    final LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
    final String tableName = segmentName.getTableName();
    if (!isLeader(tableName) || !_helixManager.isConnected()) {
      return SegmentCompletionProtocol.RESP_NOT_LEADER;
    }
    final String instanceId = reqParams.getInstanceId();
    final int extTimeSec = reqParams.getExtraTimeSec();
    FsmEntry entry = null;
    SegmentCompletionProtocol.Response response = SegmentCompletionProtocol.RESP_FAILED;
    try {
      entry = lookupOrCreateFsm(segmentName, reqParams, SegmentCompletionProtocol.MSG_TYPE_COMMIT);
      if (entry == null) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      SegmentCompletionFSM fsm = entry.fsm();
      StreamPartitionMsgOffset offset = parseOffset(fsm, segmentName, reqParams.getStreamPartitionMsgOffset());
      response = fsm.extendBuildTime(instanceId, offset, extTimeSec);
    } catch (Exception e) {
      LOGGER.error("Caught exception in extendBuildTime for segment {}", segmentNameStr, e);
    }
    if (entry != null && entry.fsm().isDone()) {
      LOGGER.info("Removing FSM (if present): {}", entry.fsm());
      _fsmMap.remove(segmentNameStr, entry);
    }
    return response;
  }

  public SegmentCompletionProtocol.Response reduceSegmentSizeAndReset(
      SegmentCompletionProtocol.Request.Params reqParams) {
    String segmentName = reqParams.getSegmentName();
    FsmEntry entry = _fsmMap.get(segmentName);
    LLCSegmentName llcSegment = new LLCSegmentName(segmentName);
    String table = TableNameBuilder.REALTIME.tableNameWithType(llcSegment.getTableName());
    if (entry == null || entry.fence() != null || reqParams.getReplicateFence() != null) {
      SegmentZKMetadata metadata = _segmentManager.getSegmentZKMetadata(table, segmentName, null);
      if (metadata.isReplicateMode()) {
        if (!isLeader(llcSegment.getTableName()) || !_helixManager.isConnected()) {
          return SegmentCompletionProtocol.RESP_NOT_LEADER;
        }
        if (metadata.getStatus() != Status.IN_PROGRESS
            || !_segmentManager.isReplicateRequestAuthorized(table, metadata, reqParams)) {
          return SegmentCompletionProtocol.RESP_DISCARD;
        }
        _segmentManager.stopReplicateConsumer(llcSegment, reqParams.getInstanceId(), reqParams.getReplicateFence());
        return SegmentCompletionProtocol.RESP_PROCESSED;
      }
      if (reqParams.getReplicateFence() != null) {
        return SegmentCompletionProtocol.RESP_DISCARD;
      }
    }
    if (entry != null && entry.fsm().isImmutableSegmentCreated()) {
      LOGGER.warn("Segment {} cannot build is a false alert", segmentName);
      return SegmentCompletionProtocol.RESP_DISCARD;
    }
    _segmentManager.reduceSegmentSizeAndReset(llcSegment, reqParams.getNumRows());
    if (entry != null) {
      _fsmMap.remove(segmentName, entry);
    }
    return SegmentCompletionProtocol.RESP_PROCESSED;
  }

  /// This method is to be called when a server reports that it has stopped consuming a real-time segment.
  ///
  /// @return
  public SegmentCompletionProtocol.Response segmentStoppedConsuming(
      SegmentCompletionProtocol.Request.Params reqParams) {
    final String segmentNameStr = reqParams.getSegmentName();
    final LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
    final String tableName = segmentName.getTableName();
    if (!isLeader(tableName) || !_helixManager.isConnected()) {
      return SegmentCompletionProtocol.RESP_NOT_LEADER;
    }
    final String instanceId = reqParams.getInstanceId();
    final String reason = reqParams.getReason();
    FsmEntry entry = null;
    SegmentCompletionProtocol.Response response = SegmentCompletionProtocol.RESP_FAILED;
    try {
      entry = lookupOrCreateFsm(segmentName, reqParams, SegmentCompletionProtocol.MSG_TYPE_STOPPED_CONSUMING);
      if (entry == null) {
        return SegmentCompletionProtocol.RESP_PROCESSED;
      }
      SegmentCompletionFSM fsm = entry.fsm();
      StreamPartitionMsgOffset offset = parseOffset(fsm, segmentName, reqParams.getStreamPartitionMsgOffset());
      response = fsm.stoppedConsuming(instanceId, offset, reason);
    } catch (Exception e) {
      LOGGER.error("Caught exception in segmentStoppedConsuming for segment {}", segmentNameStr, e);
    }
    if (entry != null && entry.fsm().isDone()) {
      LOGGER.info("Removing FSM (if present): {}", entry.fsm());
      _fsmMap.remove(segmentNameStr, entry);
    }
    return response;
  }

  /// This method is to be called when the segment sent in by the server has been saved locally in the correct path that
  /// is downloadable by the servers.
  ///
  /// It returns a response code to be sent back to the client.
  ///
  /// If the response code is not COMMIT_SUCCESS, then the caller may remove the segment that has been saved.
  public SegmentCompletionProtocol.Response segmentCommitEnd(SegmentCompletionProtocol.Request.Params reqParams,
      CommittingSegmentDescriptor committingSegmentDescriptor) {
    final String segmentNameStr = reqParams.getSegmentName();
    final LLCSegmentName segmentName = new LLCSegmentName(segmentNameStr);
    final String tableName = segmentName.getTableName();
    if (!isLeader(tableName) || !_helixManager.isConnected()) {
      return SegmentCompletionProtocol.RESP_NOT_LEADER;
    }
    FsmEntry entry = null;
    SegmentCompletionProtocol.Response response = SegmentCompletionProtocol.RESP_FAILED;
    try {
      if (reqParams.getReplicateFence() != null) {
        String realtimeTable = TableNameBuilder.REALTIME.tableNameWithType(tableName);
        SegmentZKMetadata metadata = _segmentManager.getSegmentZKMetadata(realtimeTable, segmentNameStr, null);
        if (metadata.getStatus() == Status.DONE && metadata.isReplicateMode()) {
          return _segmentManager.isReplicateRequestAuthorized(realtimeTable, metadata, reqParams)
                  && committingSegmentDescriptor.getSegmentMetadata() != null
                  && metadata.getCrc() == committingSegmentDescriptor.getSegmentMetadata().getCrc()
                  && Objects.equals(metadata.getEndOffset(), reqParams.getStreamPartitionMsgOffset())
              ? SegmentCompletionProtocol.RESP_COMMIT_SUCCESS : SegmentCompletionProtocol.RESP_FAILED;
        }
      }
      entry = lookupOrCreateFsm(segmentName, reqParams, SegmentCompletionProtocol.MSG_TYPE_COMMIT);
      if (entry == null) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      SegmentCompletionFSM fsm = entry.fsm();
      response = fsm.segmentCommitEnd(reqParams, committingSegmentDescriptor);
    } catch (Exception e) {
      LOGGER.error("Caught exception in segmentCommitEnd for segment {}", segmentNameStr, e);
    }
    if (entry != null && entry.fsm().isDone()) {
      LOGGER.info("Removing FSM (if present): {}", entry.fsm());
      _fsmMap.remove(segmentNameStr, entry);
    }

    return response;
  }

  @VisibleForTesting
  protected boolean isLeader(String tableName) {
    return _leadControllerManager.isLeaderForTable(tableName);
  }
}
