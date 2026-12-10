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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMeter;
import org.apache.pinot.common.protocols.SegmentCompletionProtocol;
import org.apache.pinot.common.utils.HashUtil;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.helix.core.realtime.CommitParticipationPolicy.CommitEndDecision;
import org.apache.pinot.controller.helix.core.realtime.CommitParticipationPolicy.CommitterSelection;
import org.apache.pinot.controller.helix.core.realtime.CommitSequencePolicy.BuildTimeExtension;
import org.apache.pinot.controller.helix.core.realtime.CommitSequencePolicy.BuildTimeExtensionStatus;
import org.apache.pinot.controller.helix.core.realtime.segment.CommittingSegmentDescriptor;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffset;
import org.apache.pinot.spi.stream.StreamPartitionMsgOffsetFactory;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Shared Controller-side FSM for a completing segment.
/// The commit sequence and participation policies are supplied when the FSM is constructed.
///
/// An FSM is created when we first hear about a segment (typically through the segmentConsumed message).
/// When an FSM is created, it may have one of two start states (HOLDING, or COMMITTED), depending on the
/// constructor used.
///
/// We kick off an FSM in the COMMITTED state (rare) when we find that PROPERTYSTORE already has the segment
/// with the Status set to DONE.
///
/// We kick off an FSM in the HOLDING state (typical) when a sementConsumed() message arrives from the
/// first server we hear from.
///
/// The FSM does not have a timer. It is clocked by the servers, which, typically, are retransmitting their
/// segmentConsumed() message every so often (SegmentCompletionProtocol.MAX_HOLD_TIME_MS).
///
/// See https://github.com/linkedin/pinot/wiki/Low-level-kafka-consumers
public class BaseSegmentCompletionFSM implements SegmentCompletionFSM {

  enum State {
    PARTIAL_CONSUMING,  // Indicates that at least one replica has reported that it has stopped consuming.
    HOLDING,          // the segment has started finalizing.
    COMMITTER_DECIDED, // We know who the committer will be, we will let them know next time they call segmentConsumed()
    COMMITTER_NOTIFIED, // we notified the committer to commit.
    COMMITTER_UPLOADING,  // committer is uploading.
    COMMITTING, // we are in the process of committing to zk
    COMMITTED,    // We already committed a segment.
    ABORTED,      // state machine is aborted. we will start a fresh one when the next segmentConsumed comes in.
  }

  // We will have some variation between hosts, so we add 10% to the max hold time to pick a winner.
  // If there is more than 10% variation, then it is handled as an error case (i.e. the first few to
  // come in will have a winner, and the later ones will just download the segment)
  private static final long MAX_TIME_TO_PICK_WINNER_MS =
      SegmentCompletionProtocol.MAX_HOLD_TIME_MS + (SegmentCompletionProtocol.MAX_HOLD_TIME_MS / 10);

  // Once we pick a winner, the winner may get notified in the next call, so add one hold time plus some.
  // It may be that the winner is not the server that we are currently processing a segmentConsumed()
  // message from. In that case, we will wait for the next segmetnConsumed() message from the picked winner.
  // If the winner does not come back to us within that time, we abort the state machine and start over.
  private static final long MAX_TIME_TO_NOTIFY_WINNER_MS =
      MAX_TIME_TO_PICK_WINNER_MS + SegmentCompletionProtocol.MAX_HOLD_TIME_MS + (
          SegmentCompletionProtocol.MAX_HOLD_TIME_MS / 10);

  public final Logger _logger;

  State _state = State.HOLDING;
      // Typically start off in HOLDING state.
  final long _startTimeMs;
  protected final LLCSegmentName _segmentName;
  protected final String _rawTableName;
  protected final String _realtimeTableName;
  private final int _reportingReplicaCount;
  protected final Set<String> _excludedServerStateMap;
  protected final Map<String, StreamPartitionMsgOffset> _commitStateMap;
  protected final StreamPartitionMsgOffsetFactory _streamPartitionMsgOffsetFactory;
  protected StreamPartitionMsgOffset _winningOffset = null;
  protected String _winner;
  protected final PinotLLCRealtimeSegmentManager _segmentManager;
  protected final SegmentCompletionManager _segmentCompletionManager;
  protected final long _maxTimeToPickWinnerMs;
  protected final long _maxTimeToNotifyWinnerMs;
  protected final long _initialCommitTimeMs;
  // Once the winner is notified, they are expected to commit right away. At this point, it is the segment build
  // time that we need to consider.
  // We may need to add some time here to allow for getting the lock? For now 0
  // We may need to add some time for the committer come back to us (after the build)? For now 0.
  protected long _maxTimeAllowedToCommitMs;
  protected final String _controllerVipUrl;
  private final CommitSequencePolicy _sequencePolicy;
  private final CommitParticipationPolicy _participationPolicy;
  private final String _replicateFence;
  private final boolean _replicatePauseless;
  private final Map<String, StreamPartitionMsgOffset> _reportedOffsets;

  BaseSegmentCompletionFSM(PinotLLCRealtimeSegmentManager segmentManager,
      SegmentCompletionManager segmentCompletionManager, LLCSegmentName segmentName,
      SegmentZKMetadata segmentMetadata, CommitSequencePolicy sequencePolicy,
      CommitParticipationPolicy participationPolicy) {
    _sequencePolicy = sequencePolicy;
    _participationPolicy = participationPolicy;
    _replicateFence = segmentMetadata.getReplicateFence();
    _replicatePauseless = segmentMetadata.isReplicatePauseless();
    _segmentName = segmentName;
    _rawTableName = _segmentName.getTableName();
    _realtimeTableName = TableNameBuilder.REALTIME.tableNameWithType(_rawTableName);
    _reportingReplicaCount = participationPolicy.reportingReplicaCount(segmentMetadata.getNumReplicas());
    _segmentManager = segmentManager;
    _commitStateMap = new HashMap<>(HashUtil.getHashMapCapacity(_reportingReplicaCount));
    _reportedOffsets = Collections.unmodifiableMap(_commitStateMap);
    _excludedServerStateMap = new HashSet<>(_reportingReplicaCount);
    _segmentCompletionManager = segmentCompletionManager;
    _startTimeMs = _segmentCompletionManager.getCurrentTimeMs();
    _maxTimeToPickWinnerMs = _startTimeMs + MAX_TIME_TO_PICK_WINNER_MS;
    _maxTimeToNotifyWinnerMs = _startTimeMs + MAX_TIME_TO_NOTIFY_WINNER_MS;
    _streamPartitionMsgOffsetFactory = _segmentCompletionManager.getStreamPartitionMsgOffsetFactory(_segmentName);
    long initialCommitTimeMs = MAX_TIME_TO_NOTIFY_WINNER_MS + _segmentManager.getCommitTimeoutMS(_realtimeTableName);
    Long savedCommitTime = _segmentCompletionManager.getCommitTime(_rawTableName);
    if (savedCommitTime != null && savedCommitTime > initialCommitTimeMs) {
      initialCommitTimeMs = savedCommitTime;
    }
    _logger = LoggerFactory.getLogger(this.getClass().getSimpleName() + "_" + segmentName.getSegmentName());
    int maxCommitTimeForAllSegmentsSeconds = SegmentCompletionManager.getMaxCommitTimeForAllSegmentsSeconds();
    if (initialCommitTimeMs > maxCommitTimeForAllSegmentsSeconds * 1000L) {
      // The table has a really high value configured for max commit time. Set it to a higher value than default
      // and go from there.
      _logger
          .info("Configured max commit time {}s too high for table {}, changing to {}s", initialCommitTimeMs / 1000,
              _realtimeTableName, maxCommitTimeForAllSegmentsSeconds);
      initialCommitTimeMs = maxCommitTimeForAllSegmentsSeconds * 1000L;
    }
    _initialCommitTimeMs = initialCommitTimeMs;
    _maxTimeAllowedToCommitMs = _startTimeMs + _initialCommitTimeMs;
    _controllerVipUrl = segmentCompletionManager.getControllerVipUrl();

    // NOTE: If segment ZK status is COMMITTING, a pauseless commit start with the same end offset resumes the commit
    // (see PinotLLCRealtimeSegmentManager). Otherwise the segment protocol calls fail and abort, leaving it to realtime
    // segment validation job to fix it.
    if (segmentMetadata.getStatus().isCompleted()) {
      _state = State.COMMITTED;
      String endOffset = segmentMetadata.getEndOffset();
      Preconditions.checkState(endOffset != null, "Failed to find end offset for segment: %s", segmentName);
      _winningOffset = _streamPartitionMsgOffsetFactory.create(endOffset);
      _winner = "UNKNOWN";
    } else if (_replicateFence != null && _replicatePauseless
        && segmentMetadata.getStatus() == Status.COMMITTING) {
      _state = State.COMMITTER_UPLOADING;
      _winner = segmentMetadata.getReplicateSealedOwner();
      _winningOffset = _streamPartitionMsgOffsetFactory.create(segmentMetadata.getEndOffset());
    }
  }

  @Override
  public void transitionToInitialState(String msgType) {
    if (_state == State.COMMITTED) {
      // Already set; no need to do anything here.
      return;
    }

    // If we receive a STOPPED_CONSUMING message before any others, switch to PARTIAL_CONSUMING
    if (SegmentCompletionProtocol.MSG_TYPE_STOPPED_CONSUMING.equals(msgType)) {
      _state = State.PARTIAL_CONSUMING;
    }
    // Otherwise, we remain in HOLDING
  }

  @Override
  public String toString() {
    return "{" + _segmentName.getSegmentName() + "," + _state + "," + _startTimeMs + "," + _winner + ","
        + _winningOffset + "," + _controllerVipUrl + "}";
  }

  // SegmentCompletionManager releases the FSM from the hashtable when it is done.
  public boolean isDone() {
    return _state.equals(State.COMMITTED) || _state.equals(
        State.ABORTED);
  }

  /// The method is used to decide whether we should reduce segment size and reset when server reports cannot build
  /// segment due to non-recoverable error. In most of cases, when such request is sent, the error should be
  /// deterministic. However, due to possible data lost, replicas may not hold exact same data and some of them might be
  /// able to build the segment. If the FSM \_state indicates that one replica starts to commit, it means immutable
  /// segment can be created successfully, returns true.
  ///
  /// @return boolean
  public boolean isImmutableSegmentCreated() {
    return _state.equals(State.COMMITTER_UPLOADING) || _state.equals(
        State.COMMITTING) || _state.equals(State.COMMITTED);
  }

  @Override
  public StreamPartitionMsgOffsetFactory getStreamPartitionMsgOffsetFactory() {
    return _streamPartitionMsgOffsetFactory;
  }

  /*
   * We just heard from a server that it has reached completion stage, and is reporting the offset
   * that the server is at. Since multiple servers can come in at the same time for this segment,
   * we need to synchronize on the FSM to handle the messages. The processing time itself is small,
   * so we should be OK with this synchronization.
   */
  @Override
  public SegmentCompletionProtocol.Response segmentConsumed(String instanceId, StreamPartitionMsgOffset offset,
      final String stopReason) {
    final long now = _segmentCompletionManager.getCurrentTimeMs();
    // We can synchronize the entire block for the SegmentConsumed message.
    synchronized (this) {
      _logger.info("Processing segmentConsumed({}, {})", instanceId, offset);
      if (_excludedServerStateMap.contains(instanceId)) {
        // Could be that the server was restarted, and it started consuming again, and somehow got to complete
        // consumption up to this point. We will accept it.
        _logger.info("Marking instance {} alive again", instanceId);
        _excludedServerStateMap.remove(instanceId);
      }
      _commitStateMap.put(instanceId, offset);
      switch (_state) {
        case PARTIAL_CONSUMING:
          return partialConsumingConsumed(instanceId, offset, now, stopReason);

        case HOLDING:
          return holdingConsumed(instanceId, offset, now, stopReason);

        case COMMITTER_DECIDED: // This must be a retransmit
          return committerDecidedConsumed(instanceId, offset, now);

        case COMMITTER_NOTIFIED:
          return committerNotifiedConsumed(instanceId, offset, now);

        case COMMITTER_UPLOADING, COMMITTING:
          if (_replicateFence != null && _replicatePauseless && _state == State.COMMITTER_UPLOADING
              && instanceId.equals(_winner) && offset.compareTo(_winningOffset) == 0) {
            SegmentCompletionProtocol.Response expired = abortIfTooLateAndReturnHold(now, instanceId, offset);
            return expired != null ? expired : commit(instanceId, offset);
          }
          return processConsumedAfterCommitStart(instanceId, offset, now);

        case COMMITTED:
          return respondToCompletedSegment(instanceId, offset);

        case ABORTED:
          // FSM has been aborted, just return HOLD
          return hold(instanceId, offset);

        default:
          return fail(instanceId, offset);
      }
    }
  }

  /// Acknowledges commit start after the committer is notified and the sequence policy prepares the segment.
  @Override
  public SegmentCompletionProtocol.Response segmentCommitStart(SegmentCompletionProtocol.Request.Params reqParams) {
    String instanceId = reqParams.getInstanceId();
    StreamPartitionMsgOffset offset =
        _streamPartitionMsgOffsetFactory.create(reqParams.getStreamPartitionMsgOffset());
    long now = _segmentCompletionManager.getCurrentTimeMs();
    synchronized (this) {
      if (_excludedServerStateMap.contains(instanceId)) {
        _logger.warn("Not accepting commit from {} since it had stopped consuming", instanceId);
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      _logger.info("Processing segmentCommitStart({}, {})", instanceId, offset);
      if (!_participationPolicy.allowsCommitStart(instanceId, _winner)) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      if (_replicateFence != null && _replicatePauseless && _state == State.COMMITTER_UPLOADING
          && instanceId.equals(_winner) && offset.compareTo(_winningOffset) == 0) {
        SegmentCompletionProtocol.Response expired = abortIfTooLateAndReturnHold(now, instanceId, offset);
        return expired != null ? expired : SegmentCompletionProtocol.RESP_COMMIT_CONTINUE;
      }
      return switch (_state) {
        case PARTIAL_CONSUMING, HOLDING, COMMITTER_DECIDED, COMMITTER_UPLOADING, COMMITTING ->
            holdCommitStart(instanceId, offset, now);
        case COMMITTER_NOTIFIED -> committerNotifiedCommit(reqParams, now);
        case COMMITTED -> respondToCompletedSegment(instanceId, offset);
        case ABORTED -> hold(instanceId, offset);
      };
    }
  }

  private SegmentCompletionProtocol.Response holdCommitStart(String instanceId, StreamPartitionMsgOffset offset,
      long now) {
    // An early request waits for a consumed report. A repeat after commit start waits for commit end.
    SegmentCompletionProtocol.Response response = abortIfTooLateAndReturnHold(now, instanceId, offset);
    return response != null ? response : hold(instanceId, offset);
  }

  @Override
  public SegmentCompletionProtocol.Response stoppedConsuming(String instanceId, StreamPartitionMsgOffset offset,
      String reason) {
    synchronized (this) {
      _logger.info("Processing stoppedConsuming({}, {})", instanceId, offset);
      _excludedServerStateMap.add(instanceId);
      switch (_state) {
        case PARTIAL_CONSUMING:
          return partialConsumingStoppedConsuming(instanceId, offset, reason);

        case HOLDING:
          return holdingStoppedConsuming(instanceId, offset, reason);

        case COMMITTER_DECIDED:
          return committerDecidedStoppedConsuming(instanceId, offset, reason);

        case COMMITTER_NOTIFIED:
          return committerNotifiedStoppedConsuming(instanceId, offset, reason);

        case COMMITTER_UPLOADING:
          return committerUploadingStoppedConsuming(instanceId, offset, reason);

        case COMMITTING:
          return committingStoppedConsuming(instanceId, offset, reason);

        case COMMITTED:
          return committedStoppedConsuming(instanceId, offset, reason);

        case ABORTED:
          _logger.info("Ignoring StoppedConsuming message from {} in state {}", instanceId, _state);
          return SegmentCompletionProtocol.RESP_PROCESSED;

        default:
          return fail(instanceId, offset);
      }
    }
  }

  @Override
  public SegmentCompletionProtocol.Response extendBuildTime(final String instanceId,
      final StreamPartitionMsgOffset offset, final int extTimeSec) {
    final long now = _segmentCompletionManager.getCurrentTimeMs();
    synchronized (this) {
      _logger.info("Processing extendBuildTime({}, {}, {})", instanceId, offset, extTimeSec);
      if (!_participationPolicy.allowsBuildTimeExtension(instanceId, offset, _winner, _winningOffset)) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      BuildTimeExtension extension = _sequencePolicy.evaluateBuildTimeExtension(_state, instanceId, offset, _winner,
          _winningOffset, extTimeSec, now, _startTimeMs, _maxTimeAllowedToCommitMs);
      return switch (extension.status()) {
        case REJECT -> fail(instanceId, offset);
        case ABORT_AND_HOLD -> abortLateCommitAndReturnHold(now, instanceId, offset);
        case ABORT_AND_FAIL -> {
          _logger.warn("Not accepting lease extension from {} startTime={} requestedTime={}", instanceId, _startTimeMs,
              extension.deadlineMs());
          yield abortAndReturnFailed();
        }
        case EXTEND, EXTEND_AND_LOG_IF_LATE -> {
          if (extension.status() == BuildTimeExtensionStatus.EXTEND_AND_LOG_IF_LATE) {
            logLateCommitAfterStart(now, instanceId, offset);
          }
          _maxTimeAllowedToCommitMs = extension.deadlineMs();
          yield SegmentCompletionProtocol.RESP_PROCESSED;
        }
      };
    }
  }

  /// Publishes the accepted upload and completes its metadata in the order required by the sequence policy.
  @Override
  public SegmentCompletionProtocol.Response segmentCommitEnd(SegmentCompletionProtocol.Request.Params reqParams,
      CommittingSegmentDescriptor committingSegmentDescriptor) {
    String instanceId = reqParams.getInstanceId();
    StreamPartitionMsgOffset offset =
        _streamPartitionMsgOffsetFactory.create(reqParams.getStreamPartitionMsgOffset());
    synchronized (this) {
      CommitEndDecision decision = _participationPolicy.checkCommitEnd(_excludedServerStateMap.contains(instanceId),
          () -> matchesAcceptedCommitAttempt(instanceId, offset));
      if (decision == CommitEndDecision.REJECT) {
        return SegmentCompletionProtocol.RESP_FAILED;
      }
      if (decision == CommitEndDecision.REJECT_AND_ABORT) {
        _logger.warn("Not accepting commitEnd from {} since it had stoppd consuming", instanceId);
        return abortAndReturnFailed();
      }
      _logger.info("Processing segmentCommitEnd({}, {})", instanceId, offset);
      if (_state != State.COMMITTER_UPLOADING || !instanceId.equals(_winner)
          || offset.compareTo(_winningOffset) != 0) {
        return abortUnexpectedCommitEnd();
      }
      if (!_sequencePolicy.validateBeforePublish(_segmentManager, _realtimeTableName, _segmentName.getSegmentName(),
          offset, _streamPartitionMsgOffsetFactory, _logger)) {
        return abortAndReturnFailed();
      }

      // Recheck the state after the policy's pre-publication work.
      if (_state != State.COMMITTER_UPLOADING) {
        return abortUnexpectedCommitEnd();
      }
      _logger.info("Committing segment {} at offset {} winner {}", _segmentName.getSegmentName(), offset, instanceId);
      _state = State.COMMITTING;
      try {
        _segmentManager.commitSegmentFile(_realtimeTableName, committingSegmentDescriptor);
      } catch (Exception e) {
        _logger.error("Caught exception while committing segment file for segment: {}", _segmentName.getSegmentName(),
            e);
        return abortAndReturnFailed();
      }
      try {
        // Save the permanent location supplied by the file commit, using a Controller URL for local segments.
        if (CommonConstants.Segment.LOCAL_SEGMENT_SCHEME
            .equalsIgnoreCase(URIUtils.getUri(committingSegmentDescriptor.getSegmentLocation()).getScheme())) {
          committingSegmentDescriptor.setSegmentLocation(URIUtils
              .constructDownloadUrl(_controllerVipUrl, TableNameBuilder.extractRawTableName(_realtimeTableName),
                  _segmentName.getSegmentName()));
        }
        _sequencePolicy.completeMetadata(_segmentManager, _realtimeTableName, committingSegmentDescriptor);
      } catch (Exception e) {
        _logger.error("Caught exception while committing segment metadata for segment: {}",
            _segmentName.getSegmentName(), e);
        return abortAndReturnFailed();
      }

      _state = State.COMMITTED;
      _logger.info("Committed segment {} at offset {} winner {}", _segmentName.getSegmentName(), offset, instanceId);
      return SegmentCompletionProtocol.RESP_COMMIT_SUCCESS;
    }
  }

  private boolean matchesAcceptedCommitAttempt(String instanceId, StreamPartitionMsgOffset offset) {
    return (_state == State.COMMITTER_UPLOADING || _state == State.COMMITTING || _state == State.COMMITTED)
        && instanceId.equals(_winner) && _winningOffset != null && offset.compareTo(_winningOffset) == 0;
  }

  private SegmentCompletionProtocol.Response abortUnexpectedCommitEnd() {
    _logger.warn("State change during upload: state={} segment={} winner={} winningOffset={}", _state,
        _segmentName.getSegmentName(), _winner, _winningOffset);
    return abortAndReturnFailed();
  }

  // Helper methods that log the current state and the response sent
  protected SegmentCompletionProtocol.Response fail(String instanceId, StreamPartitionMsgOffset offset) {
    _logger.info("{}:FAIL for instance={} offset={}", _state, instanceId, offset);
    return SegmentCompletionProtocol.RESP_FAILED;
  }

  private SegmentCompletionProtocol.Response commit(String instanceId, StreamPartitionMsgOffset offset) {
    long allowedBuildTimeSec = (_maxTimeAllowedToCommitMs - _startTimeMs) / 1000;
    _logger
        .info("{}:COMMIT for instance={} offset={} buldTimeSec={}", _state, instanceId, offset, allowedBuildTimeSec);
    SegmentCompletionProtocol.Response.Params params =
        new SegmentCompletionProtocol.Response.Params().withStreamPartitionMsgOffset(offset.toString())
            .withBuildTimeSeconds(allowedBuildTimeSec)
            .withStatus(SegmentCompletionProtocol.ControllerResponseStatus.COMMIT)
            .withControllerVipUrl(_controllerVipUrl);
    return new SegmentCompletionProtocol.Response(params);
  }

  private SegmentCompletionProtocol.Response discard(String instanceId, StreamPartitionMsgOffset offset) {
    _logger.warn("{}:DISCARD for instance={} offset={}", _state, instanceId, offset);
    return SegmentCompletionProtocol.RESP_DISCARD;
  }

  protected SegmentCompletionProtocol.Response keep(String instanceId, StreamPartitionMsgOffset offset) {
    _logger.info("{}:KEEP for instance={} offset={}", _state, instanceId, offset);
    return new SegmentCompletionProtocol.Response(
        new SegmentCompletionProtocol.Response.Params().withStreamPartitionMsgOffset(offset.toString())
            .withStatus(SegmentCompletionProtocol.ControllerResponseStatus.KEEP));
  }

  protected SegmentCompletionProtocol.Response catchup(String instanceId, StreamPartitionMsgOffset offset) {
    _logger.info("{}:CATCHUP for instance={} offset={}", _state, instanceId, offset);
    return new SegmentCompletionProtocol.Response(
        new SegmentCompletionProtocol.Response.Params().withStreamPartitionMsgOffset(_winningOffset.toString())
            .withStatus(SegmentCompletionProtocol.ControllerResponseStatus.CATCH_UP));
  }

  protected SegmentCompletionProtocol.Response hold(String instanceId, StreamPartitionMsgOffset offset) {
    _logger.info("{}:HOLD for instance={} offset={}", _state, instanceId, offset);
    return new SegmentCompletionProtocol.Response(new SegmentCompletionProtocol.Response.Params()
        .withStatus(SegmentCompletionProtocol.ControllerResponseStatus.HOLD)
        .withStreamPartitionMsgOffset(offset.toString()));
  }

  protected SegmentCompletionProtocol.Response abortAndReturnHold(long now, String instanceId,
      StreamPartitionMsgOffset offset) {
    _state = State.ABORTED;
    _segmentCompletionManager.getControllerMetrics()
        .addMeteredTableValue(_rawTableName, ControllerMeter.LLC_STATE_MACHINE_ABORTS, 1);
    return hold(instanceId, offset);
  }

  protected SegmentCompletionProtocol.Response abortAndReturnFailed() {
    _state = State.ABORTED;
    _segmentCompletionManager.getControllerMetrics()
        .addMeteredTableValue(_rawTableName, ControllerMeter.LLC_STATE_MACHINE_ABORTS, 1);
    return SegmentCompletionProtocol.RESP_FAILED;
  }

  protected SegmentCompletionProtocol.Response abortIfTooLateAndReturnHold(long now, String instanceId,
      StreamPartitionMsgOffset offset) {
    if (now <= _maxTimeAllowedToCommitMs) {
      return null;
    }
    if (_state != State.COMMITTER_UPLOADING && _state != State.COMMITTING) {
      return abortLateCommitAndReturnHold(now, instanceId, offset);
    }
    return switch (_sequencePolicy.onExpiredDeadlineAfterCommitStart()) {
      case LOG_AND_CONTINUE -> {
        logLateCommitAfterStart(now, instanceId, offset);
        yield null;
      }
      case ABORT_AND_HOLD -> abortLateCommitAndReturnHold(now, instanceId, offset);
    };
  }

  private SegmentCompletionProtocol.Response abortLateCommitAndReturnHold(long now, String instanceId,
      StreamPartitionMsgOffset offset) {
    _logger.warn("{}:Aborting FSM (too late) instance={} offset={} now={} start={}", _state, instanceId, offset, now,
        _startTimeMs);
    return abortAndReturnHold(now, instanceId, offset);
  }

  private void logLateCommitAfterStart(long now, String instanceId, StreamPartitionMsgOffset offset) {
    if (now > _maxTimeAllowedToCommitMs) {
      _logger.info("{}:Ignoring commit deadline after commit start (too late) instance={} offset={} now={} start={}",
          _state, instanceId, offset, now, _startTimeMs);
    }
  }

  private int numReplicasToLookFor() {
    return _reportingReplicaCount - _excludedServerStateMap.size();
  }

  private SegmentCompletionProtocol.Response partialConsumingConsumed(String instanceId,
      StreamPartitionMsgOffset offset, long now, final String stopReason) {
    // This is the first time we are getting segmentConsumed() for this segment.
    // Some instance thinks we can close this segment, so go to HOLDING state, and process as normal.
    // We will just be looking for less replicas.
    _state = State.HOLDING;
    return holdingConsumed(instanceId, offset, now, stopReason);
  }

  private SegmentCompletionProtocol.Response partialConsumingStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, true);
  }

  /*
   * If we have waited "enough", or we have all replicas reported, then we can pick a winner.
   *
   * Otherwise, we ask the server that is reporting to come back again later until one of these conditions hold.
   *
   * If we can pick a winner then we go to COMMITTER_DECIDED or COMMITTER_NOTIIFIED (if the instance
   * in this call is the same as winner).
   *
   * If we can go to COMMITTER_NOTIFIED then we respond with a COMMIT message, otherwise with a HOLD message.
   */
  private SegmentCompletionProtocol.Response holdingConsumed(String instanceId, StreamPartitionMsgOffset offset,
      long now, final String stopReason) {
    SegmentCompletionProtocol.Response response;
    if (isWinnerPicked(instanceId, now, stopReason)) {
      if (_winner.equals(instanceId)) {
        _logger.info("{}:Committer notified winner instance={} offset={}", _state, instanceId, offset);
        response = commit(instanceId, offset);
        _state = State.COMMITTER_NOTIFIED;
      } else {
        _logger.info("{}:Committer decided winner={} offset={}", _state, _winner, _winningOffset);
        response = catchup(instanceId, offset);
        _state = State.COMMITTER_DECIDED;
      }
    } else {
      response = hold(instanceId, offset);
    }
    return response;
  }

  private SegmentCompletionProtocol.Response holdingStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, true);
  }

  /*
   * We have already decided who the committer is, but have not let them know yet. If this is the committer that
   * we decided, then respond back with COMMIT. Otherwise, if the offset is smaller, respond back with a CATCHUP.
   * Otherwise, just have the server HOLD. Since the segment is not committed yet, we cannot ask them to KEEP or
   * DISCARD etc. If the committer fails for any reason, we will need a new committer.
   */
  private SegmentCompletionProtocol.Response committerDecidedConsumed(String instanceId,
      StreamPartitionMsgOffset offset, long now) {
    if (offset.compareTo(_winningOffset) > 0) {
      _logger.warn("{}:Aborting FSM (offset larger than winning) instance={} offset={} now={} winning={}", _state,
          instanceId, offset, now, _winningOffset);
      return abortAndReturnHold(now, instanceId, offset);
    }
    SegmentCompletionProtocol.Response response;
    if (_winner.equals(instanceId)) {
      if (_winningOffset.compareTo(offset) == 0) {
        _logger.info("{}:Notifying winner instance={} offset={}", _state, instanceId, offset);
        response = commit(instanceId, offset);
        _state = State.COMMITTER_NOTIFIED;
      } else {
        // Winner coming back with a different offset.
        _logger
            .warn("{}:Winner coming back with different offset for instance={} offset={} prevWinnOffset={}", _state,
                instanceId, offset, _winningOffset);
        response = abortAndReturnHold(now, instanceId, offset);
      }
    } else if (offset.compareTo(_winningOffset) == 0) {
      // Wait until winner has posted the segment.
      response = hold(instanceId, offset);
    } else {
      response = catchup(instanceId, offset);
    }
    if (now > _maxTimeToNotifyWinnerMs) {
      // Winner never got back to us. Abort the completion protocol and start afresh.
      // We can potentially optimize here to see if this instance has the highest so far, and re-elect them to
      // be winner, but for now, we will abort it and restart
      response = abortAndReturnHold(now, instanceId, offset);
    }
    return response;
  }

  private SegmentCompletionProtocol.Response committerDecidedStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, false);
  }

  /*
   * We have notified the committer. If we get a consumed message from another server, we can ask them to
   * catchup (if the offset is lower). If anything else, then we pretty much ask them to hold.
   */
  private SegmentCompletionProtocol.Response committerNotifiedConsumed(String instanceId,
      StreamPartitionMsgOffset offset, long now) {
    SegmentCompletionProtocol.Response response;
    // We have already picked a winner and notified them but we have not heard from them yet.
    // Common case here is that another server is coming back to us with its offset. We either respond back with
    // HOLD or CATCHUP.
    // If the winner is coming back again, then we have some more conditions to look at.
    response = abortIfTooLateAndReturnHold(now, instanceId, offset);
    if (response != null) {
      return response;
    }
    if (instanceId.equals(_winner)) {
      // Winner is coming back to after holding. Somehow they never heard us return COMMIT.
      // Allow them to be winner again, since we are still within time to pick a winner.
      if (offset.compareTo(_winningOffset) == 0) {
        response = commit(instanceId, offset);
      } else {
        // Something seriously wrong. Abort the FSM
        response = discard(instanceId, offset);
        _logger.warn("{}:Aborting for instance={} offset={}", _state, instanceId, offset);
        _state = State.ABORTED;
      }
    } else {
      // Common case: A different instance is reporting.
      if (offset.compareTo(_winningOffset) == 0) {
        // Wait until winner has posted the segment before asking this server to KEEP the segment.
        response = hold(instanceId, offset);
      } else if (offset.compareTo(_winningOffset) < 0) {
        response = catchup(instanceId, offset);
      } else {
        // We have not yet committed, so ask the new responder to hold. They may be the new leader in case the
        // committer fails.
        response = hold(instanceId, offset);
      }
    }
    return response;
  }

  /// Handles start for a notified attempt. The policy runs before the FSM allows the Server to continue.
  protected SegmentCompletionProtocol.Response committerNotifiedCommit(
      SegmentCompletionProtocol.Request.Params reqParams, long now) {
    String instanceId = reqParams.getInstanceId();
    StreamPartitionMsgOffset offset = _streamPartitionMsgOffsetFactory.create(reqParams.getStreamPartitionMsgOffset());
    SegmentCompletionProtocol.Response response = abortIfTooLateAndReturnHold(now, instanceId, offset);
    if (response != null) {
      return response;
    }
    // Start compares offsets for the notified winner. End checks both the instance and offset.
    if (instanceId.equals(_winner) && offset.compareTo(_winningOffset) != 0) {
      _logger.warn("{}:Aborting FSM (bad commit req) instance={} offset={} now={} winning={}", _state, instanceId,
          offset, now, _winningOffset);
      return abortAndReturnHold(now, instanceId, offset);
    }
    try {
      _sequencePolicy.prepareCommitStart(_segmentManager, _realtimeTableName, _segmentName.getSegmentName(), reqParams,
          _logger);
    } catch (Exception e) {
      _logger.error("Failed to commit segment metadata to COMMITTING for segment: {}", _segmentName, e);
      return abortAndReturnFailed();
    }
    _logger.info("{}:Uploading for instance={} offset={}", _state, instanceId, offset);
    _state = State.COMMITTER_UPLOADING;
    long commitTimeMs = now - _startTimeMs;
    if (commitTimeMs > _initialCommitTimeMs) {
      // We assume that the commit time holds for all partitions. It is possible, though, that one partition
      // commits at a lower time than another partition, and the two partitions are going simultaneously,
      // and we may not get the maximum value all the time.
      _segmentCompletionManager.setCommitTime(_segmentName.getTableName(), commitTimeMs);
    }
    return SegmentCompletionProtocol.RESP_COMMIT_CONTINUE;
  }

  private SegmentCompletionProtocol.Response committerNotifiedStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, false);
  }

  private SegmentCompletionProtocol.Response committerUploadingStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, false);
  }

  private SegmentCompletionProtocol.Response committingStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, false);
  }

  private SegmentCompletionProtocol.Response respondToCompletedSegment(String instanceId,
      StreamPartitionMsgOffset offset) {
    if (offset.compareTo(_winningOffset) == 0) {
      return keep(instanceId, offset);
    }
    return discard(instanceId, offset);
  }

  private SegmentCompletionProtocol.Response committedStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason) {
    return processStoppedConsuming(instanceId, offset, reason, false);
  }

  private SegmentCompletionProtocol.Response processStoppedConsuming(String instanceId,
      StreamPartitionMsgOffset offset, String reason, boolean createNew) {
    _logger
        .info("Instance {} stopped consuming segment {} at offset {}, state {}, createNew: {}, reason:{}", instanceId,
            _segmentName, offset, _state, createNew, reason);
    try {
      if (_replicateFence != null) {
        _segmentManager.stopReplicateConsumer(_segmentName, instanceId, _replicateFence);
      } else {
        _segmentManager.segmentStoppedConsuming(_segmentName, instanceId);
      }
    } catch (Exception e) {
      _logger.error("Caught exception while processing stopped CONSUMING segment: {} on instance: {}",
          _segmentName.getSegmentName(), instanceId, e);
      return SegmentCompletionProtocol.RESP_FAILED;
    }
    return SegmentCompletionProtocol.RESP_PROCESSED;
  }

  protected SegmentCompletionProtocol.Response processConsumedAfterCommitStart(String instanceId,
      StreamPartitionMsgOffset offset, long now) {
    SegmentCompletionProtocol.Response response = abortIfTooLateAndReturnHold(now, instanceId, offset);
    if (response != null) {
      return response;
    }
    if (instanceId.equals(_winner)) {
      // The winner has already started a commit. Abort this attempt so a new report can restart it.
      _logger.warn(
          "{}:Aborting FSM because winner is reporting a segment while it is also committing instance={} offset={} "
              + "now={}", _state, instanceId, offset, now);
      return abortAndReturnHold(now, instanceId, offset);
    }

    int offsetComparison = offset.compareTo(_winningOffset);
    if (offsetComparison < 0) {
      return catchup(instanceId, offset);
    }
    if (offsetComparison == 0 && _sequencePolicy.canKeepNonWinnerAfterCommitStart()) {
      return keep(instanceId, offset);
    }
    return hold(instanceId, offset);
  }

  private boolean isWinnerPicked(String reportingInstance, long now, String stopReason) {
    CommitterSelection selection = _participationPolicy.selectCommitter(reportingInstance, stopReason, _reportedOffsets,
        numReplicasToLookFor(), now > _maxTimeToPickWinnerMs);
    if (selection == null) {
      return false;
    }
    String winner = selection.instanceId();
    Preconditions.checkState(_commitStateMap.get(winner) != null, "No reported offset for selected committer: %s",
        winner);
    _winner = winner;
    _winningOffset = selection.offset();
    _logger.info("{}:Picked committer instance={} offset={} time={} size={}", _state, winner, _winningOffset,
        now - _startTimeMs, _commitStateMap.size());
    return true;
  }
}
