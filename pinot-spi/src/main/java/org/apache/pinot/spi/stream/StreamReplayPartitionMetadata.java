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
package org.apache.pinot.spi.stream;

import java.util.Objects;
import javax.annotation.Nullable;


/// Source incarnation and offset bounds observed for one partition by a stream metadata provider.
public final class StreamReplayPartitionMetadata {
  private final String _sourceIdentity;
  private final StreamPartitionMsgOffset _earliestOffset;
  private final StreamPartitionMsgOffset _visibleEndOffset;

  public StreamReplayPartitionMetadata(String sourceIdentity, StreamPartitionMsgOffset earliestOffset,
      StreamPartitionMsgOffset visibleEndOffset) {
    _sourceIdentity = Objects.requireNonNull(sourceIdentity, "Replay source identity is required");
    _earliestOffset = Objects.requireNonNull(earliestOffset, "Earliest replay offset is required");
    _visibleEndOffset = Objects.requireNonNull(visibleEndOffset, "Visible replay end offset is required");
    if (sourceIdentity.isEmpty() || earliestOffset.compareTo(visibleEndOffset) > 0) {
      throw new IllegalArgumentException("Invalid replay source metadata");
    }
  }

  public String getSourceIdentity() {
    return _sourceIdentity;
  }

  public StreamPartitionMsgOffset getEarliestOffset() {
    return _earliestOffset;
  }

  public StreamPartitionMsgOffset getVisibleEndOffset() {
    return _visibleEndOffset;
  }

  /// Checks a persisted start offset and, when present, the exclusive end of a sealed interval.
  public void validate(@Nullable String expectedSourceIdentity, StreamPartitionMsgOffset startOffset,
      @Nullable StreamPartitionMsgOffset endOffset) {
    if (!_sourceIdentity.equals(expectedSourceIdentity)) {
      throw new PermanentConsumerException("Replay source identity has changed");
    }
    if (startOffset.compareTo(_earliestOffset) < 0) {
      throw new PermanentConsumerException("Replay source no longer retains the start offset");
    }
    StreamPartitionMsgOffset requiredOffset = endOffset == null ? startOffset : endOffset;
    if (requiredOffset.compareTo(startOffset) < 0) {
      throw new PermanentConsumerException("Replay end offset precedes the start offset");
    }
    if (requiredOffset.compareTo(_visibleEndOffset) > 0) {
      throw new TransientConsumerException(new IllegalStateException("Replay interval is not yet visible"));
    }
  }
}
