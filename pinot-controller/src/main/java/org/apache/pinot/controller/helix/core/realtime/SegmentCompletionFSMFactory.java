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
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class SegmentCompletionFSMFactory {
  private SegmentCompletionFSMFactory() {
    // Private constructor to prevent instantiation
  }

  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentCompletionFSMFactory.class);
  private static final Map<SchemeKey, FsmCreator> BUILT_IN_CREATORS = new HashMap<>();
  private static final Map<SchemeKey, FsmCreator> CUSTOM_CREATORS = new HashMap<>();

  static {
    registerBuiltInSchemes();
  }

  static void registerBuiltInSchemes() {
    registerComposition(SegmentCompletionConfig.BLOCKING_FSM_SCHEME, ParticipationMode.NATIVE,
        BlockingCommitSequencePolicy.INSTANCE, CommitParticipationPolicy.BY_REPLICA_OFFSET);
    registerComposition(SegmentCompletionConfig.BLOCKING_FSM_SCHEME, ParticipationMode.REPLICATE,
        BlockingCommitSequencePolicy.INSTANCE, ReplicateCommitParticipationPolicy.INSTANCE);
    registerComposition(SegmentCompletionConfig.PAUSELESS_FSM_SCHEME, ParticipationMode.NATIVE,
        PauselessCommitSequencePolicy.INSTANCE, CommitParticipationPolicy.BY_REPLICA_OFFSET);
    registerComposition(SegmentCompletionConfig.PAUSELESS_FSM_SCHEME, ParticipationMode.REPLICATE,
        PauselessCommitSequencePolicy.INSTANCE, ReplicateCommitParticipationPolicy.INSTANCE);
  }

  private static SchemeKey parseScheme(String scheme) {
    return switch (scheme) {
      case SegmentCompletionConfig.DEFAULT_FSM_SCHEME ->
          new SchemeKey(SegmentCompletionConfig.BLOCKING_FSM_SCHEME, null);
      case SegmentCompletionConfig.BLOCKING_REPLICATE_FSM_SCHEME ->
          new SchemeKey(SegmentCompletionConfig.BLOCKING_FSM_SCHEME, ParticipationMode.REPLICATE);
      case SegmentCompletionConfig.PAUSELESS_REPLICATE_FSM_SCHEME ->
          new SchemeKey(SegmentCompletionConfig.PAUSELESS_FSM_SCHEME, ParticipationMode.REPLICATE);
      default -> new SchemeKey(scheme, null);
    };
  }

  /// Registers a fixed combination of commit sequence and participation policies.
  static void registerComposition(String commitSequence, ParticipationMode mode,
      CommitSequencePolicy sequencePolicy, CommitParticipationPolicy participationPolicy) {
    Preconditions.checkNotNull(commitSequence, "Commit sequence cannot be null");
    Preconditions.checkNotNull(mode, "Participation mode cannot be null");
    Preconditions.checkNotNull(sequencePolicy, "Commit sequence policy cannot be null");
    Preconditions.checkNotNull(participationPolicy, "Commit participation policy cannot be null");
    registerCreator(BUILT_IN_CREATORS, new SchemeKey(commitSequence, mode), (manager, segmentManager, name, metadata) ->
        new BaseSegmentCompletionFSM(segmentManager, manager, name, metadata, sequencePolicy, participationPolicy));
  }

  /// Registers an FSM class with a specific scheme/type.
  ///
  /// @param scheme The scheme or type key.
  /// @param fsmClass The class for the FSM.
  public static void register(String scheme, Class<? extends SegmentCompletionFSM> fsmClass) {
    Preconditions.checkNotNull(scheme, "Scheme cannot be null");
    Preconditions.checkNotNull(fsmClass, "FSM Class cannot be null");
    registerCreator(CUSTOM_CREATORS, parseScheme(scheme), (manager, segmentManager, name, metadata) ->
        fsmClass.getConstructor(PinotLLCRealtimeSegmentManager.class, SegmentCompletionManager.class,
            LLCSegmentName.class, SegmentZKMetadata.class).newInstance(segmentManager, manager, name, metadata));
  }

  private static void registerCreator(Map<SchemeKey, FsmCreator> creators, SchemeKey scheme, FsmCreator creator) {
    if (creators.put(scheme, creator) != null) {
      LOGGER.warn("Replacing existing FSM for scheme: {}", scheme);
    }
    LOGGER.info("Registered FSM for scheme: {}", scheme);
  }

  /// Initializes the factory with configurations.
  ///
  /// @param fsmFactoryConfig The configuration object containing FSM schemes and classes.
  public static void init(SegmentCompletionConfig fsmFactoryConfig) {
    Map<String, String> schemesConfig = fsmFactoryConfig.getFsmSchemes();
    for (Map.Entry<String, String> entry : schemesConfig.entrySet()) {
      String scheme = entry.getKey();
      if (SegmentCompletionConfig.DEFAULT_FSM_SCHEME.equals(scheme)
          && schemesConfig.containsKey(SegmentCompletionConfig.BLOCKING_FSM_SCHEME)) {
        continue;
      }
      String className = entry.getValue();
      try {
        LOGGER.info("Initializing SegmentCompletionFSM for scheme {}, classname {}", scheme, className);
        Class<?> clazz = Class.forName(className);
        register(scheme, (Class<? extends SegmentCompletionFSM>) clazz);
      } catch (Exception e) {
        LOGGER.error("Could not register FSM class for class {} with scheme {}", className, scheme, e);
        throw new RuntimeException(e);
      }
    }
  }

  /// Creates an FSM for the given scheme. A base scheme selects its replicate variant for replicate segments.
  /// A custom base registration is used for both modes unless the replicate variant has its own registration.
  ///
  /// @param scheme The base scheme or a specific registered variant.
  /// @param manager The SegmentCompletionManager instance.
  /// @param segmentManager The PinotLLCRealtimeSegmentManager instance.
  /// @param llcSegmentName The segment name.
  /// @param segmentMetadata The segment metadata.
  /// @return An instance of SegmentCompletionFSM.
  public static SegmentCompletionFSM createFSM(String scheme,
      SegmentCompletionManager manager,
      PinotLLCRealtimeSegmentManager segmentManager,
      LLCSegmentName llcSegmentName,
      SegmentZKMetadata segmentMetadata) {
    Preconditions.checkState(scheme != null, "No FSM registered for scheme: null");
    SchemeKey requested = parseScheme(scheme);
    SchemeKey selected = selectScheme(requested, segmentMetadata);
    // The fenced protocol requires the built-in sequence to commit ownership and assignment atomically.
    FsmCreator creator = segmentMetadata.getReplicateFence() != null
        ? BUILT_IN_CREATORS.get(selected) : CUSTOM_CREATORS.get(selected);
    if (creator == null) {
      creator = CUSTOM_CREATORS.get(requested);
    }
    if (creator == null) {
      creator = BUILT_IN_CREATORS.get(selected);
    }
    Preconditions.checkState(creator != null, "No FSM registered for scheme: " + scheme);
    try {
      return creator.create(manager, segmentManager, llcSegmentName, segmentMetadata);
    } catch (Exception e) {
      LOGGER.error("Failed to create FSM instance for scheme {}", selected, e);
      throw new RuntimeException(e);
    }
  }

  private static SchemeKey selectScheme(SchemeKey requested, SegmentZKMetadata metadata) {
    if (requested.participationMode() != null) {
      return requested;
    }
    ParticipationMode mode = metadata.isReplicateMode() ? ParticipationMode.REPLICATE : ParticipationMode.NATIVE;
    return new SchemeKey(requested.commitSequence(), mode);
  }

  /// Checks if a scheme is supported.
  ///
  /// @param factoryType The scheme to check.
  /// @return True if supported, false otherwise.
  public static boolean isFactoryTypeSupported(String factoryType) {
    if (factoryType == null) {
      return false;
    }
    SchemeKey key = parseScheme(factoryType);
    return isRegistered(key) || (key.participationMode() == null
        && (isRegistered(new SchemeKey(key.commitSequence(), ParticipationMode.NATIVE))
            || isRegistered(new SchemeKey(key.commitSequence(), ParticipationMode.REPLICATE))));
  }

  private static boolean isRegistered(SchemeKey key) {
    return BUILT_IN_CREATORS.containsKey(key) || CUSTOM_CREATORS.containsKey(key);
  }

  /// Clears all registered FSM construction rules.
  public static void shutdown() {
    BUILT_IN_CREATORS.clear();
    CUSTOM_CREATORS.clear();
  }

  enum ParticipationMode {
    NATIVE, REPLICATE
  }

  /// Registration key. A null mode represents a custom base scheme shared by both participation modes.
  private record SchemeKey(String commitSequence, @Nullable ParticipationMode participationMode) {
  }

  @FunctionalInterface
  private interface FsmCreator {
    SegmentCompletionFSM create(SegmentCompletionManager manager, PinotLLCRealtimeSegmentManager segmentManager,
        LLCSegmentName name, SegmentZKMetadata metadata) throws ReflectiveOperationException;
  }
}
