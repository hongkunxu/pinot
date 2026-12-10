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
package org.apache.pinot.segment.local.realtime;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import javax.annotation.Nullable;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.segment.local.segment.virtualcolumn.VirtualColumnProviderFactory;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.PermanentConsumerException;
import org.apache.pinot.spi.stream.StreamConfig;
import org.apache.pinot.spi.utils.IngestionConfigUtils;
import org.apache.pinot.spi.utils.JsonUtils;
import org.apache.pinot.spi.utils.TimeUtils;
import org.apache.pinot.spi.utils.TimestampIndexUtils;


/// Computes a versioned fingerprint of the inputs to append-only, single-stream Kafka ingestion.
/// Callers supply the exact table config and base schema that their worker will use.
public final class ReplicateIngestionProfile {
  private static final String FINGERPRINT_VERSION = "v1:";

  private ReplicateIngestionProfile() {
  }

  public static String fingerprint(TableConfig tableConfig, Schema schema) {
    requireProfile(tableConfig.getTableType() == TableType.REALTIME
            && !tableConfig.isUpsertEnabled() && !tableConfig.isDedupEnabled()
            && !tableConfig.getIndexingConfig().isAggregateMetrics(),
        "Strict replay requires an append-only realtime table");
    List<StreamConfig> streamConfigs = IngestionConfigUtils.getStreamConfigs(tableConfig);
    requireProfile(streamConfigs.size() == 1 && "kafka".equals(streamConfigs.get(0).getType()),
        "Strict replay requires a single Kafka stream");
    try {
      // IndexLoadingConfig has already applied timestamp indexes on the server. Converge the two inputs on copies.
      TableConfig normalizedTableConfig = JsonUtils.jsonNodeToObject(tableConfig.toJsonNode(), TableConfig.class);
      Schema normalizedSchema = JsonUtils.jsonNodeToObject(schema.toJsonObject(), Schema.class);
      TimestampIndexUtils.applyTimestampIndex(normalizedTableConfig, normalizedSchema);
      ObjectNode profile = buildProfile(normalizedTableConfig, normalizedSchema, streamConfigs.get(0));
      byte[] digest = MessageDigest.getInstance("SHA-256").digest(JsonUtils.objectToBytes(canonicalize(profile)));
      return FINGERPRINT_VERSION + HexFormat.of().formatHex(digest);
    } catch (IOException e) {
      // The exception from serialization may include raw config values.
      throw new PermanentConsumerException("Could not canonicalize the replay ingestion profile");
    } catch (NoSuchAlgorithmException e) {
      throw new AssertionError(e);
    }
  }

  public static void verify(@Nullable String expectedProfile, TableConfig tableConfig, Schema schema) {
    requireProfile(expectedProfile != null && expectedProfile.startsWith(FINGERPRINT_VERSION),
        "Missing or unsupported replay ingestion profile");
    requireProfile(expectedProfile.equals(fingerprint(tableConfig, schema)),
        "The worker's ingestion profile does not match the segment");
  }

  private static void requireProfile(boolean valid, String message) {
    if (!valid) {
      throw new PermanentConsumerException(message);
    }
  }

  private static ObjectNode buildProfile(TableConfig tableConfig, Schema schema, StreamConfig streamConfig) {
    ObjectNode profile = JsonUtils.newObjectNode();
    profile.set("schema", schema.toJsonObject());
    profile.set("fieldConfigs", JsonUtils.objectToJsonNode(tableConfig.getFieldConfigList()));
    profile.put("timeColumn", tableConfig.getValidationConfig().getTimeColumnName());
    ObjectNode indexing = (ObjectNode) tableConfig.getIndexingConfig().toJsonNode();
    indexing.remove("streamConfigs");
    profile.set("indexing", indexing);
    IngestionConfig ingestion = tableConfig.getIngestionConfig();
    if (ingestion != null) {
      requireProfile(empty(ingestion.getAggregationConfigs()) && empty(ingestion.getEnrichmentConfigs()),
          "Strict replay does not support ingestion aggregation or external enrichment");
      ObjectNode ingestionInputs = (ObjectNode) ingestion.toJsonNode();
      ingestionInputs.remove(List.of("streamIngestionConfig", "batchIngestionConfig",
          "ingestionExceptionLogRateLimitPerMin", "retryOnSegmentBuildPrecheckFailure"));
      profile.set("ingestion", ingestionInputs);
      StreamIngestionConfig streamIngestion = ingestion.getStreamIngestionConfig();
      if (streamIngestion != null) {
        requireProfile(!streamIngestion.isDropRecordOnPartitionMismatch(),
            "Strict replay does not support dropping records on partition mismatch");
        profile.put("trackFilteredMessageOffsets", streamIngestion.isTrackFilteredMessageOffsets());
      }
    }
    profile.put("topic", streamConfig.getTopicName());
    profile.put("consumerFactoryClass", streamConfig.getConsumerFactoryClassName());
    profile.put("decoderClass", streamConfig.getDecoderClass());
    ObjectNode decoderProperties = JsonUtils.newObjectNode();
    streamConfig.getDecoderProperties().forEach((key, value) -> {
      if (isReplayDecoderProperty(key)) {
        decoderProperties.put(key, value);
      }
    });
    profile.set("decoderProperties", decoderProperties);
    Map<String, String> streamProperties = streamConfig.getStreamConfigsMap();
    profile.put("consumerInterceptors", streamProperties.get("interceptor.classes"));
    profile.put("isolation", streamProperties.getOrDefault("stream.kafka.isolation.level",
        streamProperties.getOrDefault("isolation.level", "read_uncommitted")));
    profile.put("stopOnDecodeError", Boolean.parseBoolean(streamProperties.get("stopOnDecodeError")));
    profile.put("decodeRetryMaxDurationMillis", streamConfig.getDecodeRetryMaxDurationMillis());
    return profile;
  }

  private static boolean isReplayDecoderProperty(String key) {
    String lower = key.toLowerCase(Locale.ROOT);
    return !lower.contains("password") && !lower.contains("secret") && !lower.contains("token")
        && !lower.contains("credential") && !lower.contains("user.info") && !lower.contains("jaas");
  }

  private static boolean empty(@Nullable List<?> values) {
    return values == null || values.isEmpty();
  }

  private static JsonNode canonicalize(JsonNode node) {
    if (node.isObject()) {
      ObjectNode sorted = JsonUtils.newObjectNode();
      TreeSet<String> names = new TreeSet<>();
      node.fieldNames().forEachRemaining(names::add);
      names.forEach(name -> sorted.set(name, canonicalize(node.get(name))));
      return sorted;
    }
    if (node.isArray()) {
      ArrayNode array = JsonUtils.newArrayNode();
      node.forEach(element -> array.add(canonicalize(element)));
      return array;
    }
    return node;
  }

  /// Applies the same per-segment schema derivations as ordinary Server ingestion on a private schema.
  public static Schema prepareReplaySchema(TableConfig tableConfig, Schema baseSchema, SegmentZKMetadata metadata)
      throws IOException {
    Schema schema = JsonUtils.jsonNodeToObject(baseSchema.toJsonObject(), Schema.class);
    VirtualColumnProviderFactory.addBuiltInVirtualColumnsToSegmentSchema(schema, metadata.getSegmentName());
    String timeColumn = tableConfig.getValidationConfig().getTimeColumnName();
    if (timeColumn == null || timeColumn.isEmpty()) {
      return schema;
    }
    DateTimeFieldSpec spec = schema.getSpecForTimeColumn(timeColumn);
    requireProfile(spec != null, "Replay time column is missing from the schema");
    DateTimeFormatSpec format = spec.getFormatSpec();
    try {
      if (TimeUtils.timeValueInValidRange(format.fromFormatToMillis(spec.getDefaultNullValueString()))) {
        return schema;
      }
    } catch (RuntimeException ignored) {
      // Use the persisted creation time for an invalid default, as ordinary ingestion does.
    }
    spec.setDefaultNullValue(spec.getDataType().convert(format.fromMillisToFormat(metadata.getCreationTime())));
    return schema;
  }
}
