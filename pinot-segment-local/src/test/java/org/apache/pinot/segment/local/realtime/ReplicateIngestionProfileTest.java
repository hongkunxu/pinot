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

import java.util.List;
import java.util.Map;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.StreamIngestionConfig;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.stream.PermanentConsumerException;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;


/// Regression tests for the feature's persisted replay configuration fingerprint.
public class ReplicateIngestionProfileTest {
  private static final Schema SCHEMA = new Schema.SchemaBuilder().setSchemaName("replay")
      .addSingleValueDimension("key", DataType.STRING).build();

  @Test
  public void testProfileVerifiesWorkerSchemaAndDecoder() {
    TableConfig tableConfig = tableConfig("decoderA", "read_committed");
    String profile = ReplicateIngestionProfile.fingerprint(tableConfig, SCHEMA);
    ReplicateIngestionProfile.verify(profile, tableConfig("decoderA", "read_committed"), SCHEMA);
    assertThrows(PermanentConsumerException.class,
        () -> ReplicateIngestionProfile.verify(profile, tableConfig("decoderB", "read_committed"), SCHEMA));
    assertThrows(PermanentConsumerException.class,
        () -> ReplicateIngestionProfile.verify(profile, tableConfig("decoderA", "read_uncommitted"), SCHEMA));
    Schema differentSchema = new Schema.SchemaBuilder().setSchemaName("replay")
        .addSingleValueDimension("key", DataType.LONG).build();
    assertThrows(PermanentConsumerException.class,
        () -> ReplicateIngestionProfile.verify(profile, tableConfig, differentSchema));
  }

  @Test
  public void testDeploymentModeDoesNotChangeReplayProfile() {
    TableConfig tableConfig = tableConfig("decoderA", "read_committed");
    String profile = ReplicateIngestionProfile.fingerprint(tableConfig, SCHEMA);
    tableConfig.getIngestionConfig().getStreamIngestionConfig().setReplicateMode(true);
    assertEquals(ReplicateIngestionProfile.fingerprint(tableConfig, SCHEMA), profile);
  }

  @Test
  public void testRejectsTopologyDependentRecordFiltering() {
    TableConfig tableConfig = tableConfig("decoderA", "read_committed");
    tableConfig.getIngestionConfig().getStreamIngestionConfig().setDropRecordOnPartitionMismatch(true);
    assertThrows(PermanentConsumerException.class, () -> ReplicateIngestionProfile.fingerprint(tableConfig, SCHEMA));
  }

  private static TableConfig tableConfig(String decoderClass, String isolation) {
    StreamIngestionConfig streamIngestion = new StreamIngestionConfig(List.of(Map.of(
        "streamType", "kafka",
        "stream.kafka.topic.name", "replay",
        "stream.kafka.decoder.class.name", decoderClass,
        "stream.kafka.isolation.level", isolation)));
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setStreamIngestionConfig(streamIngestion);
    return new TableConfigBuilder(TableType.REALTIME).setTableName("replay")
        .setIngestionConfig(ingestionConfig).build();
  }
}
