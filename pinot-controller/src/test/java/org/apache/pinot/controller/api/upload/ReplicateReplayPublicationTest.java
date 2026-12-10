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
package org.apache.pinot.controller.api.upload;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.ws.rs.core.Response;
import org.apache.commons.io.FileUtils;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.common.metadata.segment.SegmentZKMetadata;
import org.apache.pinot.common.metrics.ControllerMetrics;
import org.apache.pinot.common.utils.LLCSegmentName;
import org.apache.pinot.common.utils.URIUtils;
import org.apache.pinot.controller.ControllerConf;
import org.apache.pinot.controller.api.exception.ControllerApplicationException;
import org.apache.pinot.controller.helix.core.PinotHelixResourceManager;
import org.apache.pinot.controller.util.SegmentArtifactUtils;
import org.apache.pinot.core.data.manager.realtime.SegmentCompletionUtils;
import org.apache.pinot.segment.spi.SegmentMetadata;
import org.apache.pinot.spi.ingestion.batch.spec.Constants;
import org.apache.pinot.spi.utils.CommonConstants.Segment.Realtime.Status;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Verifies the replay publisher stages isolated files and selects them through versioned metadata.
public class ReplicateReplayPublicationTest {
  private static final String RAW_TABLE = "testTable";
  private static final String TABLE = RAW_TABLE + "_REALTIME";
  private static final String VIP = "http://localhost:9000";
  private static final String SEGMENT = new LLCSegmentName(RAW_TABLE, 0, 0, 1_000L).getSegmentName();

  @DataProvider
  public Object[][] publicationRace() {
    return new Object[][]{{false}, {true}};
  }

  @Test(dataProvider = "publicationRace")
  public void testPublishesOnlyForTheVersionItStaged(boolean anotherAttemptWins) throws Exception {
    Path dir = Files.createTempDirectory("replicate-replay-publication");
    try {
      Path tableDir = Files.createDirectory(dir.resolve(RAW_TABLE));
      Path staged = Files.writeString(tableDir.resolve(SegmentCompletionUtils.generateTmpSegmentFileName(SEGMENT)),
          "replayed segment");
      Path metadataTar = Files.writeString(dir.resolve("metadata"), "replayed sidecar");
      URI logicalUri = tableDir.resolve(SEGMENT).toUri();
      SegmentZKMetadata initial = new SegmentZKMetadata(SEGMENT);
      initial.setStatus(Status.COMMITTING);
      initial.setReplicateMode(true);
      initial.setReplicateIncarnation("active-incarnation");
      initial.setStartOffset("5");
      initial.setEndOffset("20");
      ZNRecord record = initial.toZNRecord();
      record.setVersion(4);
      ZNRecord latest = new ZNRecord(record);
      latest.setVersion(anotherAttemptWins ? 5 : 4);
      SegmentMetadata artifact = mock(SegmentMetadata.class);
      when(artifact.getName()).thenReturn(SEGMENT);
      when(artifact.getStartOffset()).thenReturn("5");
      when(artifact.getEndOffset()).thenReturn("20");
      when(artifact.getCrc()).thenReturn(123L);
      ControllerConf config = mock(ControllerConf.class);
      when(config.generateVipUrl()).thenReturn(VIP);
      PinotHelixResourceManager manager = mock(PinotHelixResourceManager.class);
      when(manager.getSegmentMetadataZnRecord(TABLE, SEGMENT)).thenReturn(record, latest);
      when(manager.updateZkMetadata(eq(TABLE), any(SegmentZKMetadata.class), eq(4))).thenReturn(true);
      ZKOperator operator = new ZKOperator(manager, config, mock(ControllerMetrics.class));

      if (anotherAttemptWins) {
        assertEquals(expectThrows(ControllerApplicationException.class,
            () -> operator.completeReingestedSegmentOperations(TABLE, artifact, logicalUri, staged.toUri().toString(),
                "unused", metadataTar.toFile(), "active-incarnation"))
            .getResponse().getStatus(), Response.Status.CONFLICT.getStatusCode());
        verify(manager, never()).updateZkMetadata(eq(TABLE), any(SegmentZKMetadata.class), anyInt());
      } else {
        operator.completeReingestedSegmentOperations(TABLE, artifact, logicalUri, staged.toUri().toString(), "unused",
            metadataTar.toFile(), "active-incarnation");
        ArgumentCaptor<SegmentZKMetadata> written = ArgumentCaptor.forClass(SegmentZKMetadata.class);
        verify(manager).updateZkMetadata(eq(TABLE), written.capture(), eq(4));
        SegmentZKMetadata published = written.getValue();
        assertEquals(published.getStatus(), Status.DONE);
        assertTrue(published.isReplicateFanoutPending());
        assertEquals(published.getCrc(), 123L);
        String artifactName = SegmentArtifactUtils.getReferencedFileName(published);
        assertEquals(SegmentArtifactUtils.getLogicalSegmentName(artifactName), SEGMENT);
        assertEquals(published.getDownloadUrl(), URIUtils.constructDownloadUrl(VIP, RAW_TABLE, artifactName));
        assertEquals(Files.readString(tableDir.resolve(artifactName)), "replayed segment");
        assertEquals(Files.readString(tableDir.resolve(artifactName + Constants.METADATA_TAR_GZ_FILE_EXT)),
            "replayed sidecar");
      }
      assertFalse(Files.exists(Path.of(logicalUri)));
    } finally {
      FileUtils.deleteDirectory(dir.toFile());
    }
  }
}
