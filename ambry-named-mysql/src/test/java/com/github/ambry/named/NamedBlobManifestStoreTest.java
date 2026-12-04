/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.github.ambry.named;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.sql.DataSource;
import org.junit.Test;
import com.github.ambry.commons.BlobId;

import static org.junit.Assert.*;
import static org.mockito.Mockito.*;


public class NamedBlobManifestStoreTest {
  @Test
  public void testReaderRejectsDirtyReadsWithoutChangingPoolIsolation() throws SQLException {
    DataSource db = mock(DataSource.class);
    Connection connection = mock(Connection.class);
    when(db.getConnection()).thenReturn(connection);
    when(connection.getTransactionIsolation()).thenReturn(Connection.TRANSACTION_READ_UNCOMMITTED);
    NamedBlobManifestStore store = new NamedBlobManifestStore(db);
    verify(db, never()).getConnection();
    try {
      store.getPublished((short) 17, (short) 4, "folder/MixedCase", 1);
      fail("A reader could observe a publication that rolls back");
    } catch (IllegalStateException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("READ COMMITTED"));
    }
    verify(connection, never()).setTransactionIsolation(anyInt());
    verify(connection, never()).prepareStatement(anyString());
    verify(connection).close();
  }

  @Test
  public void testPublicationRejectsNullVersion() throws SQLException {
    try {
      NamedBlobManifestStore.prepare((short) 17, (short) 4, "name",
          Collections.singletonMap(null, new NamedBlobManifestStore.PendingVersion(mock(BlobId.class), 1,
              Collections.<BlobId>emptyList().iterator())));
      fail("Accepted a null version");
    } catch (IllegalArgumentException expected) {
      assertEquals("Invalid pending manifest versions", expected.getMessage());
    }
  }

  @Test
  public void testPublicationRejectsMoreThanTheDeclaredVersionCap() throws SQLException {
    Map<Long, NamedBlobManifestStore.PendingVersion> tooMany = new LinkedHashMap<>();
    BlobId root = mock(BlobId.class);
    for (long version = 1; version <= 33; version++) {
      tooMany.put(version, new NamedBlobManifestStore.PendingVersion(root, 1, Collections.<BlobId>emptyList().iterator()));
    }
    try {
      NamedBlobManifestStore.prepare((short) 17, (short) 4, "name", tooMany);
      fail("More than the declared cap of distinct named versions was accepted in one publication");
    } catch (IllegalArgumentException expected) {
      assertEquals("Invalid number of manifests", expected.getMessage());
    }
    verifyNoInteractions(root);
  }
}
