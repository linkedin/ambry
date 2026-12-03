/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.github.ambry.named;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.util.Collections;
import javax.sql.DataSource;
import org.junit.Test;

public class NamedBlobManifestInventoryTest {
  @Test
  public void testRejectsMalformedBatchBeforeAnyRead() throws Exception {
    DataSource db = mock(DataSource.class);
    NamedBlobManifestStore store = new NamedBlobManifestStore(db);
    String key = "[17,4,\"example\",\"1\"]";
    String tooLongName = String.join("", Collections.nCopies(351, "a"));
    String oversizedFile = "[" + key + "]" + String.join("", Collections.nCopies(160 * 1024, " "));
    for (String invalid : new String[] {"[]", "[" + key + "] extra", "[" + key + "]\0",
        "[[17,4,example,\"1\"]]", "[" + key + ",]",
        "[" + key + ",[17,4,\"example\",\"1.5\"]]", "[[17,4,\"example\",\"1\",\"extra\"]]", "[[17,4,\"\",\"1\"]]",
        "[[17,4,\"" + tooLongName + "\",\"1\"]]", "[[17,4,\"\\uD800\",\"1\"]]", "[[40000,4,\"example\",\"1\"]]",
        "[" + String.join(",", Collections.nCopies(33, key)) + "]", oversizedFile}) {
      try {
        NamedBlobManifestInventory.inspect(input(invalid), store, new StringWriter());
        fail("Malformed batch accepted");
      } catch (IllegalArgumentException expected) {
        // The entire batch must be validated before any lookup.
      }
    }
    verifyNoInteractions(db);
  }

  @Test
  public void testDatabaseFailureIsNotReportedAsMissing() throws Exception {
    DataSource db = mock(DataSource.class);
    SQLTransientConnectionException failure = new SQLTransientConnectionException("database unavailable");
    when(db.getConnection()).thenThrow(failure);
    StringWriter output = new StringWriter();
    try {
      NamedBlobManifestInventory.inspect(input("[[17,4,\"example\",\"1\"]]"), new NamedBlobManifestStore(db), output);
      fail("Database failure was hidden");
    } catch (SQLTransientConnectionException actual) {
      assertSame(failure, actual);
    }
    assertEquals("", output.toString());
  }

  private static ByteArrayInputStream input(String value) {
    return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
  }
}
