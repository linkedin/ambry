/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.github.ambry.named;

import java.io.IOException;
import java.io.InputStream;
import java.io.Writer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.sql.SQLException;
import java.sql.SQLDataException;
import java.util.ArrayList;
import java.util.List;
import org.json.JSONObject;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.mysql.cj.jdbc.MysqlDataSource;

/** On-demand inspection of explicitly supplied, exact named-version manifest keys. */
public final class NamedBlobManifestInventory {
  private static final JsonFactory JSON = new JsonFactory();
  private static final int MAX_TUPLES = 32;
  // Allows worst-case JSON escaping of 350 unicode characters per name, without accepting an unbounded file.
  private static final int MAX_INPUT_BYTES = 160 * 1024;
  private static final int DEFAULT_JDBC_TIMEOUT_MS = 5_000;

  private NamedBlobManifestInventory() {
  }

  public static void main(String[] args) {
    String url = System.getenv("AMBRY_INVENTORY_JDBC_URL");
    String user = System.getenv("AMBRY_INVENTORY_JDBC_USER");
    if (args.length != 2 || url == null || url.isEmpty() || user == null || user.isEmpty()) {
      System.err.println("Supply a JSON tuple file and a new report path; set AMBRY_INVENTORY_JDBC_URL and"
          + " AMBRY_INVENTORY_JDBC_USER.");
      System.exit(2);
      return;
    }

    MysqlDataSource source = new MysqlDataSource();
    source.setURL(url);
    source.setUser(user);
    source.setPassword(System.getenv("AMBRY_INVENTORY_JDBC_PASSWORD"));
    try (InputStream input = Files.newInputStream(Paths.get(args[0]));
        Writer output = Files.newBufferedWriter(Paths.get(args[1]), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW,
            StandardOpenOption.WRITE)) {
      source.setConnectTimeout(DEFAULT_JDBC_TIMEOUT_MS);
      source.setSocketTimeout(DEFAULT_JDBC_TIMEOUT_MS);
      inspect(input, new NamedBlobManifestStore(source), output);
    } catch (IllegalArgumentException | IllegalStateException | IOException e) {
      System.err.println("Inventory stopped: invalid input, unsupported reader isolation, or an I/O failure.");
      System.exit(1);
    } catch (SQLException e) {
      System.err.println("Inventory stopped: database error " + e.getErrorCode() + ".");
      System.exit(1);
    }
  }

  static void inspect(InputStream input, NamedBlobManifestStore store, Writer output) throws IOException, SQLException {
    List<Key> keys = readKeys(input);
    for (int i = 0; i < keys.size(); i++) {
      Key key = keys.get(i);
      JSONObject result = new JSONObject().put("input", i + 1);
      try {
        Integer count = store.readVerifiedCount(key.account, key.container, key.name, key.version);
        if (count == null) {
          result.put("status", "missing");
        } else {
          result.put("status", "verified").put("recorded_child_count", count);
        }
      } catch (SQLDataException e) {
        result.put("status", "invalid");
      }
      output.write(result.toString());
      output.write('\n');
      output.flush();
    }
  }

  private static List<Key> readKeys(InputStream input) throws IOException {
    byte[] bytes = new byte[MAX_INPUT_BYTES + 1];
    int size = 0;
    while (size < bytes.length) {
      int n = input.read(bytes, size, bytes.length - size);
      if (n == -1) {
        break;
      }
      size += n;
    }
    if (size > MAX_INPUT_BYTES) {
      throw new IllegalArgumentException("Tuple file too large");
    }
    String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, 0, size)).toString();
    try (JsonParser parser = JSON.createParser(text)) {
      requireToken(parser.nextToken(), JsonToken.START_ARRAY);
      List<Key> keys = new ArrayList<>();
      for (JsonToken token = parser.nextToken(); token != JsonToken.END_ARRAY; token = parser.nextToken()) {
        requireToken(token, JsonToken.START_ARRAY);
        if (keys.size() == MAX_TUPLES) {
          throw new IllegalArgumentException("Too many tuples");
        }
        short account = Short.parseShort(readDecimal(parser));
        short container = Short.parseShort(readDecimal(parser));
        requireToken(parser.nextToken(), JsonToken.VALUE_STRING);
        String name = parser.getText();
        if (name.isEmpty() || name.codePointCount(0, name.length()) > 350 || !StandardCharsets.UTF_8.newEncoder()
            .canEncode(name)) {
          throw new IllegalArgumentException("Invalid blob name");
        }
        long version = Long.parseLong(readDecimal(parser));
        requireToken(parser.nextToken(), JsonToken.END_ARRAY);
        keys.add(new Key(account, container, name, version));
      }
      if (keys.isEmpty() || parser.nextToken() != null) {
        throw new IllegalArgumentException("Expected 1 to " + MAX_TUPLES + " exact tuples");
      }
      return keys;
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("Invalid tuple file", e);
    }
  }

  private static void requireToken(JsonToken actual, JsonToken expected) {
    if (actual != expected) {
      throw new IllegalArgumentException("Expected " + expected);
    }
  }

  private static String readDecimal(JsonParser parser) throws IOException {
    JsonToken token = parser.nextToken();
    if (token != JsonToken.VALUE_NUMBER_INT && token != JsonToken.VALUE_STRING) {
      throw new IllegalArgumentException("Expected an integer");
    }
    return parser.getText();
  }

  private static final class Key {
    final short account;
    final short container;
    final String name;
    final long version;

    Key(short account, short container, String name, long version) {
      this.account = account;
      this.container = container;
      this.name = name;
      this.version = version;
    }
  }
}
