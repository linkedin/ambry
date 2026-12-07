/*
 * Copyright 2026 LinkedIn Corp. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */
package com.github.ambry.named;

import java.io.IOException;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLDataException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import javax.sql.DataSource;
import com.github.ambry.commons.BlobId;
import com.github.ambry.protocol.NamedBlobState;
import com.github.ambry.store.StoreKey;
import com.github.ambry.store.StoreKeyFactory;

/**
 * Detached evidence for one immutable root at one named version. A row in {@code named_blob_manifests_v1} exists
 * only once it is fully formed: there is no durable pre-publication staging state, no nullable seal column, and no
 * separate capture transaction whose result another transaction later publishes. {@link #prepare} validates an
 * entire requested set and consumes every iterator into an immutable {@link PreparedRetirement} before any
 * connection is touched; {@link #retire(Connection, PreparedRetirement)} then locks the named range, locks the
 * manifest tuples it needs, and -- only once every check has passed -- inserts the rows and fences their history
 * in that one transaction. Neither a row's existence nor its publication grants permission to delete anything.
 *
 * <p>Each named version has exactly one row, keyed by the same {@code (account_id, container_id, blob_name,
 * version)} tuple that identifies it in {@code named_blobs_v2}. The ordered child list is stored as that row's own
 * payload; there is no surrogate manifest ID and no separate page table. A worker that has saved the exact tuple can
 * recover the published list directly, without resolving the latest version or fetching the original root.
 */
final class NamedBlobManifestStore {
  // Length-prefixed child descriptors: an unsigned length byte followed by 1..127 blob ID bytes, repeated for every
  // declared child. The maximum encoded body is 32 MiB before driver and protocol overhead.
  private static final int MAX_ID_BYTES = 127;
  static final int MAX_CHILDREN = 262144;
  private static final int MAX_VERSIONS = 32;
  private static final String TABLE = "named_blob_manifests_v1";
  private static final String HEADER_COLUMNS =
      "account_id,container_id,blob_name,version,root_id,child_count,publication_key";
  private static final String KEY = "account_id=? AND container_id=? AND blob_name=? AND version=?";
  private static final String SELECT_UNFENCED = "SELECT blob_name,version,blob_id,blob_state,"
      + "(deleted_ts IS NOT NULL AND deleted_ts<=UTC_TIMESTAMP(6)) FROM named_blobs_v2"
      + " FORCE INDEX (named_blob_unfenced_versions) WHERE account_id=? AND container_id=? AND blob_name=?"
      + " AND retirement_fenced=FALSE ORDER BY version LIMIT ?";

  private final DataSource db;

  NamedBlobManifestStore(DataSource db) {
    this.db = Objects.requireNonNull(db, "db");
  }

  /** Read the same bounded range publication will validate under lock, without holding locks during router IO. */
  static Map<Long, BlobId> selectRoots(Connection c, short account, short container, String name,
      StoreKeyFactory keyFactory) throws SQLException, IOException {
    Map<Long, BlobId> roots = new LinkedHashMap<>();
    try (PreparedStatement s = c.prepareStatement(SELECT_UNFENCED)) {
      bindUnfenced(s, account, container, name);
      try (ResultSet r = s.executeQuery()) {
        int rows = 0;
        while (r.next()) {
          if (++rows > MAX_VERSIONS || !name.equals(r.getString(1))) {
            throw new RetirementConflict("Unsupported named version range");
          }
          if (r.getBoolean(5)) {
            continue;
          }
          byte[] bytes = r.getBytes(3);
          if (r.getInt(4) != NamedBlobState.READY.ordinal() || bytes == null || bytes.length == 0) {
            throw new RetirementConflict("Ineligible named version");
          }
          StoreKey key = keyFactory.getStoreKey(Base64.getUrlEncoder().withoutPadding().encodeToString(bytes));
          if (!(key instanceof BlobId) || !Arrays.equals(bytes, key.toBytes())
              || !isCompositeRoot((BlobId) key, account, container)) {
            throw new RetirementConflict("Unsupported named composite capture");
          }
          roots.put(r.getLong(2), (BlobId) key);
        }
      }
    }
    return roots;
  }

  private static void bindUnfenced(PreparedStatement s, short account, short container, String name)
      throws SQLException {
    s.setInt(1, account);
    s.setInt(2, container);
    s.setString(3, name);
    s.setInt(4, MAX_VERSIONS + 1);
  }

  private static boolean isCompositeRoot(BlobId root, short account, short container) {
    return root.sizeInBytes() >= 1 && root.sizeInBytes() <= 50 && root.getAccountId() == account
        && root.getContainerId() == container && root.getBlobDataType() == BlobId.BlobDataType.METADATA;
  }

  private static void requireCommittedReads(Connection c) throws SQLException {
    int isolation = c.getTransactionIsolation();
    if (isolation != Connection.TRANSACTION_READ_COMMITTED && isolation != Connection.TRANSACTION_REPEATABLE_READ
        && isolation != Connection.TRANSACTION_SERIALIZABLE) {
      throw new IllegalStateException("Manifest readers require READ COMMITTED or stronger");
    }
  }

  /** One requested version's immutable inputs: the caller must supply descriptors decoded from this exact root. */
  static final class PendingVersion {
    final BlobId root;
    final int expected;
    final Iterator<? extends StoreKey> descriptors;

    PendingVersion(BlobId root, int expected, Iterator<? extends StoreKey> descriptors) {
      this.root = Objects.requireNonNull(root, "root");
      this.expected = expected;
      this.descriptors = Objects.requireNonNull(descriptors, "descriptors");
    }
  }

  /**
   * An immutable publication request that owns its encoded bytes for publication, confirmation, and replay.
   */
  static final class PreparedRetirement {
    final short account;
    final short container;
    final String name;
    private final Map<Long, PreparedVersion> versions;
    private final byte[] intentToken;

    private PreparedRetirement(short account, short container, String name, Map<Long, PreparedVersion> versions) {
      this.account = account;
      this.container = container;
      this.name = name;
      this.versions = Collections.unmodifiableMap(versions);
      this.intentToken = intentToken(name, versions);
    }
  }

  private static final class PreparedVersion {
    private final byte[] root;
    private final int count;
    private final byte[] body;
    private final byte[] hash;

    private PreparedVersion(short account, short container, String name, long version, PendingVersion pending)
        throws SQLException {
      root = pending.root.toBytes();
      count = pending.expected;
      body = encode(pending.descriptors, count, root);
      hash = hash(account, container, name, version, count,
          Base64.getUrlEncoder().withoutPadding().encodeToString(root), body);
    }
  }

  private static byte[] encode(Iterator<? extends StoreKey> descriptors, int expected, byte[] rootBytes)
      throws SQLException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    for (int i = 0; i < expected; i++) {
      StoreKey key = descriptors.hasNext() ? descriptors.next() : null;
      if (!(key instanceof BlobId) || key.sizeInBytes() < 1 || key.sizeInBytes() > MAX_ID_BYTES) {
        throw new SQLDataException("Missing or unsupported child descriptor");
      }
      byte[] bytes = key.toBytes();
      if (bytes.length != key.sizeInBytes() || Arrays.equals(bytes, rootBytes)) {
        throw new SQLDataException("Invalid child descriptor");
      }
      out.write(bytes.length);
      out.write(bytes, 0, bytes.length);
    }
    if (descriptors.hasNext()) {
      throw new SQLDataException("More child descriptors than declared");
    }
    return out.toByteArray();
  }

  private static void bindKey(PreparedStatement s, short account, short container, String name, long version)
      throws SQLException {
    s.setInt(1, account);
    s.setInt(2, container);
    s.setString(3, name);
    s.setLong(4, version);
  }

  /**
   * Validate the entire requested set and consume every iterator up front, producing an immutable description of
   * exactly what will be published. Every declared bound -- per-version child count, aggregate child count across
   * the whole request, root shape -- is checked purely against caller-supplied values before a single iterator is
   * touched, a payload is encoded, or a connection is opened: a doomed oversized request never reads or hashes a
   * byte. The result holds no reference to {@code pending} or its iterators.
   */
  static PreparedRetirement prepare(short account, short container, String name, Map<Long, PendingVersion> pending)
      throws SQLException {
    if (name == null || name.isEmpty()) {
      throw new SQLDataException("Unsupported named composite capture");
    }
    Objects.requireNonNull(pending, "pending");
    // Copy both key and value, not Map.Entry references that may continue to reflect changes to the caller's map.
    Map<Long, PendingVersion> captured = new TreeMap<>();
    for (Map.Entry<Long, PendingVersion> entry : pending.entrySet()) {
      Long version = entry.getKey();
      PendingVersion input = entry.getValue();
      if (captured.size() >= MAX_VERSIONS) {
        throw new IllegalArgumentException("Invalid number of manifests");
      }
      if (version == null || input == null || captured.putIfAbsent(version, input) != null) {
        throw new IllegalArgumentException("Invalid pending manifest versions");
      }
    }
    if (captured.isEmpty()) {
      throw new IllegalArgumentException("Invalid number of manifests");
    }
    long totalDeclared = 0;
    for (PendingVersion p : captured.values()) {
      BlobId root = p.root;
      if (p.expected < 1 || p.expected > MAX_CHILDREN || !isCompositeRoot(root, account, container)) {
        throw new SQLDataException("Unsupported named composite capture");
      }
      totalDeclared += p.expected;
    }
    if (totalDeclared > MAX_CHILDREN) {
      throw new SQLDataException("Mixed or oversized publication");
    }

    // Only now, with the whole request's declared size already bounded, consume each iterator and encode its body.
    Map<Long, PreparedVersion> versions = new LinkedHashMap<>();
    for (Map.Entry<Long, PendingVersion> entry : captured.entrySet()) {
      long version = entry.getKey();
      versions.put(version, new PreparedVersion(account, container, name, version, entry.getValue()));
    }
    return new PreparedRetirement(account, container, name, versions);
  }

  /**
   * Publish and fence the given prepared request in one transaction. A pure, non-locking check for an already-
   * complete publication runs first and never touches {@code named_blobs_v2}, so a replay that sees its existing
   * receipt is not blocked by the named range's size cap. If the receipt does not match, lock the named range before
   * inserting manifests, in the same order as the named PUT's AFTER INSERT/UPDATE guard. Use a plain {@code INSERT}
   * for each manifest and issue a locking read only on a duplicate key. This avoids gap locks from checking for a
   * missing manifest and lets unrelated publishers insert into the same manifest-table gap.
   */
  static void retire(Connection c, PreparedRetirement p) throws SQLException {
    if (c.getAutoCommit() || c.getTransactionIsolation() != Connection.TRANSACTION_REPEATABLE_READ) {
      throw new IllegalStateException("Publication requires an InnoDB REPEATABLE READ transaction");
    }
    if (matchesReceipt(c, p)) {
      return;
    }

    // Lock the named row range first: this is the same order (named_blobs_v2, then named_blob_manifests_v1) an
    // ordinary PUT's own trigger uses. At REPEATABLE READ this range also locks the gap where a new, initially
    // unfenced version must be inserted.
    Map<Long, Boolean> liveMatch = new LinkedHashMap<>();
    List<Long> history = new ArrayList<>();
    // An unrequested, still-live row blocks a fresh publish -- retirement only ever covers a contiguous prefix of
    // the unfenced range -- but never blocks a version that is already published, since that is already-settled
    // history regardless of what else now sits above it.
    boolean unrequestedLiveVersion = false;
    try (PreparedStatement s = c.prepareStatement(SELECT_UNFENCED + " FOR UPDATE")) {
      bindUnfenced(s, p.account, p.container, p.name);
      try (ResultSet r = s.executeQuery()) {
        int rows = 0;
        while (r.next()) {
          if (++rows > MAX_VERSIONS || !p.name.equals(r.getString(1))) {
            throw new RetirementConflict("Unsupported named version range");
          }
          long version = r.getLong(2);
          PreparedVersion expected = p.versions.get(version);
          if (expected == null) {
            if (r.getBoolean(5)) {
              history.add(version);
            } else {
              unrequestedLiveVersion = true;
            }
            continue;
          }
          boolean eligible = r.getInt(4) == NamedBlobState.READY.ordinal() && !r.getBoolean(5)
              && Arrays.equals(r.getBytes(3), expected.root);
          liveMatch.put(version, eligible);
        }
      }
    }

    // Publish every requested version by a plain insert, never by a locking read against a key that may not exist:
    // only a genuine duplicate-key signal -- never snapshot-isolated in InnoDB -- proves a row already exists, and
    // only then is a locking read issued against that now-known-existing key.
    List<Long> freshlyPublished = new ArrayList<>();
    try (PreparedStatement insert = c.prepareStatement(
        "INSERT INTO " + TABLE + " (" + HEADER_COLUMNS + ",payload,payload_hash) VALUES (?,?,?,?,?,?,?,?,?)")) {
      for (Map.Entry<Long, PreparedVersion> entry : p.versions.entrySet()) {
        long version = entry.getKey();
        PreparedVersion requested = entry.getValue();
        insert.setInt(1, p.account);
        insert.setInt(2, p.container);
        insert.setString(3, p.name);
        insert.setLong(4, version);
        insert.setBytes(5, requested.root);
        insert.setInt(6, requested.count);
        insert.setBytes(7, p.intentToken);
        insert.setBytes(8, requested.body);
        insert.setBytes(9, requested.hash);
        try {
          if (insert.executeUpdate() != 1) {
            throw new SQLDataException("Cannot publish sealed manifest");
          }
          if (!unrequestedLiveVersion && Boolean.TRUE.equals(liveMatch.get(version))) {
            freshlyPublished.add(version);
          } else {
            // The whole transaction -- including this uncommitted insert -- is rolled back by the caller.
            throw new RetirementConflict("Unrepresented or ineligible named version");
          }
        } catch (SQLIntegrityConstraintViolationException duplicate) {
          if (duplicate.getErrorCode() != 1062) {
            throw duplicate;
          }
          confirmExistingMatches(c, p, version, requested);
        }
      }
    }

    if (freshlyPublished.isEmpty()) {
      return;
    }
    if (freshlyPublished.size() != p.versions.size()) {
      throw new RetirementConflict("Partial manifest set");
    }
    try (PreparedStatement retireRow = c.prepareStatement(
        "UPDATE named_blobs_v2 SET retirement_fenced=TRUE,deleted_ts=NULL WHERE retirement_fenced=FALSE AND " + KEY);
        PreparedStatement fence = c.prepareStatement("SELECT 1 FROM named_blobs_v2 WHERE retirement_fenced=TRUE"
            + " AND deleted_ts<=UTC_TIMESTAMP(6) AND " + KEY + " FOR UPDATE")) {
      // History needs the TTL fence, not a fabricated cleanup manifest. All versions are still locked. A version
      // matched by confirmExistingMatches was already fenced by whoever published it and is deliberately excluded.
      List<Long> toFence = new ArrayList<>(freshlyPublished);
      toFence.addAll(history);
      for (long version : toFence) {
        bindKey(retireRow, p.account, p.container, p.name, version);
        bindKey(fence, p.account, p.container, p.name, version);
        if (retireRow.executeUpdate() != 1) {
          throw new RetirementConflict("Named version is no longer eligible");
        }
        // Only the installed fence turns the explicit NULL into a delete timestamp.
        try (ResultSet r = fence.executeQuery()) {
          if (!r.next()) {
            throw new SQLDataException("Named retirement fence is not installed");
          }
        }
      }
    }
  }

  /**
   * A row proven to already exist by a duplicate-key signal must carry exactly this request's content and this
   * request's intent, or the request is rejected rather than silently accepted or silently dropped.
   */
  private static void confirmExistingMatches(Connection c, PreparedRetirement p, long version,
      PreparedVersion requested) throws SQLException {
    try (PreparedStatement s = c.prepareStatement(
        "SELECT payload_hash,publication_key FROM " + TABLE + " WHERE " + KEY + " FOR UPDATE")) {
      bindKey(s, p.account, p.container, p.name, version);
      try (ResultSet r = s.executeQuery()) {
        if (!r.next()) {
          throw new RetirementConflict("Manifest belongs to a different publication");
        }
        if (!MessageDigest.isEqual(r.getBytes(1), requested.hash)) {
          throw new RetirementConflict("Conflicting manifest for named version");
        }
        if (!MessageDigest.isEqual(r.getBytes(2), p.intentToken)) {
          throw new RetirementConflict("Manifest belongs to a different publication");
        }
      }
    }
  }

  /** A rejection raised by our transaction body, never by JDBC or commit. */
  static final class RetirementConflict extends SQLDataException {
    RetirementConflict(String message) {
      super(message);
    }
  }

  /**
   * Match the exact receipt visible to the supplied transaction without locking or reading {@code named_blobs_v2}.
   * A transaction can see its own uncommitted writes, and an older snapshot can miss a committed receipt.
   * To confirm publication, check in a fresh writer transaction before making any writes.
   */
  static boolean matchesReceipt(Connection c, PreparedRetirement p) throws SQLException {
    String placeholders = String.join(",", Collections.nCopies(p.versions.size(), "?"));
    String sql = "SELECT blob_name,version,payload_hash,publication_key FROM " + TABLE
        + " WHERE account_id=? AND container_id=? AND blob_name=? AND version IN (" + placeholders + ")";
    try (PreparedStatement s = c.prepareStatement(sql)) {
      s.setInt(1, p.account);
      s.setInt(2, p.container);
      s.setString(3, p.name);
      int parameter = 4;
      for (long version : p.versions.keySet()) {
        s.setLong(parameter++, version);
      }
      try (ResultSet r = s.executeQuery()) {
        int matched = 0;
        while (r.next()) {
          if (!p.name.equals(r.getString(1))) {
            return false;
          }
          long version = r.getLong(2);
          if (!MessageDigest.isEqual(r.getBytes(3), p.versions.get(version).hash) || !MessageDigest.isEqual(
              r.getBytes(4), p.intentToken)) {
            return false;
          }
          matched++;
        }
        return matched == p.versions.size();
      }
    }
  }

  static final class Manifest {
    final short account;
    final short container;
    final String name;
    final long version;
    final String root;
    final int count;
    final byte[] publicationKey;

    private Manifest(ResultSet r) throws SQLException {
      account = r.getShort(1);
      container = r.getShort(2);
      name = r.getString(3);
      version = r.getLong(4);
      root = Base64.getUrlEncoder().withoutPadding().encodeToString(r.getBytes(5));
      count = r.getInt(6);
      publicationKey = r.getBytes(7);
      if (count < 1 || count > MAX_CHILDREN) {
        throw new SQLDataException("Invalid manifest bounds: " + name + "/" + version);
      }

    }
  }

  /**
   * Binds the name and, for every requested version in canonical order, that version's content hash (root, count
   * and body, already bound together by {@link #hash}). Any difference in content, or in which versions are
   * grouped into this request, changes the token: two intents cannot impersonate each other merely by sharing a
   * version set or merely by sharing content.
   */
  private static byte[] intentToken(String name, Map<Long, PreparedVersion> versions) {
    MessageDigest d = sha256();
    byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
    d.update(ByteBuffer.allocate(Integer.BYTES).putInt(nameBytes.length).array());
    d.update(nameBytes);
    for (Map.Entry<Long, PreparedVersion> entry : versions.entrySet()) {
      d.update(ByteBuffer.allocate(Long.BYTES).putLong(entry.getKey()).array());
      d.update(entry.getValue().hash);
    }
    return d.digest();
  }

  /**
   * Recover a known publication by its exact tuple, without resolving the name or reading the original root. Every
   * row in this table is published by construction, so existence alone is sufficient.
   */
  Manifest getPublished(short account, short container, String name, long version) throws SQLException {
    String sql = "SELECT " + HEADER_COLUMNS + " FROM " + TABLE + " WHERE " + KEY;
    try (Connection c = db.getConnection()) {
      requireCommittedReads(c);
      try (PreparedStatement s = c.prepareStatement(sql)) {
        bindKey(s, account, container, Objects.requireNonNull(name, "name"), version);
        try (ResultSet r = s.executeQuery()) {
          if (!r.next()) {
            return null;
          }
          Manifest manifest = new Manifest(r);
          // The named table's VARCHAR key uses a PAD SPACE collation.
          return name.equals(manifest.name) ? manifest : null;
        }
      }
    }
  }

  /** Read the full ordered child list for one published manifest row; the caller owns any inspection progress. */
  List<String> read(Manifest m) throws SQLException {
    byte[] body;
    try (Connection c = db.getConnection()) {
      requireCommittedReads(c);
      try (PreparedStatement s = c.prepareStatement("SELECT payload,payload_hash FROM " + TABLE + " WHERE " + KEY)) {
        bindKey(s, m.account, m.container, m.name, m.version);
        try (ResultSet r = s.executeQuery()) {
          if (!r.next()) {
            throw new SQLDataException("Missing published manifest: " + m.name + "/" + m.version);
          }
          byte[] payload = r.getBytes(1);
          byte[] payloadHash = r.getBytes(2);
          if (!MessageDigest.isEqual(payloadHash, hash(m.account, m.container, m.name, m.version, m.count, m.root,
              payload))) {
            throw new SQLDataException("Manifest checksum mismatch: " + m.name + "/" + m.version);
          }
          body = payload;
        }
      }
    }
    ByteBuffer in = ByteBuffer.wrap(body);
    List<String> ids = new ArrayList<>(m.count);
    for (int i = 0; i < m.count; i++) {
      int length = in.hasRemaining() ? Byte.toUnsignedInt(in.get()) : 0;
      if (length == 0 || length > MAX_ID_BYTES || length > in.remaining()) {
        throw new SQLDataException("Invalid published child descriptor");
      }
      byte[] bytes = new byte[length];
      in.get(bytes);
      ids.add(Base64.getUrlEncoder().withoutPadding().encodeToString(bytes));
    }
    if (in.hasRemaining()) {
      throw new SQLDataException("Trailing bytes on published manifest");
    }
    return Collections.unmodifiableList(ids);
  }

  private static byte[] hash(short account, short container, String name, long version, int count, String root,
      byte[] body) {
    MessageDigest d = sha256();
    byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
    d.update(ByteBuffer.allocate(2 * Short.BYTES + Long.BYTES + 2 * Integer.BYTES)
        .putShort(account).putShort(container).putLong(version).putInt(count).putInt(nameBytes.length).array());
    d.update(nameBytes);
    d.update(root.getBytes(StandardCharsets.US_ASCII));
    d.update((byte) 0);
    return d.digest(body);
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new AssertionError(impossible);
    }
  }
}
