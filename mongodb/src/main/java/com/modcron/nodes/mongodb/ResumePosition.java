// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.bson.BsonDocument;

/**
 * Where a MongoDB In node has got to: the change stream's resume token, kept in the plugin's own
 * data folder (which stays across upgrades of the plugin) in a file for the node. The token is kept
 * with a fingerprint of what the stream watches (database, collection, filter, operations), so a
 * token is never used for another stream. Written whole to a temporary file and moved into place.
 */
final class ResumePosition {
  private final Path file;
  private final String fingerprint;

  ResumePosition(Path folder, String nodeId, String database, String collection, String filter, String operations) {
    String safe = nodeId.replaceAll("[^A-Za-z0-9._-]", "_");
    if (safe.length() > 100) safe = safe.substring(0, 100);
    this.file = folder.resolve("mongodb-in-" + safe + ".json");
    this.fingerprint = sha256(database + "\n" + collection + "\n" + filter + "\n" + operations);
  }

  /** The saved token, or null: none saved, saved for another stream, or not readable. */
  BsonDocument read() {
    try {
      if (!Files.isRegularFile(file) || Files.size(file) > 64 * 1024) return null;
      BsonDocument d = BsonDocument.parse(Files.readString(file, StandardCharsets.UTF_8));
      if (!d.isString("fingerprint") || !fingerprint.equals(d.getString("fingerprint").getValue())) return null;
      return d.isDocument("token") ? d.getDocument("token") : null;
    } catch (IOException | RuntimeException e) {
      return null;
    }
  }

  /** When the token was saved, or null if that is not known. */
  java.time.Instant savedAt() {
    try {
      if (!Files.isRegularFile(file)) return null;
      BsonDocument d = BsonDocument.parse(Files.readString(file, StandardCharsets.UTF_8));
      return d.isNumber("savedAt") ? java.time.Instant.ofEpochMilli(d.getNumber("savedAt").longValue()) : null;
    } catch (IOException | RuntimeException e) {
      return null;
    }
  }

  /** Keeps the token; false if it could not be written. */
  boolean write(BsonDocument token) {
    try {
      BsonDocument d = new BsonDocument();
      d.put("fingerprint", new org.bson.BsonString(fingerprint));
      d.put("token", token);
      d.put("savedAt", new org.bson.BsonInt64(System.currentTimeMillis()));
      Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
      Files.writeString(tmp, d.toJson(), StandardCharsets.UTF_8);
      try {
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
      }
      return true;
    } catch (IOException | RuntimeException e) {
      return false;
    }
  }

  /** Forgets the token. */
  void clear() {
    try {
      Files.deleteIfExists(file);
    } catch (IOException ignored) {
      // nothing to do
    }
  }

  private static String sha256(String s) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
