// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.util.List;

/** One reply of Redis, as the protocol (RESP2) has them. */
sealed interface Reply {
  /** A status line such as OK. */
  record Status(String text) implements Reply {}

  /** An error line such as "ERR unknown command" or "WRONGPASS …". */
  record Failure(String text) implements Reply {}

  record Integer(long value) implements Reply {}

  /** Bytes; null is Redis's nil. */
  record Bulk(byte[] bytes) implements Reply {}

  /** A list; null is Redis's nil list. */
  record Items(List<Reply> items) implements Reply {}

  /** A bulk that was longer than allowed and was read and thrown away (Redis In only). */
  record Skipped(long length) implements Reply {}
}
