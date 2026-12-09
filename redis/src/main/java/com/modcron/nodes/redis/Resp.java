// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Redis's protocol (RESP2), the part a client needs: a command goes out as a list of byte strings,
 * and a reply is read with a budget. The budget is what makes a reply bounded: every length a
 * reply announces is checked against what is left of the budget <b>before</b> anything is
 * allocated for it, so a reply over the limit is refused after reading no more than the limit, never
 * held in memory.
 */
final class Resp {
  private Resp() {}

  /** A reply (or part of one) that comes to more than the budget allowed. */
  static final class TooBig extends IOException {
    private static final long serialVersionUID = 1L;
    /** What the reply announced, when it announced a length; else -1. */
    final long announced;

    TooBig(long announced) {
      super("The reply is larger than the limit");
      this.announced = announced;
    }
  }

  /** The other end sent something that is not the protocol. */
  static final class ProtocolError extends IOException {
    private static final long serialVersionUID = 1L;

    ProtocolError(String what) {
      super(what);
    }
  }

  /** What a part of a reply costs besides its bytes: its header and its place in a list. */
  static final int OVERHEAD = 16;

  /** The deepest list in a list a reply may have. */
  static final int MOST_DEPTH = 16;

  /** A command on the wire: an array of bulk strings. */
  static void write(OutputStream out, List<byte[]> args) throws IOException {
    out.write('*');
    number(out, args.size());
    for (byte[] a : args) {
      out.write('$');
      number(out, a.length);
      out.write(a);
      out.write('\r');
      out.write('\n');
    }
  }

  private static void number(OutputStream out, long n) throws IOException {
    out.write(Long.toString(n).getBytes(StandardCharsets.US_ASCII));
    out.write('\r');
    out.write('\n');
  }

  /** What is left of a reply's allowance as it is read. */
  static final class Budget {
    long left;

    Budget(long bytes) {
      this.left = bytes;
    }

    /** Refuses unless {@code n} bytes are left, taking none. */
    void require(long n, long announced) throws TooBig {
      if (n > left) {
        left = 0;
        throw new TooBig(announced);
      }
    }

    /** Takes {@code n} bytes of the allowance; refuses before the caller allocates them. */
    void take(long n, long announced) throws TooBig {
      if (n > left) {
        left = 0;
        throw new TooBig(announced);
      }
      left -= n;
    }
  }

  /** Reads replies from a stream, with a buffer of its own. */
  static final class Reader {
    private final InputStream in;
    private final byte[] buf = new byte[8192];
    private int pos;
    private int end;
    /** When above 0: a bulk longer than this is read and thrown away, and reads as {@link Reply.Skipped}. */
    private long skipOver;

    Reader(InputStream in) {
      this.in = in;
    }

    /** Whether bytes are waiting to be read without waiting on the network. */
    boolean buffered() {
      return pos < end;
    }

    /**
     * Waits until a byte is there to read, within the stream's own time limit; false if none came.
     * Nothing is consumed, so the reader is never left half way through a reply.
     */
    boolean await() throws IOException {
      if (pos < end) return true;
      try {
        fill();
        return true;
      } catch (java.net.SocketTimeoutException e) {
        return false;
      }
    }

    /** From now on a bulk longer than this is skipped (0: never). */
    void skipBulksOver(long bytes) {
      this.skipOver = bytes;
    }

    private int fill() throws IOException {
      int n = in.read(buf, 0, buf.length);
      if (n < 0) throw new java.io.EOFException("The connection was closed by the server");
      pos = 0;
      end = n;
      return n;
    }

    private int read1() throws IOException {
      if (pos == end) fill();
      return buf[pos++];
    }

    /** One line without its CRLF, at most 64 KiB (a status or error line, or a length). */
    private String line(Budget b) throws IOException {
      StringBuilder s = new StringBuilder();
      while (true) {
        int c = read1();
        if (c == '\r') {
          if (read1() != '\n') throw new ProtocolError("A line of the reply does not end in a line break");
          return s.toString();
        }
        if (s.length() >= 65536) throw new TooBig(-1);
        s.append((char) (c & 0xFF));
      }
    }

    private long length(String l) throws IOException {
      try {
        return Long.parseLong(l);
      } catch (NumberFormatException e) {
        throw new ProtocolError("The reply has a length that is not a number");
      }
    }

    /** Reads one reply, charging its size to the budget. */
    Reply read(Budget b) throws IOException {
      return read(b, 0);
    }

    private Reply read(Budget b, int depth) throws IOException {
      if (depth > MOST_DEPTH) throw new ProtocolError("The reply has lists nested too deep");
      int type = read1();
      switch (type) {
        case '+': {
          String l = line(b);
          b.take(OVERHEAD + l.length(), l.length());
          return new Reply.Status(l);
        }
        case '-': {
          String l = line(b);
          b.take(OVERHEAD + l.length(), l.length());
          return new Reply.Failure(l);
        }
        case ':': {
          b.take(OVERHEAD, -1);
          return new Reply.Integer(length(line(b)));
        }
        case '$': {
          long len = length(line(b));
          if (len < 0) {
            b.take(OVERHEAD, -1);
            return new Reply.Bulk(null);
          }
          if (skipOver > 0 && len > skipOver) {
            discard(len + 2);
            return new Reply.Skipped(len);
          }
          b.take(OVERHEAD + len, len);
          byte[] bytes = new byte[(int) len];
          int got = 0;
          while (got < bytes.length) {
            if (pos == end) fill();
            int n = Math.min(end - pos, bytes.length - got);
            System.arraycopy(buf, pos, bytes, got, n);
            pos += n;
            got += n;
          }
          if (read1() != '\r' || read1() != '\n') throw new ProtocolError("A bulk of the reply does not end in a line break");
          return new Reply.Bulk(bytes);
        }
        case '*': {
          long n = length(line(b));
          if (n < 0) {
            b.take(OVERHEAD, -1);
            return new Reply.Items(null);
          }
          // each element costs at least its overhead: a count the allowance cannot pay is refused before a list is made
          b.require(n * OVERHEAD, n);
          b.take(OVERHEAD, n);
          List<Reply> items = new ArrayList<>((int) Math.min(n, 256));
          for (long i = 0; i < n; i++) items.add(read(b, depth + 1));
          return new Reply.Items(items);
        }
        default:
          throw new ProtocolError("The reply starts with something that is not part of the Redis protocol");
      }
    }

    private void discard(long n) throws IOException {
      long left = n;
      while (left > 0) {
        if (pos == end) fill();
        int k = (int) Math.min(end - pos, left);
        pos += k;
        left -= k;
      }
    }
  }
}
