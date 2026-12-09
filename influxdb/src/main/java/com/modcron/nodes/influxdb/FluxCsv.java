// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.node.NodeError;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Reads the annotated CSV a Flux query answers with (annotations: datatype): one or more tables,
 * each with its own {@code #datatype} line and header, separated by an empty line. Every data row
 * becomes an object by column name, its values typed by the datatype; an empty cell is null. The
 * leading empty column and the {@code result} column are left out; {@code table} stays, so rows can
 * be grouped. An error table (columns {@code error}, {@code reference}) is the words of the failure.
 */
final class FluxCsv {
  private FluxCsv() {}

  private static final JsonNodeFactory F = JsonNodeFactory.instance;

  /** Refusing more rows than allowed, in words, is the caller's: this tells how many it counted. */
  static final class TooMany extends Exception {
    private static final long serialVersionUID = 1L;
  }

  /**
   * The rows of an answer.
   *
   * @param most the most rows to read; one more is a {@link TooMany}
   */
  static List<ObjectNode> rows(InputStream answer, int most) throws NodeError, TooMany {
    List<ObjectNode> rows = new ArrayList<>();
    try (Reader in = new InputStreamReader(answer, StandardCharsets.UTF_8)) {
      Records records = new Records(in);
      List<String> types = null;
      List<String> header = null;
      List<String> record;
      while ((record = records.next()) != null) {
        if (record.size() == 1 && record.getFirst().isEmpty()) { // an empty line ends a table
          types = null;
          header = null;
          continue;
        }
        String first = record.getFirst();
        if (first.startsWith("#")) {
          if (first.equals("#datatype")) types = record;
          continue; // other annotations are not asked for, and ignored
        }
        if (header == null) {
          header = record;
          continue;
        }
        if (header.size() >= 3 && header.get(1).equals("error")) throw failure(record, header);
        ObjectNode row = F.objectNode();
        for (int i = 1; i < header.size() && i < record.size(); i++) {
          String name = header.get(i);
          if (name.equals("result")) continue;
          row.set(name, value(record.get(i), types == null || i >= types.size() ? "string" : types.get(i)));
        }
        if (rows.size() == most) throw new TooMany();
        rows.add(row);
      }
    } catch (IOException e) {
      throw new NodeError("InfluxDB's answer could not be read: " + com.modcron.kit.Why.of(e), e);
    }
    return rows;
  }

  private static NodeError failure(List<String> record, List<String> header) {
    String message = record.size() > 1 ? record.get(1) : "";
    String ref = record.size() > 2 && !record.get(2).isEmpty() ? " (reference " + record.get(2) + ")" : "";
    return new NodeError("InfluxDB could not run the query: " + (message.isEmpty() ? "no reason given" : message) + ref);
  }

  private static JsonNode value(String cell, String type) {
    if (cell.isEmpty()) return F.nullNode();
    try {
      return switch (type) {
        case "long" -> F.numberNode(Long.parseLong(cell));
        case "unsignedLong" -> {
          java.math.BigInteger b = new java.math.BigInteger(cell);
          yield b.bitLength() < 64 ? F.numberNode(b.longValue()) : F.numberNode(b);
        }
        case "double" -> {
          double d = Double.parseDouble(cell);
          yield Double.isNaN(d) || Double.isInfinite(d) ? F.stringNode(cell) : F.numberNode(d);
        }
        case "boolean" -> F.booleanNode(cell.equals("true"));
        default -> F.stringNode(cell);
      };
    } catch (NumberFormatException e) {
      return F.stringNode(cell);
    }
  }

  /** CSV records (RFC 4180: quoted cells may hold commas, quotes as "" and line breaks). */
  private static final class Records {
    private final Reader in;
    private int peek = -2;

    Records(Reader in) {
      this.in = in;
    }

    private int read() throws IOException {
      if (peek != -2) {
        int c = peek;
        peek = -2;
        return c;
      }
      return in.read();
    }

    /** The next record, or null at the end. An empty line is a record of one empty cell. */
    List<String> next() throws IOException {
      int c = read();
      if (c < 0) return null;
      List<String> cells = new ArrayList<>();
      StringBuilder cell = new StringBuilder();
      boolean quoted = false;
      while (true) {
        if (c < 0) {
          cells.add(cell.toString());
          return cells;
        }
        if (quoted) {
          if (c == '"') {
            int n = read();
            if (n == '"') cell.append('"');
            else {
              quoted = false;
              peek = n;
            }
          } else if (c == '\r') {
            // InfluxDB's CSV writer ends a line break inside a quoted cell with CRLF (Go's encoding/csv does
            // that for \n): it is the \n that was stored
            int n = read();
            if (n != '\n') cell.append('\r');
            peek = n == '\n' ? -2 : n;
            if (n == '\n') cell.append('\n');
          } else cell.append((char) c);
        } else if (c == '"' && cell.isEmpty()) {
          quoted = true;
        } else if (c == ',') {
          cells.add(cell.toString());
          cell.setLength(0);
        } else if (c == '\n') {
          cells.add(cell.toString());
          return cells;
        } else if (c == '\r') {
          // part of CRLF; the \n ends the record
        } else cell.append((char) c);
        c = read();
      }
    }
  }
}
