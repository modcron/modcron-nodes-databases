// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The SQL of a SQL Server Query node, read as Transact-SQL reads it: string constants ({@code
 * '…'}, {@code N'…'}; a quote inside is written twice), quoted names ({@code "…"} and {@code […]},
 * a closing bracket inside written twice) and comments ({@code --} and nested {@code /* *}{@code /})
 * are passed over, and outside them:
 *
 * <ul>
 *   <li>{@code :name} is a parameter, bound from the node's Parameters (not {@code ::}, which
 *       T-SQL uses for a type's own members, nor a colon straight after a word, as in a label);
 *   <li>{@code ?} is refused: it is no part of T-SQL, and the driver would take it for a parameter
 *       of its own;
 *   <li>{@code GO} alone on a line is refused: it is a command of the sqlcmd and SSMS tools, which
 *       the server does not know.
 * </ul>
 *
 * The SQL is sent as one batch (it may hold several statements) and is never changed by a message:
 * values only ever reach the server as bound parameters. A parameter holding a list is written as
 * a list of parameters, {@code IN (:ids)} becoming {@code IN (?, ?, ?)}.
 */
final class SqlText {
  private SqlText() {}

  /**
   * The batch read: its text as written, the pieces between its parameters (one more piece than
   * there are parameters), and the parameters' names in order.
   */
  record Batch(String text, List<String> pieces, List<String> parameters, List<String> words) {
    /**
     * The text for the driver: {@code ?} for each parameter, a list of values {@code ?, ?, ?}.
     * {@code counts} is how many values each parameter has, in order (1 when it is a single value).
     */
    String driverText(int[] counts) {
      StringBuilder b = new StringBuilder(pieces.get(0));
      for (int i = 0; i < parameters.size(); i++) {
        for (int k = 0; k < counts[i]; k++) b.append(k == 0 ? "?" : ", ?");
        b.append(pieces.get(i + 1));
      }
      return b.toString();
    }

    /** The statement words outside strings, names and comments, in lower case. */
    boolean has(String word) {
      return words.contains(word);
    }

    /**
     * Whether it is a plain read, the only thing a test run executes: one statement that starts
     * with SELECT or WITH (no {@code ;} but a last one, so no second statement), and none of the
     * words that write, call, change the session or reach beyond the database appear in it (a
     * batch can hold more than one statement without a {@code ;}). {@code NEXT VALUE FOR} takes a
     * sequence's next number, which a rollback does not give back.
     */
    boolean isPlainSelect() {
      if (words.isEmpty() || !(words.get(0).equals("select") || words.get(0).equals("with"))) return false;
      for (int i = 0; i < words.size() - 1; i++) if (words.get(i).equals(";")) return false;
      for (String w : words) if (NOT_IN_A_READ.contains(w)) return false;
      for (int i = 0; i + 1 < words.size(); i++)
        if (words.get(i).equals("next") && words.get(i + 1).equals("value")) return false;
      return true;
    }
  }

  /** Words that start something other than a read, or reach other servers or files. */
  private static final Set<String> NOT_IN_A_READ =
      Set.of(
          "into", "insert", "update", "delete", "merge", "truncate", "drop", "create", "alter",
          "exec", "execute", "grant", "revoke", "deny", "backup", "restore", "dbcc", "kill",
          "shutdown", "waitfor", "set", "declare", "bulk", "use", "begin", "commit", "rollback",
          "save", "reconfigure", "print", "raiserror", "throw", "writetext", "updatetext",
          "readtext", "setuser", "checkpoint", "open", "close", "deallocate", "goto",
          "return", "openrowset", "openquery", "opendatasource", "revert", "if", "while", "break",
          "continue");

  /** The batch, or the problem that stopped the reading, with its line and column. */
  record Parsed(Batch batch, String problem, int line, int column) {
    Set<String> parameterNames() {
      return batch == null ? Set.of() : new LinkedHashSet<>(batch.parameters());
    }

    boolean isEmpty() {
      return batch == null || batch.words().isEmpty();
    }
  }

  static Parsed parse(String sql) {
    String s = sql == null ? "" : sql;
    int n = s.length();
    List<String> pieces = new ArrayList<>();
    List<String> names = new ArrayList<>();
    List<String> words = new ArrayList<>();
    StringBuilder piece = new StringBuilder();
    int line = 1;
    int col = 1;
    int i = 0;
    while (i < n) {
      char c = s.charAt(i);
      char next = i + 1 < n ? s.charAt(i + 1) : '\0';
      int from = i;
      int fromLine = line;
      int fromCol = col;
      if (c == '-' && next == '-') { // to the end of the line
        while (i < n && s.charAt(i) != '\n') i++;
      } else if (c == '/' && next == '*') { // nested block comment
        int depth = 0;
        do {
          if (i + 1 < n && s.charAt(i) == '/' && s.charAt(i + 1) == '*') {
            depth++;
            i += 2;
          } else if (i + 1 < n && s.charAt(i) == '*' && s.charAt(i + 1) == '/') {
            depth--;
            i += 2;
          } else {
            i++;
          }
        } while (depth > 0 && i < n);
        if (depth > 0) return new Parsed(null, "This comment is never closed with */.", fromLine, fromCol);
      } else if (c == '\'') {
        i = endOfQuoted(s, i, '\'', '\'');
        if (i < 0) return new Parsed(null, "This string constant is never closed with '.", fromLine, fromCol);
        words.add("'"); // a value stands where a word would
      } else if (c == '"') {
        i = endOfQuoted(s, i, '"', '"');
        if (i < 0) return new Parsed(null, "This quoted name is never closed with \".", fromLine, fromCol);
        words.add("\"");
      } else if (c == '[') {
        i = endOfQuoted(s, i, ']', ']');
        if (i < 0) return new Parsed(null, "This name in brackets is never closed with ].", fromLine, fromCol);
        words.add("[");
      } else if (c == ':' && next == ':') {
        i += 2;
      } else if (c == ':' && identifierStart(next) && (from == 0 || !identifierPart(s.charAt(from - 1)))) {
        int j = i + 1;
        while (j < n && (Character.isLetterOrDigit(s.charAt(j)) || s.charAt(j) == '_')) j++;
        names.add(s.substring(i + 1, j));
        pieces.add(piece.toString());
        piece.setLength(0);
        words.add("?");
        col += j - i;
        i = j;
        continue;
      } else if (c == '?') {
        return new Parsed(
            null,
            "A ? is not part of SQL Server's SQL here: write :name where a value goes.",
            fromLine,
            fromCol);
      } else if (identifierStart(c) || c == '@' || c == '#') {
        int j = i + 1;
        while (j < n && identifierPart(s.charAt(j))) j++;
        String word = s.substring(i, j);
        if (c != '@' && c != '#') words.add(word.toLowerCase(Locale.ROOT));
        else words.add("@");
        if (word.equalsIgnoreCase("go") && aloneOnLine(s, i, j))
          return new Parsed(
              null,
              "GO is a command of sqlcmd and SSMS, not of the server: remove it, or put each batch in"
                  + " its own node.",
              fromLine,
              fromCol);
        i = j;
      } else if (c == ';') {
        words.add(";");
        i++;
      } else {
        i++;
      }
      String part = s.substring(from, i);
      piece.append(part);
      for (int k = 0; k < part.length(); k++) {
        if (part.charAt(k) == '\n') {
          line++;
          col = 1;
        } else {
          col++;
        }
      }
    }
    pieces.add(piece.toString());
    return new Parsed(new Batch(s, List.copyOf(pieces), List.copyOf(names), List.copyOf(words)), null, 0, 0);
  }

  /** Whether the word at [from, to) is the only thing on its line (besides white space or a {@code ;}). */
  private static boolean aloneOnLine(String s, int from, int to) {
    int a = from;
    while (a > 0 && s.charAt(a - 1) != '\n') {
      if (!Character.isWhitespace(s.charAt(a - 1))) return false;
      a--;
    }
    int b = to;
    while (b < s.length() && s.charAt(b) != '\n') {
      if (!Character.isWhitespace(s.charAt(b)) && s.charAt(b) != ';') return false;
      b++;
    }
    return true;
  }

  /** The index just after the closing quote (a doubled closing quote is one), or -1 if there is none. */
  private static int endOfQuoted(String s, int start, char open, char close) {
    int i = start + 1;
    while (i < s.length()) {
      char c = s.charAt(i);
      if (c == close) {
        if (i + 1 < s.length() && s.charAt(i + 1) == close) {
          i += 2;
          continue;
        }
        return i + 1;
      }
      i++;
    }
    return -1;
  }

  static boolean identifierStart(char c) {
    return Character.isLetter(c) || c == '_';
  }

  static boolean identifierPart(char c) {
    return Character.isLetterOrDigit(c) || c == '_' || c == '$' || c == '#' || c == '@';
  }
}
