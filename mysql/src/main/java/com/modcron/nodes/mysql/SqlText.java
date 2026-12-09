// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The SQL of a MySQL Query node, read as MySQL and MariaDB read it: string constants ({@code '…'}
 * and {@code "…"}, with backslash escapes), quoted names ({@code `…`}) and comments ({@code --}
 * followed by a space, {@code #} and {@code /* *}{@code /}) are passed over, and outside them:
 *
 * <ul>
 *   <li>{@code :name} is a parameter, bound from the node's Parameters ({@code :=}, the assignment
 *       of a user variable, is not one);
 *   <li>{@code ;} ends a statement;
 *   <li>{@code ?} is refused (the database's own parameter mark: a value is written as {@code
 *       :name} here).
 * </ul>
 *
 * The SQL text itself is never changed by a message: values only ever reach the server as bound
 * parameters.
 */
final class SqlText {
  private SqlText() {}

  /**
   * One statement: its text as written, the pieces of its driver text around each parameter (one
   * more piece than parameters; a parameter is a {@code ?}, or several for a list), the
   * parameters' names, and whether each stands alone in the brackets of an {@code IN (…)}, where
   * a list of values is written as one {@code ?} for each (anywhere else a list is JSON text).
   */
  record Statement(String text, List<String> pieces, List<String> parameters, List<Boolean> inLists, int line) {
    /** The text for the driver, with this many {@code ?} for each parameter in order. */
    String driverText(int[] marks) {
      StringBuilder b = new StringBuilder(pieces.get(0));
      for (int i = 0; i < parameters.size(); i++) {
        b.append("?,".repeat(Math.max(marks[i], 1)), 0, 2 * Math.max(marks[i], 1) - 1);
        b.append(pieces.get(i + 1));
      }
      return b.toString();
    }

    /**
     * Whether it is a plain SELECT, which a simulation may run: its first word is SELECT (after
     * brackets and comments) and it has no INTO (a file or a variable to write).
     */
    boolean isPlainSelect() {
      return firstWord(text).equals("select") && !hasWord(text, "into");
    }
  }

  /** The statements, or the problem that stopped the reading, with its line and column. */
  record Parsed(List<Statement> statements, String problem, int line, int column) {
    Set<String> parameterNames() {
      Set<String> names = new LinkedHashSet<>();
      for (Statement s : statements) names.addAll(s.parameters());
      return names;
    }
  }

  /** Pieces and names while a statement is being read. */
  private static final class Building {
    final StringBuilder text = new StringBuilder();
    List<String> pieces = new ArrayList<>();
    StringBuilder piece = new StringBuilder();
    List<String> names = new ArrayList<>();
    List<Boolean> inLists = new ArrayList<>();
    int startLine = -1;

    void both(CharSequence part) {
      text.append(part);
      piece.append(part);
    }

    void parameter(String name, CharSequence written, boolean inList) {
      inLists.add(inList);
      text.append(written);
      pieces.add(piece.toString());
      piece = new StringBuilder();
      names.add(name);
    }

    void reset() {
      text.setLength(0);
      pieces = new ArrayList<>();
      piece = new StringBuilder();
      names = new ArrayList<>();
      inLists = new ArrayList<>();
      startLine = -1;
    }

    /** Whether the text so far ends with {@code IN (} (or {@code in(}). */
    boolean afterIn() {
      String t = SqlText.stripComments(text.toString()).stripTrailing();
      if (!t.endsWith("(")) return false;
      t = t.substring(0, t.length() - 1).stripTrailing();
      if (t.length() < 2 || !t.substring(t.length() - 2).equalsIgnoreCase("in")) return false;
      return t.length() == 2 || !identifierPart(t.charAt(t.length() - 3));
    }
  }

  static Parsed parse(String sql) {
    List<Statement> out = new ArrayList<>();
    String s = sql == null ? "" : sql;
    int n = s.length();
    Building b = new Building();
    int line = 1;
    int col = 1;
    int i = 0;
    while (i < n) {
      char c = s.charAt(i);
      char next = i + 1 < n ? s.charAt(i + 1) : '\0';
      int from = i;
      int fromLine = line;
      int fromCol = col;
      boolean comment = false;
      if (c == '#' || (c == '-' && next == '-' && dashComment(s, i))) { // to the end of the line
        comment = true;
        while (i < n && s.charAt(i) != '\n') i++;
      } else if (c == '/' && next == '*') {
        comment = true;
        char bang = i + 2 < n ? s.charAt(i + 2) : '\0';
        char bang2 = i + 3 < n ? s.charAt(i + 3) : '\0';
        if (bang == '!' || (bang == 'M' && bang2 == '!'))
          return new Parsed(
              out,
              "This is an executable comment (/*! … */), whose text the database runs: write the SQL"
                  + " out of it.",
              fromLine,
              fromCol);
        int end = s.indexOf("*/", i + 2);
        if (end < 0) return new Parsed(out, "This comment is never closed with */.", fromLine, fromCol);
        i = end + 2;
      } else if (c == '\'' || c == '"') {
        i = endOfQuoted(s, i, c, true);
        if (i < 0)
          return new Parsed(
              out,
              c == '\'' ? "This string constant is never closed with '." : "This string constant is never closed with \".",
              fromLine,
              fromCol);
      } else if (c == '`') {
        i = endOfQuoted(s, i, '`', false);
        if (i < 0) return new Parsed(out, "This quoted name is never closed with `.", fromLine, fromCol);
      } else if (c == ':' && next != '=' && identifierStart(next)) {
        int j = i + 1;
        while (j < n && identifierPart(s.charAt(j))) j++;
        if (b.startLine < 0) b.startLine = line;
        int k = j;
        while (k < n && Character.isWhitespace(s.charAt(k))) k++;
        b.parameter(s.substring(i + 1, j), s.substring(i, j), b.afterIn() && k < n && s.charAt(k) == ')');
        col += j - i;
        i = j;
        continue;
      } else if (c == '?') {
        return new Parsed(
            out,
            "A ? is the database's own parameter mark, which is not used here: write :name where a"
                + " value goes, and give it a row in Parameters.",
            fromLine,
            fromCol);
      } else if (c == ';') {
        add(out, b);
        b.reset();
        i++;
        col++;
        continue;
      } else {
        i++;
      }
      String part = s.substring(from, i);
      if (b.startLine < 0 && !comment && !part.isBlank()) b.startLine = fromLine;
      b.both(part);
      for (int k = 0; k < part.length(); k++) {
        if (part.charAt(k) == '\n') {
          line++;
          col = 1;
        } else {
          col++;
        }
      }
    }
    add(out, b);
    return new Parsed(out, null, 0, 0);
  }

  /** {@code --} starts a comment only when a space, a control character or the end follows. */
  private static boolean dashComment(String s, int i) {
    if (i + 2 >= s.length()) return true;
    char c = s.charAt(i + 2);
    return Character.isWhitespace(c) || Character.isISOControl(c);
  }

  private static void add(List<Statement> out, Building b) {
    String t = b.text.toString().strip();
    if (t.isEmpty() || stripComments(t).isBlank()) return;
    List<String> pieces = new ArrayList<>(b.pieces);
    pieces.add(b.piece.toString());
    // the text is stripped; the pieces keep the spaces around the statement, which are harmless
    out.add(new Statement(t, List.copyOf(pieces), List.copyOf(b.names), List.copyOf(b.inLists), b.startLine < 0 ? 1 : b.startLine));
  }

  /** The index just after the closing quote, or -1 if there is none. */
  private static int endOfQuoted(String s, int start, char quote, boolean backslashEscapes) {
    int i = start + 1;
    while (i < s.length()) {
      char c = s.charAt(i);
      if (backslashEscapes && c == '\\') {
        i += 2;
        continue;
      }
      if (c == quote) {
        if (i + 1 < s.length() && s.charAt(i + 1) == quote) {
          i += 2; // a doubled quote is one quote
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
    return Character.isLetterOrDigit(c) || c == '_' || c == '$';
  }

  /** The first word of a statement, in lower case, after comments and opening brackets. */
  static String firstWord(String statement) {
    String t = stripComments(statement).strip();
    int i = 0;
    while (i < t.length() && (t.charAt(i) == '(' || Character.isWhitespace(t.charAt(i)))) i++;
    int j = i;
    while (j < t.length() && Character.isLetter(t.charAt(j))) j++;
    return t.substring(i, j).toLowerCase(Locale.ROOT);
  }

  /** Whether the word is in the statement outside strings, quoted names and comments. */
  static boolean hasWord(String statement, String word) {
    String t = stripComments(statement);
    StringBuilder code = new StringBuilder();
    int i = 0;
    while (i < t.length()) {
      char c = t.charAt(i);
      if (c == '\'' || c == '"' || c == '`') {
        int end = endOfQuoted(t, i, c, c != '`');
        i = end < 0 ? t.length() : end;
        code.append(' ');
      } else {
        code.append(c);
        i++;
      }
    }
    int at = 0;
    String lower = code.toString().toLowerCase(Locale.ROOT);
    while ((at = lower.indexOf(word, at)) >= 0) {
      boolean before = at == 0 || !identifierPart(lower.charAt(at - 1));
      int e = at + word.length();
      boolean after = e >= lower.length() || !identifierPart(lower.charAt(e));
      if (before && after) return true;
      at = e;
    }
    return false;
  }

  /** The text without its comments (strings and quoted names kept as they are). */
  static String stripComments(String s) {
    StringBuilder b = new StringBuilder();
    int i = 0;
    while (i < s.length()) {
      char c = s.charAt(i);
      char next = i + 1 < s.length() ? s.charAt(i + 1) : '\0';
      if (c == '#' || (c == '-' && next == '-' && dashComment(s, i))) {
        while (i < s.length() && s.charAt(i) != '\n') i++;
        b.append(' ');
      } else if (c == '/' && next == '*') {
        int end = s.indexOf("*/", i + 2);
        i = end < 0 ? s.length() : end + 2;
        b.append(' ');
      } else if (c == '\'' || c == '"' || c == '`') {
        int end = endOfQuoted(s, i, c, c != '`');
        int to = end < 0 ? s.length() : end;
        b.append(s, i, to);
        i = to;
      } else {
        b.append(c);
        i++;
      }
    }
    return b.toString();
  }
}
