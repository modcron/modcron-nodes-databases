// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * The SQL of a PostgreSQL Query node, read as PostgreSQL reads it: string constants ({@code '…'},
 * {@code E'…'}), quoted names ({@code "…"}), dollar-quoted text ({@code $tag$…$tag$}) and comments
 * ({@code --} and nested {@code /* *}{@code /}) are passed over, and outside them:
 *
 * <ul>
 *   <li>{@code :name} is a parameter, bound from the node's Parameters (never {@code ::type}, a
 *       cast);
 *   <li>{@code ;} ends a statement;
 *   <li>{@code ?} (a JSON operator such as {@code ?|}) is kept as it is.
 * </ul>
 *
 * The SQL text itself is never changed by a message: values only ever reach the server as bound
 * parameters.
 */
final class SqlText {
  private SqlText() {}

  /** One statement: its text for the driver (with {@code ?} for each parameter) and its names. */
  record Statement(String text, String driverText, List<String> parameters, int line) {
    /** Whether it is a plain SELECT: its first word is SELECT (after brackets and comments). */
    boolean isPlainSelect() {
      return firstWord(text).equals("select");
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

  static Parsed parse(String sql) {
    List<Statement> out = new ArrayList<>();
    String s = sql == null ? "" : sql;
    int n = s.length();
    StringBuilder text = new StringBuilder();
    StringBuilder driver = new StringBuilder();
    List<String> names = new ArrayList<>();
    int line = 1;
    int col = 1;
    int startLine = -1;
    int i = 0;
    while (i < n) {
      char c = s.charAt(i);
      char next = i + 1 < n ? s.charAt(i + 1) : '\0';
      int from = i;
      int fromLine = line;
      int fromCol = col;
      boolean comment = (c == '-' && next == '-') || (c == '/' && next == '*');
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
        if (depth > 0) return new Parsed(out, "This comment is never closed with */.", fromLine, fromCol);
      } else if (c == '\'') {
        boolean escapes = from > 0 && (s.charAt(from - 1) == 'E' || s.charAt(from - 1) == 'e')
            && (from < 2 || !identifierPart(s.charAt(from - 2)));
        i = endOfQuoted(s, i, '\'', escapes);
        if (i < 0) return new Parsed(out, "This string constant is never closed with '.", fromLine, fromCol);
      } else if (c == '"') {
        i = endOfQuoted(s, i, '"', false);
        if (i < 0) return new Parsed(out, "This quoted name is never closed with \".", fromLine, fromCol);
      } else if (c == '$' && (from == 0 || !identifierPart(s.charAt(from - 1))) && dollarTag(s, i) != null) {
        String tag = dollarTag(s, i);
        int end = s.indexOf(tag, i + tag.length());
        if (end < 0) return new Parsed(out, "This dollar-quoted text is never closed with " + tag + ".", fromLine, fromCol);
        i = end + tag.length();
      } else if (c == ':' && next == ':') { // a cast, ::type
        i += 2;
      } else if (c == ':' && identifierStart(next)) {
        int j = i + 1;
        while (j < n && identifierPart(s.charAt(j))) j++;
        String name = s.substring(i + 1, j);
        if (startLine < 0) startLine = line;
        names.add(name);
        text.append(s, i, j);
        driver.append('?');
        col += j - i;
        i = j;
        continue;
      } else if (c == '?') {
        if (startLine < 0) startLine = line;
        text.append('?');
        driver.append("??"); // the driver's way to write a ? that is no parameter
        i++;
        col++;
        continue;
      } else if (c == ';') {
        add(out, text, driver, names, startLine);
        text.setLength(0);
        driver.setLength(0);
        names = new ArrayList<>();
        startLine = -1;
        i++;
        col++;
        continue;
      } else {
        i++;
      }
      String part = s.substring(from, i);
      if (startLine < 0 && !comment && !part.isBlank()) startLine = fromLine;
      text.append(part);
      driver.append(part);
      for (int k = 0; k < part.length(); k++) {
        if (part.charAt(k) == '\n') {
          line++;
          col = 1;
        } else {
          col++;
        }
      }
    }
    add(out, text, driver, names, startLine);
    return new Parsed(out, null, 0, 0);
  }

  private static void add(List<Statement> out, StringBuilder text, StringBuilder driver, List<String> names, int line) {
    String t = text.toString().strip();
    if (t.isEmpty() || onlyComments(t)) return;
    out.add(new Statement(t, driver.toString().strip(), List.copyOf(names), line < 0 ? 1 : line));
  }

  /** Whether the text holds nothing but comments and spaces. */
  private static boolean onlyComments(String t) {
    return stripComments(t).isBlank();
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

  /** The dollar-quote tag starting here ({@code $$} or {@code $tag$}), or null if none. */
  private static String dollarTag(String s, int i) {
    int j = i + 1;
    if (j < s.length() && s.charAt(j) == '$') return "$$";
    if (j >= s.length() || !identifierStart(s.charAt(j))) return null; // $1 is a parameter number
    while (j < s.length() && identifierPart(s.charAt(j)) && s.charAt(j) != '$') j++;
    if (j < s.length() && s.charAt(j) == '$') return s.substring(i, j + 1);
    return null;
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

  /** The text without its comments (strings and quoted names kept as they are). */
  static String stripComments(String s) {
    StringBuilder b = new StringBuilder();
    int i = 0;
    while (i < s.length()) {
      char c = s.charAt(i);
      char next = i + 1 < s.length() ? s.charAt(i + 1) : '\0';
      if (c == '-' && next == '-') {
        while (i < s.length() && s.charAt(i) != '\n') i++;
        b.append(' ');
      } else if (c == '/' && next == '*') {
        int depth = 0;
        do {
          if (i + 1 < s.length() && s.charAt(i) == '/' && s.charAt(i + 1) == '*') {
            depth++;
            i += 2;
          } else if (i + 1 < s.length() && s.charAt(i) == '*' && s.charAt(i + 1) == '/') {
            depth--;
            i += 2;
          } else {
            i++;
          }
        } while (depth > 0 && i < s.length());
        b.append(' ');
      } else if (c == '\'' || c == '"') {
        int end = endOfQuoted(s, i, c, false);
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
