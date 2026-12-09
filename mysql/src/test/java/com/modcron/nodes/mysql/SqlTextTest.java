// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Reading SQL as MySQL and MariaDB do: parameters, strings, quoted names, comments, statements. */
class SqlTextTest {
  static SqlText.Statement one(String sql) {
    SqlText.Parsed p = SqlText.parse(sql);
    assertThat(p.problem()).isNull();
    assertThat(p.statements()).hasSize(1);
    return p.statements().getFirst();
  }

  static String driver(SqlText.Statement s, int... marks) {
    return s.driverText(marks.length == 0 ? java.util.stream.IntStream.range(0, s.parameters().size()).map(i -> 1).toArray() : marks);
  }

  @Test
  void namesBecomeDriverPlaceholdersInOrder() {
    var s = one("SELECT * FROM t WHERE a = :a AND b = :b_2 OR a = :a");
    assertThat(s.parameters()).containsExactly("a", "b_2", "a");
    assertThat(driver(s)).isEqualTo("SELECT * FROM t WHERE a = ? AND b = ? OR a = ?");
  }

  @Test
  void aListIsWrittenWithOnePlaceholderForEachValue() {
    var s = one("SELECT * FROM t WHERE a IN (:ids) AND b = :b");
    assertThat(driver(s, 3, 1)).isEqualTo("SELECT * FROM t WHERE a IN (?,?,?) AND b = ?");
    assertThat(driver(s, 1, 1)).isEqualTo("SELECT * FROM t WHERE a IN (?) AND b = ?");
  }

  @Test
  void stringsNamesAndCommentsHoldNoParameters() {
    var s =
        one(
            "SELECT :x, ':no', \"x:no\", `col:no`, 'it''s :no', 'a\\':no', 'tab' # :no ;\n"
                + " -- :no ;\n /* :no ; */ , @v := 1 FROM t");
    assertThat(s.parameters()).containsExactly("x");
    assertThat(driver(s)).startsWith("SELECT ?, ':no'").contains("@v := 1");
  }

  @Test
  void aDoubleDashNeedsASpaceToBeAComment() {
    // 5--:a is 5 minus minus :a
    var s = one("SELECT 5--:a");
    assertThat(s.parameters()).containsExactly("a");
    assertThat(one("SELECT 5-- :a").parameters()).isEmpty();
  }

  @Test
  void aQuestionMarkIsRefusedWithItsPlace() {
    var p = SqlText.parse("SELECT 1,\n  ? FROM t");
    assertThat(p.problem()).startsWith("A ? is the database's own parameter mark");
    assertThat(List.of(p.line(), p.column())).containsExactly(2, 3);
    assertThat(SqlText.parse("SELECT '?' AS q").problem()).isNull();
  }

  @Test
  void executableCommentsAreRefused() {
    assertThat(SqlText.parse("SELECT /*!50000 1 */").problem()).startsWith("This is an executable comment");
    assertThat(SqlText.parse("SELECT /*M! 1 */").problem()).startsWith("This is an executable comment");
    assertThat(SqlText.parse("SELECT /*+ MAX_EXECUTION_TIME(10) */ 1").problem()).isNull();
  }

  @Test
  void statementsAreSplitOnSemicolonsOutsideQuotes() {
    var p = SqlText.parse("INSERT INTO t VALUES (';');\n\nUPDATE t SET a = :a; # done\n");
    assertThat(p.statements()).extracting(SqlText.Statement::text).containsExactly("INSERT INTO t VALUES (';')", "UPDATE t SET a = :a");
    assertThat(p.statements()).extracting(SqlText.Statement::line).containsExactly(1, 3);
    assertThat(SqlText.parse("  -- only a comment\n ; ").statements()).isEmpty();
  }

  @Test
  void anUnclosedQuoteIsAProblemWithItsPlace() {
    var p = SqlText.parse("SELECT 1;\nSELECT 'oops");
    assertThat(p.problem()).isEqualTo("This string constant is never closed with '.");
    assertThat(List.of(p.line(), p.column())).containsExactly(2, 8);
    assertThat(SqlText.parse("SELECT `x").problem()).contains("`");
    assertThat(SqlText.parse("SELECT /* x").problem()).contains("*/");
  }

  @Test
  void aPlainSelectIsToldByItsFirstWordAndHasNoInto() {
    assertThat(one("  -- why\n (SELECT 1) UNION SELECT 2").isPlainSelect()).isTrue();
    assertThat(one("select now()").isPlainSelect()).isTrue();
    assertThat(one("SELECT 'into' AS `into`, 1 FROM t").isPlainSelect()).isTrue();
    assertThat(one("SELECT * FROM t INTO OUTFILE '/tmp/x'").isPlainSelect()).isFalse();
    assertThat(one("SELECT 1 INTO @a").isPlainSelect()).isFalse();
    assertThat(one("WITH x AS (SELECT 1) DELETE FROM t").isPlainSelect()).isFalse();
    assertThat(one("INSERT INTO t VALUES (1)").isPlainSelect()).isFalse();
    assertThat(one("/* SELECT */ DELETE FROM t").isPlainSelect()).isFalse();
  }
}
