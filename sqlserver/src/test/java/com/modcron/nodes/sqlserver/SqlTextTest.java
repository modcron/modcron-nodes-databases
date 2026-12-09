// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Reading T-SQL: where a parameter is, and what is passed over. */
class SqlTextTest {
  static SqlText.Batch batch(String sql) {
    SqlText.Parsed p = SqlText.parse(sql);
    assertThat(p.problem()).isNull();
    return p.batch();
  }

  @Test
  void namesAreParametersAndTheDriverGetsQuestionMarks() {
    SqlText.Batch b = batch("SELECT * FROM t WHERE a = :a AND b IN (:ids) AND c = :a");
    assertThat(b.parameters()).containsExactly("a", "ids", "a");
    assertThat(b.driverText(new int[] {1, 3, 1})).isEqualTo("SELECT * FROM t WHERE a = ? AND b IN (?, ?, ?) AND c = ?");
    assertThat(b.text()).contains(":ids");
  }

  @Test
  void stringsNamesAndCommentsAreNotParameters() {
    SqlText.Batch b = batch("SELECT ':a', N'it''s :b', \":c\", [x:d], [a]]:e] -- :f\n/* :g /* nested :h */ :i */ FROM t WHERE x = :real");
    assertThat(b.parameters()).containsExactly("real");
  }

  @Test
  void aDoubleColonIsNotAParameterAndAColonInATimeIsNotEither() {
    SqlText.Batch b = batch("SELECT geography::Point(1, 2, 4326), CAST('12:30' AS time), x:y FROM t WHERE a = :a");
    assertThat(b.parameters()).containsExactly("a");
  }

  @Test
  void aQuestionMarkAndAGoLineAreRefusedWithTheirPlace() {
    SqlText.Parsed q = SqlText.parse("SELECT 1\nWHERE a = ?");
    assertThat(q.problem()).startsWith("A ? is not part of SQL Server's SQL");
    assertThat(q.line()).isEqualTo(2);
    assertThat(q.column()).isEqualTo(11);
    assertThat(SqlText.parse("SELECT '?', [?], \"?\", 1 -- ?").problem()).isNull();
    SqlText.Parsed go = SqlText.parse("SELECT 1\nGO\nSELECT 2");
    assertThat(go.problem()).startsWith("GO is a command of sqlcmd and SSMS");
    assertThat(go.line()).isEqualTo(2);
    assertThat(SqlText.parse("SELECT 1 AS go").problem()).isNull();
    assertThat(SqlText.parse("SELECT 1\n  go  \n").problem()).isNotNull();
  }

  @Test
  void anUnclosedThingIsSaidWhereItStarts() {
    assertThat(SqlText.parse("SELECT 'abc").problem()).isEqualTo("This string constant is never closed with '.");
    assertThat(SqlText.parse("SELECT [abc").problem()).startsWith("This name in brackets");
    assertThat(SqlText.parse("SELECT \"abc").problem()).startsWith("This quoted name");
    SqlText.Parsed c = SqlText.parse("SELECT 1\n  /* open");
    assertThat(c.problem()).startsWith("This comment is never closed");
    assertThat(c.line()).isEqualTo(2);
    assertThat(c.column()).isEqualTo(3);
  }

  @Test
  void aPlainSelectIsOnlyAReadThatTakesNothingBeyondTheDatabase() {
    for (String ok : List.of(
        "SELECT 1", "  -- c\n select a, b from t where x = :x order by a offset 5 rows fetch next 5 rows only",
        "SELECT [update], \"delete\", 'insert into x' FROM t", "SELECT COUNT(*) FROM a JOIN b ON a.id = b.id",
        "WITH x AS (SELECT 1 AS a) SELECT * FROM x;", "SELECT ';' AS semicolon -- ; in a comment\n;")) {
      assertThat(batch(ok).isPlainSelect()).as(ok).isTrue();
    }
    for (String bad : List.of(
        "WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT * FROM x", "WITH x AS (SELECT 1 AS a) DELETE FROM x", "SELECT 1; SELECT 2", ";SELECT 1", "INSERT INTO t VALUES (1)", "SELECT a INTO b FROM t", "SELECT NEXT VALUE FOR s",
        "SELECT 1 DELETE FROM t", "SELECT 1; EXEC p", "SELECT * FROM OPENQUERY(s, 'x')", "SELECT * FROM OpenRowset(x)",
        "SELECT 1 SET x = 1", "SELECT 1 DROP TABLE t", "SELECT 1 WAITFOR DELAY '1'", "SELECT 1 BACKUP DATABASE d", "", "-- only a comment")) {
      assertThat(batch(bad).isPlainSelect()).as(bad).isFalse();
    }
  }
}
