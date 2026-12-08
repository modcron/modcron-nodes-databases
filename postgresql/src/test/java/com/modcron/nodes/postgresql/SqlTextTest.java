// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Reading SQL as PostgreSQL does: parameters, casts, strings, comments, dollar quotes, statements. */
class SqlTextTest {
  static SqlText.Statement one(String sql) {
    SqlText.Parsed p = SqlText.parse(sql);
    assertThat(p.problem()).isNull();
    assertThat(p.statements()).hasSize(1);
    return p.statements().getFirst();
  }

  @Test
  void namesBecomeDriverPlaceholdersInOrder() {
    var s = one("SELECT * FROM t WHERE a = :a AND b = :b_2 OR a = :a");
    assertThat(s.parameters()).containsExactly("a", "b_2", "a");
    assertThat(s.driverText()).isEqualTo("SELECT * FROM t WHERE a = ? AND b = ? OR a = ?");
  }

  @Test
  void castsStringsNamesCommentsAndDollarQuotesHoldNoParameters() {
    var s =
        one(
            "SELECT :x::int, ':no', E'\\':no', \"col:no\", $$ :no ; $$, $tag$ :no $tag$, 'it''s :no'"
                + " -- :no ;\n /* :no /* nested :no */ ; */ FROM t");
    assertThat(s.parameters()).containsExactly("x");
    assertThat(s.driverText()).startsWith("SELECT ?::int, ':no'");
  }

  @Test
  void aQuestionMarkIsAnOperatorNotAParameter() {
    var s = one("SELECT data ? 'k', data ?| array['a'] FROM t WHERE id = :id");
    assertThat(s.driverText()).isEqualTo("SELECT data ?? 'k', data ??| array['a'] FROM t WHERE id = ?");
    assertThat(s.text()).isEqualTo("SELECT data ? 'k', data ?| array['a'] FROM t WHERE id = :id");
  }

  @Test
  void statementsAreSplitOnSemicolonsOutsideQuotes() {
    var p = SqlText.parse("INSERT INTO t VALUES (';');\n\nUPDATE t SET a = :a; -- done\n");
    assertThat(p.statements()).extracting(SqlText.Statement::text).containsExactly("INSERT INTO t VALUES (';')", "UPDATE t SET a = :a");
    assertThat(p.statements()).extracting(SqlText.Statement::line).containsExactly(1, 3);
    assertThat(SqlText.parse("  -- only a comment\n ; ").statements()).isEmpty();
  }

  @Test
  void aBlockOfProceduralCodeIsOneStatement() {
    var p = SqlText.parse("DO $body$ BEGIN PERFORM 1; PERFORM 2; END $body$;");
    assertThat(p.statements()).hasSize(1);
  }

  @Test
  void anUnclosedQuoteIsAProblemWithItsPlace() {
    var p = SqlText.parse("SELECT 1;\nSELECT 'oops");
    assertThat(p.problem()).isEqualTo("This string constant is never closed with '.");
    assertThat(List.of(p.line(), p.column())).containsExactly(2, 8);
    assertThat(SqlText.parse("SELECT $q$ x").problem()).contains("$q$");
    assertThat(SqlText.parse("SELECT /* x").problem()).contains("*/");
  }

  @Test
  void aPlainSelectIsToldByItsFirstWord() {
    assertThat(one("  -- why\n (SELECT 1) UNION SELECT 2").isPlainSelect()).isTrue();
    assertThat(one("select now()").isPlainSelect()).isTrue();
    assertThat(one("WITH x AS (DELETE FROM t RETURNING *) SELECT * FROM x").isPlainSelect()).isFalse();
    assertThat(one("INSERT INTO t VALUES (1)").isPlainSelect()).isFalse();
    assertThat(one("/* SELECT */ DELETE FROM t").isPlainSelect()).isFalse();
  }
}
