// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.Problem;
import com.modcron.node.ServiceView;
import com.modcron.node.Severity;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** SQL Server Query's draft check and what it declares, without a database. */
class DraftCheckTest {
  static List<Problem> check(Map<String, ?> values) {
    var m = new java.util.HashMap<String, Object>(values);
    m.putIfAbsent("service", "db");
    return new SqlServerQuery().validate(Configs.build(SqlServerQuery.Config.class, m), null);
  }

  static List<String> errors(Map<String, ?> values) {
    return check(values).stream().filter(p -> p.severity() == Severity.ERROR).map(Problem::message).toList();
  }

  @Test
  void templatesInTheSqlAreRefusedWithTheirPlace() {
    List<Problem> p = check(Map.of("sql", "SELECT *\nFROM t WHERE id = {{payload.id}}"));
    assertThat(p).singleElement().satisfies(x -> {
      assertThat(x.field()).isEqualTo("sql");
      assertThat(x.line()).isEqualTo(2);
      assertThat(x.column()).isEqualTo(19);
      assertThat(x.message()).startsWith("The SQL is never filled in from the message");
    });
  }

  @Test
  void everyNameInTheSqlNeedsARowAndEveryRowAName() {
    assertThat(errors(Map.of("sql", "SELECT :a, :b", "parameters", List.of(Map.of("name", "a", "path", "payload.a")))))
        .containsExactly(":b in the SQL has no row in Parameters.");
    List<Problem> p = check(Map.of("sql", "SELECT :a", "parameters", List.of(Map.of("name", "a", "path", "payload.a"), Map.of("name", "c", "path", "payload.c"))));
    assertThat(p).singleElement().satisfies(x -> {
      assertThat(x.severity()).isEqualTo(Severity.WARNING);
      assertThat(x.message()).isEqualTo(":c is not in the SQL.");
    });
    assertThat(errors(Map.of("sql", "SELECT :a", "parameters", List.of(Map.of("name", "a", "path", "payload.a"), Map.of("name", "a", "from", "value", "value", 1)))))
        .containsExactly("There are two rows for :a.");
    assertThat(errors(Map.of("sql", "SELECT :a", "parameters", List.of(Map.of("name", "a", "path", "")))))
        .containsExactly("Give the path of :a's value in the message.");
  }

  @Test
  void aBatchMayHoldSeveralStatementsButNotAQuestionMarkOrGo() {
    assertThat(errors(Map.of("sql", "DELETE FROM a; DELETE FROM b"))).isEmpty();
    assertThat(errors(Map.of("sql", "SELECT 1;"))).isEmpty();
    assertThat(errors(Map.of("sql", " -- nothing"))).containsExactly("There is no SQL to run.");
    assertThat(errors(Map.of("sql", "SELECT 1 WHERE a = ?"))).singleElement().asString().startsWith("A ? is not part of");
    assertThat(errors(Map.of("sql", "SELECT 1\nGO\nSELECT 2"))).singleElement().asString().startsWith("GO is a command");
  }

  @Test
  void limitsAreChecked() {
    assertThat(errors(Map.of("sql", "SELECT 1", "mostRows", 0))).containsExactly("Most rows is 1 to 100,000.");
    assertThat(errors(Map.of("sql", "SELECT 1", "timeLimitSeconds", 301))).containsExactly("The time limit is 1 to 300 seconds.");
  }

  @Test
  void theNeedIsThePoolsOfItsSettingsAndNeverASecret() {
    SqlServerService a = new SqlServerService("db.example", 1433, "shop", "app", "s3cret-pw", "require", false, 4, 10);
    var config = Configs.build(SqlServerQuery.Config.class, Map.of("service", "db", "sql", "SELECT 1"));
    List<ConnectionNeed> needs = new SqlServerQuery().connections(config, view(a));
    assertThat(needs).singleElement().satisfies(n -> {
      assertThat(n.what()).isEqualTo("sqlserver");
      assertThat(n.bytes()).isEqualTo(4 * Settings.CONNECTION_BYTES);
      assertThat(n.platformThreads()).isZero();
      assertThat(n.key()).doesNotContain("s3cret").doesNotContain("db.example").doesNotContain("app");
    });
    // the same settings, the same pool; another password, another pool
    assertThat(new SqlServerQuery().connections(config, view(a)).getFirst().key()).isEqualTo(needs.getFirst().key());
    SqlServerService b = new SqlServerService("db.example", 1433, "shop", "app", "other", "require", false, 4, 10);
    assertThat(new SqlServerQuery().connections(config, view(b)).getFirst().key()).isNotEqualTo(needs.getFirst().key());
    assertThat(Settings.keyed("a", "bc")).isNotEqualTo(Settings.keyed("ab", "c"));
    // a service that is missing declares nothing
    assertThat(new SqlServerQuery().connections(config, ServiceView.NONE)).isEmpty();
  }

  @Test
  void settingsNeverShowThePasswordAndAreCheckedWithTheirDefaults() throws Exception {
    Settings s = new SqlServerService("db.example", null, "shop", "app", "s3cret-pw", null, null, null, null).settings();
    assertThat(s.toString()).doesNotContain("s3cret-pw");
    assertThat(s.port()).isEqualTo(1433);
    assertThat(s.tls()).isEqualTo("require");
    assertThat(s.mostConnections()).isEqualTo(4);
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new SqlServerService("db\\instance", null, "shop", "app", "x", null, null, null, null).settings())
        .hasMessageContaining("no instance name");
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new SqlServerService("db.example", null, "shop", "app", "x", "prefer", null, null, null).settings())
        .hasMessage("The SQL Server service's TLS is require or disable.");
  }

  @Test
  void aTlsCheckSkippedIsDeclaredOnlyWhereTlsIsUsed() {
    var config = Configs.build(SqlServerQuery.Config.class, Map.of("service", "db", "sql", "SELECT 1"));
    assertThat(new SqlServerQuery().skipsTlsChecks(config, view(new SqlServerService("h", 1433, "d", "u", "p", "require", true, null, null)))).isTrue();
    assertThat(new SqlServerQuery().skipsTlsChecks(config, view(new SqlServerService("h", 1433, "d", "u", "p", "require", false, null, null)))).isFalse();
    assertThat(new SqlServerQuery().skipsTlsChecks(config, view(new SqlServerService("h", 1433, "d", "u", "p", "disable", true, null, null)))).isFalse();
  }

  static ServiceView view(SqlServerService s) {
    return new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(s);
      }
    };
  }
}
