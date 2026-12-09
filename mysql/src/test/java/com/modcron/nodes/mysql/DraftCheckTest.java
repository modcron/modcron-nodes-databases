// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.ConnectionNeed;
import com.modcron.node.Problem;
import com.modcron.node.ServiceView;
import com.modcron.node.Severity;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** MySQL Query's draft check and what it declares, without a database. */
class DraftCheckTest {
  static List<Problem> check(Map<String, ?> values) {
    var m = new java.util.HashMap<String, Object>(values);
    m.putIfAbsent("service", "db");
    return new MysqlQuery().validate(Configs.build(MysqlQuery.Config.class, m), null);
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
  void aQuestionMarkAndAnExecutableCommentAreRefused() {
    assertThat(errors(Map.of("sql", "SELECT ?"))).singleElement().asString().startsWith("A ? is the database's own parameter mark");
    assertThat(errors(Map.of("sql", "SELECT /*! 1 */"))).singleElement().asString().startsWith("This is an executable comment");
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
  void perMessageIsOneStatement() {
    assertThat(errors(Map.of("sql", "DELETE FROM a; DELETE FROM b")))
        .singleElement().asString().startsWith("This is a second statement");
    assertThat(errors(Map.of("sql", "DELETE FROM a; DELETE FROM b", "transaction", "several-statements"))).isEmpty();
    assertThat(errors(Map.of("sql", "SELECT 1;"))).isEmpty();
    assertThat(errors(Map.of("sql", " -- nothing"))).containsExactly("There is no SQL to run.");
  }

  @Test
  void limitsAreChecked() {
    assertThat(errors(Map.of("sql", "SELECT 1", "mostRows", 0))).containsExactly("Most rows is 1 to 100,000.");
    assertThat(errors(Map.of("sql", "SELECT 1", "timeLimitSeconds", 301))).containsExactly("The time limit is 1 to 300 seconds.");
  }

  @Test
  void theNeedIsThePoolsOfItsSettingsAndNeverASecret() {
    MysqlService a = new MysqlService("db.example", 3306, "shop", "app", "s3cret-pw", "require", false, 4, 10);
    var config = Configs.build(MysqlQuery.Config.class, Map.of("service", "db", "sql", "SELECT 1"));
    List<ConnectionNeed> needs = new MysqlQuery().connections(config, view(a));
    assertThat(needs).singleElement().satisfies(n -> {
      assertThat(n.what()).isEqualTo("mysql");
      assertThat(n.bytes()).isEqualTo(4 * Settings.CONNECTION_BYTES);
      assertThat(n.platformThreads()).isZero();
      assertThat(n.key()).doesNotContain("s3cret").doesNotContain("db.example").doesNotContain("app");
    });
    // the same settings, the same pool; another password, another pool
    assertThat(new MysqlQuery().connections(config, view(a)).getFirst().key()).isEqualTo(needs.getFirst().key());
    MysqlService b = new MysqlService("db.example", 3306, "shop", "app", "other", "require", false, 4, 10);
    assertThat(new MysqlQuery().connections(config, view(b)).getFirst().key()).isNotEqualTo(needs.getFirst().key());
    assertThat(Settings.keyed("a", "bc")).isNotEqualTo(Settings.keyed("ab", "c"));
    // a service that is missing declares nothing
    assertThat(new MysqlQuery().connections(config, ServiceView.NONE)).isEmpty();
  }

  @Test
  void settingsNeverShowThePassword() throws Exception {
    Settings s = new MysqlService("db.example", null, "shop", "app", "s3cret-pw", null, null, null, null).settings();
    assertThat(s.toString()).doesNotContain("s3cret-pw");
    assertThat(s.port()).isEqualTo(3306);
    assertThat(s.tls()).isEqualTo("prefer");
    assertThat(s.mostConnections()).isEqualTo(4);
  }

  @Test
  void aServiceThatSkipsTheCertificateCheckIsToldOnlyWhenTlsIsUsed() {
    var config = Configs.build(MysqlQuery.Config.class, Map.of("service", "db", "sql", "SELECT 1"));
    assertThat(new MysqlQuery().skipsTlsChecks(config, view(new MysqlService("h", 3306, "d", "u", "p", "require", true, 4, 10)))).isTrue();
    assertThat(new MysqlQuery().skipsTlsChecks(config, view(new MysqlService("h", 3306, "d", "u", "p", "disable", true, 4, 10)))).isFalse();
    assertThat(new MysqlQuery().skipsTlsChecks(config, view(new MysqlService("h", 3306, "d", "u", "p", "require", false, 4, 10)))).isFalse();
  }

  static ServiceView view(MysqlService s) {
    return new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(s);
      }
    };
  }
}
