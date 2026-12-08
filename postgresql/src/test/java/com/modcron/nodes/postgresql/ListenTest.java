// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.ServiceView;
import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * PostgreSQL Listen against a real PostgreSQL of its own: a message for each NOTIFY, a connection of
 * its own, and connecting again after the connection is lost or the database restarts, with an
 * alarm meanwhile.
 */
class ListenTest {
  @RegisterExtension static final TestPostgres PG = TestPostgres.ownServer();

  @BeforeAll
  static void quick() {
    PostgresqlListen.unitMillis = 100; // the back-off in tenths of the real one
  }

  @AfterAll
  static void back() {
    PostgresqlListen.unitMillis = 1000;
  }

  static NodeHarness listen(PostgresqlService service, String channel) {
    return NodeHarness.of(PostgresqlListen.class).service("db", service).config(Map.of("service", "db", "channel", channel)).start();
  }

  /** Waits until the node listens: its log says so. */
  static void listening(NodeHarness h, int times) throws InterruptedException {
    for (int i = 0; i < 200 && h.log().stream().filter(l -> l.contains("istening")).filter(l -> l.contains("on channel")).filter(l -> !l.contains("Not listening")).count() < times; i++)
      Thread.sleep(50);
  }

  @Test
  void eachNotificationIsAMessage() throws Exception {
    try (var h = listen(PG.service(), "Orders")) {
      listening(h, 1);
      PG.sql("NOTIFY \"Orders\", 'first'");
      PG.sql("SELECT pg_notify('Orders', '{\"id\": 7, \"note\": \"ü ''q''\"}')");
      PG.sql("NOTIFY Orders, 'lower-cased: another channel'");
      JsonNode a = h.next("out").payload();
      assertThat(a.get("channel").asString()).isEqualTo("Orders");
      assertThat(a.get("payload").asString()).isEqualTo("first");
      assertThat(a.get("pid").asInt()).isPositive();
      assertThat(h.next("out").payload().get("payload").asString()).isEqualTo("{\"id\": 7, \"note\": \"ü 'q'\"}");
      h.expectNothing(Duration.ofMillis(300));
      assertThat(PG.modcronConnections()).as("a connection of its own").isEqualTo(1);
    }
    for (int i = 0; i < 40 && PG.modcronConnections() > 0; i++) Thread.sleep(100);
    assertThat(PG.modcronConnections()).as("closed when the node stops").isZero();
  }

  @Test
  void aLostConnectionIsMadeAgainWithAnAlarmMeanwhile() throws Exception {
    try (var h = listen(PG.service(), "jobs")) {
      listening(h, 1);
      PG.terminateModcronConnections();
      listening(h, 2);
      assertThat(h.log()).anyMatch(l -> l.contains("Listening again on channel jobs; notifications sent while it was not connected are lost."));
      PG.sql("NOTIFY jobs, 'after'");
      assertThat(h.next("out").payload().get("payload").asString()).isEqualTo("after");
      assertThat(h.alarm()).isNull();
    }
  }

  @Test
  void aDatabaseRestartIsAnAlarmUntilItListensAgain() throws Exception {
    try (var h = listen(PG.service(), "jobs")) {
      listening(h, 1);
      PG.stop();
      var alarm = h.awaitAlarm();
      assertThat(alarm.text()).startsWith("Not listening on channel jobs: ").endsWith("Trying again; notifications sent meanwhile are lost.");
      PG.startAgain();
      listening(h, 2);
      for (int i = 0; i < 50 && h.alarm() != null; i++) Thread.sleep(100);
      assertThat(h.alarm()).isNull();
      PG.sql("NOTIFY jobs, 'back'");
      assertThat(h.next("out").payload().get("payload").asString()).isEqualTo("back");
    }
  }

  @Test
  void aWrongPasswordIsASignInAlarmAndTheNodeKeepsTrying() throws Exception {
    try (var h = listen(PG.service("wrong-pw-x"), "jobs")) {
      var alarm = h.awaitAlarm();
      assertThat(alarm.text()).contains("it refused the sign-in").doesNotContain("wrong-pw-x").doesNotContain("127.0.0.1");
      Thread.sleep(500);
      assertThat(h.log().stream().filter(l -> l.contains("Not listening")).count()).as("it tries again").isGreaterThan(1);
    }
  }

  @Test
  void theChannelIsCheckedAndDeclared() {
    var listen = new PostgresqlListen();
    assertThat(listen.validate(Configs.build(PostgresqlListen.Config.class, Map.of("service", "db", "channel", " ")), null))
        .singleElement().satisfies(p -> assertThat(p.message()).isEqualTo("Give the channel to listen on."));
    assertThat(listen.validate(Configs.build(PostgresqlListen.Config.class, Map.of("service", "db", "channel", "x".repeat(64))), null))
        .singleElement().satisfies(p -> assertThat(p.message()).isEqualTo("A channel's name is at most 63 bytes."));
    ServiceView view = new ServiceView() {
      @Override
      public <S extends Record> S service(String name, Class<S> type) {
        return type.cast(PG.service());
      }
    };
    var need = listen.connections(Configs.build(PostgresqlListen.Config.class, Map.of("service", "db", "channel", "jobs")), view);
    assertThat(need).singleElement().satisfies(n -> {
      assertThat(n.what()).isEqualTo("postgresql-listen");
      assertThat(n.bytes()).isEqualTo(Settings.CONNECTION_BYTES);
    });
    assertThat(PostgresqlListen.quoted("a\"b")).isEqualTo("\"a\"\"b\"");
  }
}
