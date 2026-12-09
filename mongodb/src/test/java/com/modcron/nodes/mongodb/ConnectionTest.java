// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Reaching the database: one alarm naming the cause, never the address or a secret, cleared on
 * connect; an operation that may have reached the server never sent again; a time limit.
 */
class ConnectionTest {
  @RegisterExtension static final TestMongo MONGO = TestMongo.ownServer();
  @RegisterExtension static final TestMongo SIGN_IN = TestMongo.withSignIn();

  @AfterEach
  void failuresOff() {
    MONGO.failPointOff();
  }

  static NodeHarness find(MongodbService service) {
    return NodeTest.node(service, "c");
  }

  static String refused(NodeHarness h) {
    return NodeTest.refused(h, "{}");
  }

  /** Nothing the operator sees holds the address, the port or a secret. */
  static void saysNothingSecret(NodeHarness h, String what, int port, String... secrets) {
    for (String said : List.of(what, h.alarm() == null ? "" : h.alarm().text(), String.join("\n", h.log()))) {
      assertThat(said).doesNotContain("127.0.0.1").doesNotContain(":" + port);
      for (String s : secrets) assertThat(said).doesNotContain(s);
    }
  }

  @Test
  void aWrongPasswordIsASignInAlarmAndAnErrorThatNeverHoldsThePassword() {
    String wrong = "not-the-pw-Qq7";
    try (var h = find(SIGN_IN.service(wrong))) {
      String what = refused(h);
      assertThat(what).isEqualTo("Not run: Cannot reach the database of service db: it refused the sign-in (check User, Password and the authentication database).");
      assertThat(h.alarm().text()).isEqualTo("Cannot reach the database of service db: it refused the sign-in (check User, Password and the authentication database). Each message tries again.");
      saysNothingSecret(h, what, SIGN_IN.port(), wrong, TestMongo.USER);
    }
  }

  @Test
  void aSignInThatWorksNeedsNoAlarm() {
    try (var h = find(SIGN_IN.service())) {
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().toString()).isEqualTo("[]");
      assertThat(h.alarm()).isNull();
    }
    // and without signing in, the server refuses in its own words
    try (var h = find(SIGN_IN.service("127.0.0.1", null, null))) {
      assertThat(refused(h)).contains("requires authentication").contains("[code 13 Unauthorized]");
    }
  }

  @Test
  void aServerThatIsNotThereIsRefusedConnectionAndTheAlarmEndsWhenItIsBack() throws Exception {
    int unused = TestMongo.freePort();
    var service = new MongodbService(null, "127.0.0.1", unused, null, null, null, null, "d", false, false, null, null);
    try (var h = find(service)) {
      String what = refused(h);
      assertThat(what).startsWith("Not run: Cannot reach the database of service db: it refused the connection (is it running, and on that port?)");
      assertThat(h.alarm().text()).contains("it refused the connection").doesNotContain(String.valueOf(unused));
      saysNothingSecret(h, what, unused);
    }
    // the same node after the server is there: the alarm ends
    try (var h = find(MONGO.service())) {
      MONGO.server().stop();
      String what = refused(h);
      assertThat(what).contains("Not run: Cannot reach the database of service db:");
      assertThat(h.alarm()).isNotNull();
      MONGO.server().startAgain();
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(60)).payload().toString()).isEqualTo("[]");
      assertThat(h.alarm()).isNull();
    }
  }

  @Test
  void anUnknownHostIsSaidSo() {
    var service = new MongodbService(null, "no-such-host.invalid", 27017, null, null, null, null, "d", false, false, null, null);
    try (var h = find(service)) {
      String what = refused(h);
      assertThat(what).contains("its host name is not known");
      assertThat(what).doesNotContain("no-such-host");
    }
  }

  @Test
  void aWriteThatMayHaveReachedTheServerIsNeverSentAgain() {
    MONGO.insert("once", "{_id: 0}");
    try (var h = NodeTest.node(MONGO.service(), "once", "operation", "insert-one")) {
      // the server drops the connection on the insert, once; a driver that sent it again would then have inserted it
      MONGO.failPoint("{mode: {times: 1}, data: {failCommands: ['insert'], closeConnection: true}}");
      String what = NodeTest.refused(h, "{\"_id\": 1}");
      assertThat(what).startsWith("The connection to the database was lost while the operation ran: it may or may not have taken effect, so it was not sent again.");
      MONGO.failPointOff();
    }
    assertThat(MONGO.count("once")).as("not inserted again").isEqualTo(1);
  }

  @Test
  void aReadThatMayHaveReachedTheServerIsNotSentAgainEither() {
    try (var h = NodeTest.node(MONGO.service(), "reads")) {
      MONGO.failPoint("{mode: {times: 1}, data: {failCommands: ['find'], closeConnection: true}}");
      String what = NodeTest.refused(h, "{}");
      assertThat(what).isEqualTo("The connection to the database was lost while the operation ran; the read was not sent again.");
      MONGO.failPointOff();
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().toString()).isEqualTo("[]");
    }
  }

  @Test
  void theTimeLimitGivesUpOnAnOperationThatTakesTooLong() {
    try (var h = NodeTest.node(MONGO.service(), "slow", "timeLimitSeconds", 1)) {
      MONGO.failPoint("{mode: {times: 1}, data: {failCommands: ['find'], blockConnection: true, blockTimeMS: 4000}}");
      String what = NodeTest.refused(h, "{}");
      assertThat(what).isEqualTo("The operation ran past its time limit of 1 s and was given up.");
    }
    try (var h = NodeTest.node(MONGO.service(), "slow", "operation", "insert-one", "timeLimitSeconds", 1)) {
      MONGO.failPoint("{mode: {times: 1}, data: {failCommands: ['insert'], blockConnection: true, blockTimeMS: 4000}}");
      String what = NodeTest.refused(h, "{\"a\": 1}");
      assertThat(what).startsWith("The operation ran past its time limit of 1 s and was given up: it may or may not have taken effect, and it was not sent again.");
    }
  }

  @Test
  void aServerErrorIsTheServersWordsWithItsCode() {
    try (var h = NodeTest.node(MONGO.service(), "e", "filter", "{\"a\": {\"$bogus\": 1}}")) {
      assertThat(refused(h)).contains("unknown operator: $bogus").contains("[code 2 BadValue]");
    }
  }
}
