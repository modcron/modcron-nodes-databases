// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.time.Duration;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Ways of naming the server that a real mongod must answer: the IPv6 loopback typed as a literal
 * Host, and a replica set's seed list in which one name does not resolve.
 */
class HostFormsTest {
  @RegisterExtension static final TestMongo REPLICA = TestMongo.ownServer();
  @RegisterExtension static final TestMongo IPV6 = TestMongo.standaloneIpv6();

  /** Whether this machine has the IPv6 loopback to listen on. */
  private static boolean hasIpv6Loopback() {
    try (java.net.ServerSocket s = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("::1"))) {
      return true;
    } catch (java.io.IOException e) {
      return false;
    }
  }

  @Test
  void anIpv6LiteralTypedAsHostCarriesThatLiteralAndReachesTheServer() throws Exception {
    Assumptions.assumeTrue(hasIpv6Loopback(), "this machine has no IPv6 loopback");
    var found = Settings.asTyped("::1");
    assertThat(found).isNotEmpty().allSatisfy(a -> assertThat(a.getHostName()).isEqualTo("::1"));
    IPV6.insert("people", "{n: 1}");
    try (NodeHarness h = NodeTest.node(IPV6.service("::1", null, null), "people")) {
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(30)).payload().toString()).contains("\"n\":1");
      assertThat(h.alarm()).isNull();
    }
  }

  @Test
  void aSeedListWithOneNameThatDoesNotResolveStillReachesTheOtherHost() {
    REPLICA.insert("people", "{n: 1}");
    String seeds = "mongodb://no-such-host.invalid:27017,127.0.0.1:" + REPLICA.port() + "/?replicaSet=rs0";
    var service = new MongodbService(seeds, null, null, null, null, null, null, REPLICA.database(), false, false, null, null);
    try (NodeHarness h = NodeTest.node(service, "people")) {
      h.send("{}");
      assertThat(h.next("out", Duration.ofSeconds(60)).payload().toString()).contains("\"n\":1");
      assertThat(h.alarm()).isNull();
    }
  }
}
