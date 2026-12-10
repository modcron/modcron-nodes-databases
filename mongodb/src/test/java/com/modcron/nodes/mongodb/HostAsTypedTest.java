// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * The driver reaches a server by the address the resolver gives. The JDK compares a certificate
 * with the name that address carries, and for an address with none it asks the address's reverse
 * DNS name (127.0.0.1 is "localhost"), which whoever runs that DNS decides. Each address therefore
 * carries the Host as it was typed.
 */
class HostAsTypedTest {
  @Test
  void anAddressTypedAsAnIpCarriesThatIpNotItsReverseName() throws Exception {
    var found = Settings.asTyped("127.0.0.1");
    assertThat(found).isNotEmpty();
    assertThat(found).allSatisfy(a -> assertThat(a.getHostName()).isEqualTo("127.0.0.1"));
  }

  @Test
  void aNameCarriesTheNameTyped() throws Exception {
    assertThat(Settings.asTyped("localhost")).isNotEmpty().allSatisfy(a -> assertThat(a.getHostName()).isEqualTo("localhost"));
  }

  @Test
  void aHostThatIsNotKnownFailsAsBefore() {
    org.junit.jupiter.api.Assertions.assertThrows(java.net.UnknownHostException.class, () -> Settings.asTyped("no-such-host.invalid"));
  }
}
