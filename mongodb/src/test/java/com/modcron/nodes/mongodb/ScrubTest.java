// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** What the operator reads never holds the service's address, connection string or password. */
class ScrubTest {
  @Test
  void addressesAndSecretsAreTakenOut() throws Exception {
    Settings s = new MongodbService("mongodb://app:s3cret-pw@db1.example.com:27017,db2.example.com/shop?replicaSet=rs0", null, null, null, null, null, null, null, false, false, null, null).settings();
    String said =
        Failures.scrub(
            "Command failed on server db1.example.com:27017 and db2.example.com:27018, client 10.1.2.3:55555, [fe80::1]:27017, mongodb+srv://x:y@z/q, password s3cret-pw, uri "
                + "mongodb://app:s3cret-pw@db1.example.com:27017,db2.example.com/shop?replicaSet=rs0",
            s);
    assertThat(said).doesNotContain("example.com").doesNotContain("s3cret-pw").doesNotContain("10.1.2.3").doesNotContain("fe80").doesNotContain("27017").doesNotContain("55555").doesNotContain("x:y");
    assertThat(said).contains("Command failed on server");
    Settings hosts = new MongodbService(null, "dbhost.internal", 27017, "u", "pw-Qq7z", "admin", null, "d", false, false, null, null).settings();
    assertThat(Failures.scrub("no route to DBHOST.internal with pw-Qq7z", hosts)).isEqualTo("no route to … with …");
  }

  @Test
  void theServersOwnWordsAreKept() {
    assertThat(Failures.scrub("E11000 duplicate key error collection: d.c index: email_1 dup key: { email: \"a@b.c\" } at 10:30", null))
        .isEqualTo("E11000 duplicate key error collection: d.c index: email_1 dup key: { email: \"a@b.c\" } at 10:30");
  }

  @Test
  void aServiceIsCheckedInWords() throws Exception {
    var none = new MongodbService(null, null, null, null, null, null, null, "d", false, false, null, null);
    org.assertj.core.api.Assertions.assertThatThrownBy(none::settings).hasMessage("The MongoDB service has neither a Connection string nor a Host.");
    var noDb = new MongodbService("mongodb://h/", null, null, null, null, null, null, null, false, false, null, null);
    org.assertj.core.api.Assertions.assertThatThrownBy(noDb::settings).hasMessageContaining("has no Database");
    var bad = new MongodbService("postgres://h/d", null, null, null, null, null, null, null, false, false, null, null);
    org.assertj.core.api.Assertions.assertThatThrownBy(bad::settings).hasMessageContaining("is not a MongoDB connection string").hasMessageNotContaining("postgres");
    var named = new MongodbService("mongodb://h/shop", null, null, null, null, null, null, null, false, false, null, null);
    assertThat(named.settings().database()).isEqualTo("shop");
    assertThat(new MongodbService("mongodb+srv://h.example.net/shop", null, null, null, null, null, null, null, false, false, null, null).settings().usesTls()).isTrue();
    assertThat(new MongodbService("mongodb://h/shop?tls=true", null, null, null, null, null, null, null, false, false, null, null).settings().usesTls()).isTrue();
    assertThat(new MongodbService("mongodb://h/shop", null, null, null, null, null, null, null, false, false, null, null).settings().usesTls()).isFalse();
    assertThat(new MongodbService("mongodb://a,b,c/shop", null, null, null, null, null, null, null, false, false, null, null).settings().clientNeed().platformThreads()).isEqualTo(9);
    org.assertj.core.api.Assertions.assertThatThrownBy(() -> new MongodbService("mongodb://a/shop", null, null, null, null, null, null, null, false, false, 0, null).settings()).hasMessage("The MongoDB service's Most connections is 1 to 100.");
  }
}
