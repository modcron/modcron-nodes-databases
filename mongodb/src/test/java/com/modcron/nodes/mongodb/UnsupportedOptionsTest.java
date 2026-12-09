// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import org.junit.jupiter.api.Test;

/**
 * The driver is bundled without its optional parts, so a connection-string option that needs one is
 * refused in words before the driver tries (it would fail at connect with a class that is not
 * found). Needs no mongod: the refusal comes from the service's own settings.
 */
class UnsupportedOptionsTest {
  static MongodbService service(String connectionString) {
    return new MongodbService(connectionString, null, null, null, null, null, null, null, false, false, null, null);
  }

  static void refused(String options, String... words) {
    assertThatThrownBy(() -> service("mongodb://secret-user:secret-pw@db.example.com/app?" + options).settings())
        .isInstanceOf(NodeError.class)
        .satisfies(
            e -> {
              assertThat(e.getMessage()).contains(words).doesNotContain("secret-pw").doesNotContain("secret-user").doesNotContain("db.example.com");
            });
  }

  @Test
  void snappyCompressionIsRefused() {
    refused("compressors=snappy", "compressors=snappy", "zlib");
  }

  @Test
  void zstdCompressionIsRefusedAlsoInAList() {
    refused("compressors=zlib,zstd", "compressors=zstd");
  }

  @Test
  void awsSignInIsRefused() {
    refused("authMechanism=MONGODB-AWS", "authMechanism=MONGODB-AWS", "not support");
  }

  @Test
  void oidcSignInIsRefused() {
    refused("authSource=%24external&authMechanism=MONGODB-OIDC", "authMechanism=MONGODB-OIDC", "not support");
  }

  @Test
  void theNettyTransportIsRefused() {
    refused("retryWrites=true&streamType=netty", "streamType=netty");
  }

  @Test
  void optionNamesAreNotCaseSensitive() {
    refused("COMPRESSORS=Snappy", "compressors=snappy");
  }

  @Test
  void aPercentEncodedOptionIsReadAsTheDriverReadsIt() {
    refused("compressors=sn%61ppy", "compressors=snappy");
    refused("auth%4dechanism=MONGODB-%41WS", "authMechanism=MONGODB-AWS");
    refused("stream%54ype=netty", "streamType=netty");
  }

  @Test
  void aUnixSocketHostIsRefusedInAConnectionString() {
    for (String cs :
        new String[] {
          "mongodb://%2Ftmp%2Fmongo.sock/app",
          "mongodb://secret-user:secret-pw@%2Fvar%2Frun%2Fmongodb-27017.sock/app?retryWrites=true",
          "mongodb://db1.example.com:27017,%2ftmp%2Fm.sock/app",
          "mongodb://mongo.sock/app",
          "mongodb://%2Ftmp%2Fmongo.sock"
        }) {
      assertThatThrownBy(() -> service(cs).settings())
          .as(cs)
          .isInstanceOf(NodeError.class)
          .satisfies(
              e ->
                  assertThat(e.getMessage())
                      .contains("Unix socket")
                      .doesNotContain("secret-pw")
                      .doesNotContain("secret-user")
                      .doesNotContain("/tmp")
                      .doesNotContain("db1.example.com"));
    }
  }

  @Test
  void aUnixSocketInTheHostFieldIsRefusedAndOrdinaryHostsAreNot() throws Exception {
    for (String host : new String[] {"/tmp/mongo.sock", "mongo.sock", "db.sock", "%2Ftmp%2Fm.sock"}) {
      MongodbService s = new MongodbService(null, host, null, null, null, null, null, "app", false, false, null, null);
      assertThatThrownBy(s::settings).as(host).isInstanceOf(NodeError.class).hasMessageContaining("Unix socket");
    }
    for (String host : new String[] {"db.example.com", "127.0.0.1", "sockets.example.com", "socket"}) {
      MongodbService s = new MongodbService(null, host, null, null, null, null, null, "app", false, false, null, null);
      assertThat(s.settings().host()).isEqualTo(host);
    }
    assertThat(service("mongodb://db1.example.com:27017,db2.example.com/app").settings().database()).isEqualTo("app");
    assertThat(service("mongodb+srv://u:p@cluster.example.net/app").settings().database()).isEqualTo("app");
  }

  @Test
  void whatTheDriverHasIsStillAccepted() throws Exception {
    for (String ok :
        new String[] {
          "mongodb://db.example.com/app?compressors=zlib",
          "mongodb://db.example.com/app?retryWrites=true&w=majority",
          "mongodb://u:p@db.example.com/app?authMechanism=SCRAM-SHA-256",
          "mongodb://db.example.com/app"
        }) {
      assertThat(service(ok).settings().database()).as(ok).isEqualTo("app");
    }
  }
}
