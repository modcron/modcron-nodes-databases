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
