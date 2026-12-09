// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** What a client holds with all its connections busy never exceeds what the plugin declares for it. */
class ClientBytesTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

  @Test
  void aClientHoldsNoMoreThanItIsDeclaredAt() throws Exception {
    // 100 documents of 5 KB: a result of about half a megabyte, in batches of ten
    MONGO.with("big", c -> {
      List<org.bson.Document> docs = new java.util.ArrayList<>();
      for (int i = 0; i < 100; i++) docs.add(new org.bson.Document("n", i).append("text", "z".repeat(5_000)));
      c.insertMany(docs);
      return null;
    });
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Process p = new ProcessBuilder(List.of(java, "-Xmx256m", "-cp", System.getProperty("java.class.path"), ClientBytesMeasure.class.getName(), String.valueOf(MONGO.port()), MONGO.database()))
        .redirectErrorStream(true).start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(120, TimeUnit.SECONDS)).isTrue();
    String line = out.lines().filter(l -> l.startsWith("BYTES ")).findFirst().orElseThrow(() -> new AssertionError(out));
    System.out.println("CLIENT " + line + " declared bytes " + (Settings.CLIENT_BYTES + 4 * Settings.CONNECTION_BYTES) + " threads " + Settings.CLIENT_THREADS);
    String[] f = line.split(" ");
    long bytes = Long.parseLong(f[1]);
    int threads = Integer.parseInt(f[3]);
    assertThat(f[7]).isEqualTo("4");
    assertThat(bytes).isPositive().isLessThanOrEqualTo(Settings.CLIENT_BYTES + 4 * Settings.CONNECTION_BYTES);
    assertThat(threads).as("platform threads of one client of one server").isLessThanOrEqualTo(Settings.CLIENT_THREADS);
  }
}
