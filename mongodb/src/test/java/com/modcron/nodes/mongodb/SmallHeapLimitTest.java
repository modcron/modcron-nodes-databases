// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * The small-heap rule, a limit test: at the smallest heap a server is supported with (128 MB) and
 * the working memory such a server has, two MongoDB nodes at their defaults at once, each given a
 * large result. Each sends its documents or is refused in words; the JVM never runs out of memory.
 */
class SmallHeapLimitTest {
  @RegisterExtension static final TestMongo MONGO = new TestMongo();

  @BeforeAll
  static void documents() {
    // 10,000 wide documents: ten 100-character fields each
    MONGO.with("wide", c -> {
      List<Document> docs = new ArrayList<>();
      for (int g = 0; g < 10_000; g++) {
        Document d = new Document("g", g);
        for (int i = 0; i < 10; i++) d.append("c" + i, String.valueOf((char) ('a' + i)).repeat(100));
        docs.add(d);
      }
      c.insertMany(docs);
      return null;
    });
    // 2,000 documents of a number and 1,000 characters: under the result's limit
    MONGO.with("kilo", c -> {
      List<Document> docs = new ArrayList<>();
      for (int g = 0; g < 2000; g++) docs.add(new Document("g", g).append("text", "x".repeat(1000)));
      c.insertMany(docs);
      return null;
    });
    // five documents of 3 MiB: each one is large, and five of them are over the limit
    MONGO.with("huge", c -> {
      for (int g = 0; g < 5; g++) c.insertOne(new Document("g", g).append("text", "y".repeat(3 << 20)));
      return null;
    });
  }

  /** Runs two finds at once in a JVM with this heap; returns what each said. */
  static List<String> run(String collection, int limit, int heapMib) throws Exception {
    return run(collection, limit, heapMib, 2);
  }

  static List<String> run(String collection, int limit, int heapMib, int count) throws Exception {
    String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    Process p =
        new ProcessBuilder(
                List.of(java, "-Xmx" + heapMib + "m", "-XX:+ExitOnOutOfMemoryError", "--enable-native-access=ALL-UNNAMED", "-cp", System.getProperty("java.class.path"),
                    SmallHeapLimitMain.class.getName(), String.valueOf(MONGO.port()), MONGO.database(), collection, String.valueOf(limit), String.valueOf(heapMib), String.valueOf(count)))
            .redirectErrorStream(true)
            .start();
    String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertThat(p.waitFor(240, TimeUnit.SECONDS)).as("finished").isTrue();
    assertThat(p.exitValue()).as(count + " at once at " + heapMib + " MB: exit code; output:\n" + out).isZero();
    assertThat(out).contains("answers: " + count);
    List<String> lines = out.lines().filter(l -> l.startsWith("read ") || l.startsWith("refused: ")).toList();
    assertThat(lines).as(out).hasSize(count);
    System.out.println("SMALLHEAP " + collection + " " + heapMib + " MB: " + lines);
    return lines;
  }

  @Test
  void tenThousandWideDocumentsTwoAtOnceAt128MbAreRefusedInWords() throws Exception {
    for (String line : run("wide", 100_000, 128)) assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }

  @Test
  void documentsJustUnderTheLimitTwoAtOnceAt128MbAreReadOrRefusedInWords() throws Exception {
    List<String> lines = run("kilo", 100_000, 128);
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(l -> assertThat(l).isEqualTo("read 2000 documents"), l -> assertThat(l).startsWith("refused: ").contains("working memory"));
    assertThat(lines).anyMatch(l -> l.equals("read 2000 documents"));
  }

  /** A valid document of 3.8 MB read by eight nodes at once: the reply is read whole before any document is counted, so room for it is reserved first. */
  @Test
  void aDocumentNearTheLimitReadByEightNodesAtOnceAt128MbNeverExhaustsTheHeap() throws Exception {
    MONGO.with("near", c -> {
      c.insertOne(new Document("g", 1).append("text", "w".repeat(3_800_000)));
      return null;
    });
    List<String> lines = run("near", 1, 128, 8);
    for (String line : lines)
      assertThat(line).satisfiesAnyOf(l -> assertThat(l).isEqualTo("read 1 documents"), l -> assertThat(l).startsWith("refused: ").contains("working memory"));
    assertThat(lines).anyMatch(l -> l.equals("read 1 documents"));
  }

  @Test
  void fiveDocumentsOfThreeMebibytesTwoAtOnceAt128MbAreRefusedInWords() throws Exception {
    for (String line : run("huge", 100, 128)) assertThat(line).startsWith("refused: ").containsAnyOf("4 MiB", "working memory");
  }
}
