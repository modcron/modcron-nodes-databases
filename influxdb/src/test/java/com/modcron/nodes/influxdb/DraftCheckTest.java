// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Problem;
import com.modcron.node.Severity;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The nodes' draft checks, without a server. */
class DraftCheckTest {
  static List<String> write(Map<String, ?> values) {
    var m = new HashMap<String, Object>(values);
    m.putIfAbsent("service", "influx");
    m.putIfAbsent("measurement", "m");
    return new InfluxdbWrite().validate(Configs.build(InfluxdbWrite.Config.class, m), null).stream()
        .filter(p -> p.severity() == Severity.ERROR).map(Problem::message).toList();
  }

  static List<Problem> query(Map<String, ?> values) {
    var m = new HashMap<String, Object>(values);
    m.putIfAbsent("service", "influx");
    return new InfluxdbQuery().validate(Configs.build(InfluxdbQuery.Config.class, m), null);
  }

  @Test
  void aGoodWriteHasNoProblem() {
    assertThat(write(Map.of("tags", List.of(Map.of("name", "room")), "fields", List.of(Map.of("name", "celsius"))))).isEmpty();
  }

  @Test
  void theMeasurementIsAsGivenAndWritable() {
    assertThat(write(Map.of("measurement", "{{payload.m}}"))).anyMatch(w -> w.startsWith("The measurement is taken as it is"));
    assertThat(write(Map.of("measurement", "#x"))).anyMatch(w -> w.contains("comment"));
    assertThat(write(Map.of("measurement", " "))).containsExactly("Give the measurement the points are written to.");
  }

  @Test
  void namesAreOneEachAndNotReserved() {
    assertThat(write(Map.of("tags", List.of(Map.of("name", "a")), "fields", List.of(Map.of("name", "a")))))
        .singleElement().asString().startsWith("The name a is used twice");
    assertThat(write(Map.of("tags", List.of(Map.of("name", "a"), Map.of("name", "a")))))
        .containsExactly("There are two rows for the name a.");
    assertThat(write(Map.of("fields", List.of(Map.of("name", "time"))))).singleElement().asString().startsWith("time is reserved");
    assertThat(write(Map.of("tags", List.of(Map.of("name", "_x"))))).singleElement().asString().startsWith("A tag name cannot start with an underscore");
    assertThat(write(Map.of("tags", List.of(Map.of("name", "x\\"))))).singleElement().asString().contains("ends with a backslash");
  }

  @Test
  void pathsAndNumbersAreChecked() {
    assertThat(write(Map.of("pointsPath", "nope.x", "resultPath", "message.x", "precision", "h", "batchSize", 0, "mostPoints", 2_000_000, "timeLimitSeconds", 0)))
        .containsExactly("Not a valid path.", "Not a valid path.", "Precision is s, ms, us or ns.", "Batch size is 1 to 50000.",
            "Most points is 1 to 1000000.", "Time limit is 1 to 300 seconds.");
  }

  @Test
  void aQueryIsNeverFilledInFromTheMessageAndShowsWhere() {
    List<Problem> p = query(Map.of("query", "SELECT *\nFROM t WHERE id = {{payload.id}}"));
    assertThat(p).singleElement().satisfies(x -> {
      assertThat(x.field()).isEqualTo("query");
      assertThat(x.line()).isEqualTo(2);
      assertThat(x.column()).isEqualTo(19);
      assertThat(x.message()).startsWith("The query is never filled in from the message");
    });
  }

  @Test
  void queryParametersAreNamedOnceEachWithAPathOrAValue() {
    var rows = List.of(Map.of("name", "a", "path", "payload.a"), Map.of("name", "a", "from", "value", "value", 1),
        Map.of("name", "1x", "path", "payload.b"), Map.of("name", "c", "path", ""), Map.of("name", "d", "from", "value"));
    assertThat(query(Map.of("query", "SELECT 1", "parameters", rows)).stream().map(Problem::message))
        .containsExactly("There are two rows for a.", "A parameter's name is letters, digits and _, not starting with a digit.",
            "Give the path of c's value in the message.", "A parameter's value is a text, a number or true/false.");
  }

  @Test
  void anEmptyQueryAndBadLimitsAreSaid() {
    assertThat(query(Map.of("query", " ", "mostRows", 0)).stream().map(Problem::message))
        .containsExactly("There is no query to run.", "Most rows is 1 to 100000.");
  }
}
