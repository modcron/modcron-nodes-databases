// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.sqlserver;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.testing.NodeHarness;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import tools.jackson.databind.JsonNode;

/**
 * Every type both ways: written through :name parameters from a message, read back as the JSON
 * the help promises, against a real SQL Server.
 */
class TypesTest {
  @RegisterExtension static final TestSqlServer SQL = new TestSqlServer();

  static final List<String> NAMES =
      List.of("ti", "si", "i", "bi", "dec", "num", "mon", "smon", "fl", "re", "bit", "ch", "vch", "nch",
          "nvch", "txt", "ntxt", "x", "u", "dto", "dt2", "dt", "sdt", "d", "tm");

  static final String COLUMNS =
      "ti tinyint, si smallint, i int, bi bigint, dec decimal(38,10), num numeric(10,2), mon money,"
          + " smon smallmoney, fl float, re real, bit bit, ch char(3), vch varchar(20), nch nchar(3),"
          + " nvch nvarchar(20), txt varchar(max), ntxt nvarchar(max), x xml, u uniqueidentifier,"
          + " dto datetimeoffset(3), dt2 datetime2(7), dt datetime, sdt smalldatetime, d date, tm time(3)";

  @BeforeAll
  static void table() {
    SQL.sql("CREATE TABLE every (id int IDENTITY PRIMARY KEY, " + COLUMNS + ", bin binary(2), vbin varbinary(max), j nvarchar(max))");
  }

  static NodeHarness node(Map<String, Object> config) {
    return NodeHarness.of(SqlServerQuery.class).service("db", SQL.service()).config(config).start();
  }

  @Test
  void everyTypeWrittenFromAMessageComesBackAsTheHelpSays() {
    StringBuilder columns = new StringBuilder();
    StringBuilder values = new StringBuilder();
    List<Object> params = new ArrayList<>();
    for (String n : NAMES) {
      columns.append(n).append(", ");
      values.append(":").append(n).append(", ");
      params.add(Map.of("name", n, "from", "message", "path", "payload." + n));
    }
    String insert = "INSERT INTO every (" + columns + "bin, vbin) VALUES (" + values + "CONVERT(varbinary(2), 0xAB01), CONVERT(varbinary(max), :vbin, 2))";
    params.add(Map.of("name", "vbin", "from", "message", "path", "payload.vbin"));
    try (var h = node(Map.of("service", "db", "sql", insert, "result", "row-count", "parameters", params))) {
      h.send(
          """
          {"ti": 255, "si": -32768, "i": 2147483647, "bi": 9007199254740993,
           "dec": "123456789012345678.1234567891", "num": 12345678.9, "mon": "922337203685477.5807", "smon": "-214748.3648",
           "fl": 1.5, "re": 0.1, "bit": true,
           "ch": "ab", "vch": "text", "nch": "né", "nvch": "日本語", "txt": "long", "ntxt": "🎉",
           "x": "<a b='1'><c/></a>", "u": "6F9619FF-8B86-D011-B42D-00C04FC964FF",
           "dto": "2026-12-09T10:11:12.345+05:30", "dt2": "2026-12-09T10:11:12.1234567",
           "dt": "2026-12-09T10:11:12.123", "sdt": "2026-12-09T10:11:00", "d": "2026-12-09", "tm": "10:11:12.345",
           "vbin": "0A0B"}
          """);
      assertThat(h.next("out").payload().asInt()).isEqualTo(1);
    }
    String select = "SELECT " + String.join(", ", NAMES) + ", bin, vbin FROM every WHERE ti IS NOT NULL";
    try (var h = node(Map.of("service", "db", "sql", select, "result", "first-row"))) {
      h.send("{}");
      JsonNode row = h.next("out").payload();
      assertThat(row.get("ti").toString()).isEqualTo("255");
      assertThat(row.get("si").toString()).isEqualTo("-32768");
      assertThat(row.get("i").toString()).isEqualTo("2147483647");
      assertThat(row.get("bi").toString()).as("exact past 2^53").isEqualTo("9007199254740993");
      assertThat(row.get("dec").toString()).isEqualTo("123456789012345678.1234567891");
      assertThat(row.get("num").toString()).isEqualTo("12345678.90");
      assertThat(row.get("mon").toString()).isEqualTo("922337203685477.5807");
      assertThat(row.get("smon").toString()).isEqualTo("-214748.3648");
      assertThat(row.get("fl").toString()).isEqualTo("1.5");
      assertThat(row.get("re").toString()).as("a real is not widened to a double's digits").isEqualTo("0.1");
      assertThat(row.get("bit").toString()).isEqualTo("true");
      assertThat(row.get("ch").asString()).as("char is padded as SQL Server keeps it").isEqualTo("ab ");
      assertThat(row.get("vch").asString()).isEqualTo("text");
      assertThat(row.get("nch").asString()).isEqualTo("né ");
      assertThat(row.get("nvch").asString()).isEqualTo("日本語");
      assertThat(row.get("txt").asString()).isEqualTo("long");
      assertThat(row.get("ntxt").asString()).isEqualTo("🎉");
      assertThat(row.get("x").asString()).isEqualTo("<a b=\"1\"><c/></a>");
      assertThat(row.get("u").asString()).isEqualToIgnoringCase("6F9619FF-8B86-D011-B42D-00C04FC964FF");
      assertThat(row.get("dto").asString()).as("with its own offset").isEqualTo("2026-12-09T10:11:12.345+05:30");
      assertThat(row.get("dt2").asString()).isEqualTo("2026-12-09T10:11:12.1234567");
      assertThat(row.get("dt").asString()).isEqualTo("2026-12-09T10:11:12.123");
      assertThat(row.get("sdt").asString()).isEqualTo("2026-12-09T10:11:00");
      assertThat(row.get("d").asString()).isEqualTo("2026-12-09");
      assertThat(row.get("tm").asString()).isEqualTo("10:11:12.345");
      assertThat(row.get("bin").asString()).isEqualTo("qwE=");
      assertThat(row.get("vbin").asString()).isEqualTo("Cgs=");
    }
  }

  @Test
  void nullsComeBackAsNullForEveryType() {
    SQL.sql("INSERT INTO every (ti) VALUES (NULL)");
    String select = "SELECT " + String.join(", ", NAMES) + ", bin, vbin, j FROM every WHERE ti IS NULL";
    try (var h = node(Map.of("service", "db", "sql", select, "result", "first-row"))) {
      h.send("{}");
      JsonNode row = h.next("out").payload();
      assertThat(row.size()).isEqualTo(NAMES.size() + 3);
      row.forEachEntry((k, v) -> assertThat(v.isNull()).as(k).isTrue());
    }
  }

  @Test
  void numbersAndBooleansBindWithTheirOwnTypes() {
    String sql = "SELECT SQL_VARIANT_PROPERTY(:a, 'BaseType') AS a, SQL_VARIANT_PROPERTY(:b, 'BaseType') AS b,"
        + " SQL_VARIANT_PROPERTY(:c, 'BaseType') AS c, SQL_VARIANT_PROPERTY(:d, 'BaseType') AS d, SQL_VARIANT_PROPERTY(:e, 'BaseType') AS e";
    List<Object> params = List.of(
        Map.of("name", "a", "from", "value", "value", 42),
        Map.of("name", "b", "from", "value", "value", 1.25),
        Map.of("name", "c", "from", "value", "value", true),
        Map.of("name", "d", "from", "value", "value", "text"),
        Map.of("name", "e", "from", "value", "value", new java.math.BigInteger("12345678901234567890")));
    try (var h = node(Map.of("service", "db", "sql", sql, "result", "first-row", "parameters", params))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"a\":\"bigint\",\"b\":\"decimal\",\"c\":\"bit\",\"d\":\"nvarchar\",\"e\":\"decimal\"}");
    }
  }

  @Test
  void typesWithoutAJsonShapeAreTheirText() {
    String sql = "SELECT CAST(1 AS sql_variant) AS v, geography::Point(47.65, -122.35, 4326) AS g, hierarchyid::Parse('/1/2/') AS h";
    try (var h = node(Map.of("service", "db", "sql", sql, "result", "first-row"))) {
      h.send("{}");
      JsonNode row = h.next("out").payload();
      assertThat(row.get("v").asString()).isEqualTo("1");
      assertThat(row.get("g").isString()).isTrue();
      assertThat(row.get("h").isString()).isTrue();
    }
  }

  @Test
  void identityColumnsAreNumbers() {
    SQL.sql("CREATE TABLE ids (id int IDENTITY PRIMARY KEY, n int NULL)");
    SQL.sql("INSERT INTO ids DEFAULT VALUES; CREATE TABLE bigids (big bigint IDENTITY(5000000000, 1) PRIMARY KEY); INSERT INTO bigids DEFAULT VALUES");
    try (var h = node(Map.of("service", "db", "sql", "SELECT id, (SELECT big FROM bigids) AS big FROM ids", "result", "first-row"))) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"id\":1,\"big\":5000000000}");
    }
  }

  @Test
  void largeTextAndBinaryColumnsAreReadWhole() {
    try (var h = node(Map.of("service", "db", "sql", "SELECT REPLICATE(CAST(N'é' AS nvarchar(max)), 100000) AS t, CONVERT(varbinary(max), REPLICATE(CAST('a' AS varchar(max)), 100000)) AS b", "result", "first-row"))) {
      h.send("{}");
      JsonNode row = h.next("out").payload();
      assertThat(row.get("t").asString()).hasSize(100000).matches("é+");
      assertThat(java.util.Base64.getDecoder().decode(row.get("b").asString())).hasSize(100000);
    }
  }
}
