// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Message;
import com.modcron.testing.NodeHarness;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Every type both ways: written through :name parameters from a message, read back as the JSON the
 * help promises, against a real MariaDB and a real MySQL.
 */
class TypesTest extends Both {
  NodeHarness node(Map<String, Object> config, String zone) {
    return NodeHarness.of(MysqlQuery.class).service("db", db.service()).timeZone(zone).config(config).start();
  }

  static Map<String, Object> from(String name) {
    return Map.of("name", name, "from", "message", "path", "payload." + name);
  }

  static List<Object> params(String... names) {
    List<Object> out = new ArrayList<>();
    for (String n : names) out.add(from(n));
    return out;
  }

  @Test
  void everyIntegerTypeIsAnExactJsonNumber() {
    db.sql(
        "CREATE TABLE ints (id int auto_increment PRIMARY KEY, t1 tinyint, t1u tinyint unsigned, flag tinyint(1),"
            + " s2 smallint, m3 mediumint, i4 int, i4u int unsigned, i8 bigint, i8u bigint unsigned, yr year)");
    db.sql(
        "INSERT INTO ints (t1, t1u, flag, s2, m3, i4, i4u, i8, i8u, yr) VALUES (-128, 255, 1, -32768, 8388607,"
            + " 2147483647, 4294967295, 9007199254740993, 18446744073709551615, 2026)");
    try (var h = node(Map.of("service", "db", "sql", "SELECT * FROM ints", "result", "first-row"), "UTC")) {
      h.send("{}");
      JsonNode r = h.next("out").payload();
      assertThat(r.toString())
          .isEqualTo(
              "{\"id\":1,\"t1\":-128,\"t1u\":255,\"flag\":1,\"s2\":-32768,\"m3\":8388607,\"i4\":2147483647,"
                  + "\"i4u\":4294967295,\"i8\":9007199254740993,\"i8u\":18446744073709551615,\"yr\":2026}");
      for (String n : List.of("id", "t1", "t1u", "flag", "s2", "m3", "i4", "i4u", "i8", "yr"))
        assertThat(r.get(n).isIntegralNumber()).as(n).isTrue();
      assertThat(r.get("flag").isBoolean()).as("tinyint(1) is a number").isFalse();
    }
  }

  @Test
  void decimalsFloatsAndBitsAreNumbers() {
    db.sql("CREATE TABLE nums (d decimal(40,10), d0 decimal(5,0), f float, g double, b bit(8), b64 bit(64))");
    db.sql("INSERT INTO nums VALUES (123456789012345678901234567890.1234567891, 12345, 1.5, 0.1, b'10100101', b'1' )");
    try (var h = node(Map.of("service", "db", "sql", "SELECT * FROM nums", "result", "first-row"), "UTC")) {
      h.send("{}");
      JsonNode r = h.next("out").payload();
      assertThat(r.get("d").decimalValue()).isEqualByComparingTo("123456789012345678901234567890.1234567891");
      assertThat(r.get("d0").asInt()).isEqualTo(12345);
      assertThat(r.get("f").asDouble()).isEqualTo(1.5);
      assertThat(r.get("g").asDouble()).isEqualTo(0.1);
      assertThat(r.get("b").asInt()).isEqualTo(0xA5);
      assertThat(r.get("b64").asInt()).isEqualTo(1);
    }
  }

  @Test
  void textTypesAreText() {
    db.sql("CREATE TABLE texts (c char(3), vc varchar(20), t text, lt longtext, e enum('sad','ok','happy'), s set('a','b','c')) DEFAULT CHARSET utf8mb4");
    try (var h = node(Map.of("service", "db", "sql", "INSERT INTO texts VALUES (:c, :vc, :t, :lt, :e, :s)", "result", "nothing", "parameters", params("c", "vc", "t", "lt", "e", "s")), "UTC")) {
      h.send("{\"c\":\"ab\",\"vc\":\"héllo wörld ✓ 😀\",\"t\":\"line\\nbreak\\ttab 'q' \\\"dq\\\" \\\\ back\",\"lt\":\"\",\"e\":\"ok\",\"s\":\"a,c\"}");
      h.next("out");
    }
    try (var h = node(Map.of("service", "db", "sql", "SELECT * FROM texts", "result", "first-row"), "UTC")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString())
          .isEqualTo("{\"c\":\"ab\",\"vc\":\"héllo wörld ✓ 😀\",\"t\":\"line\\nbreak\\ttab 'q' \\\"dq\\\" \\\\ back\",\"lt\":\"\",\"e\":\"ok\",\"s\":\"a,c\"}");
    }
  }

  /**
   * A database whose time zone tables are not loaded (the usual start of a server) cannot be told
   * a zone by name: the session then takes the server's offset of this moment, so each instant is
   * right and its offset is the one of now ({@link TimeZoneTest} has the zone by name).
   */
  @Test
  void datesAndTimesAreIsoTextAndATimestampHasTheServersOffsetOfNow() {
    db.sql("CREATE TABLE moments (id int, d date, tm time(3), dt datetime(6), ts timestamp(6) NULL)");
    String insert = "INSERT INTO moments VALUES (:id, :d, :tm, :dt, :ts)";
    java.time.ZoneOffset berlin = java.time.ZoneId.of("Europe/Berlin").getRules().getOffset(java.time.Instant.now());
    try (var h = node(Map.of("service", "db", "sql", insert, "result", "nothing", "parameters", params("id", "d", "tm", "dt", "ts")), "Europe/Berlin")) {
      h.send("{\"id\":1,\"d\":\"2026-12-08\",\"tm\":\"13:45:10.250\",\"dt\":\"2026-12-08 13:45:10.123456\",\"ts\":\"2026-12-08 13:45:10.5\"}");
      h.next("out");
      h.send("{\"id\":2,\"d\":\"2026-07-01\",\"tm\":\"00:00:00\",\"dt\":\"2026-07-01 00:00:00\",\"ts\":\"2026-07-01 12:00:00\"}");
      h.next("out");
    }
    String select = "SELECT d, tm, dt, ts FROM moments ORDER BY id";
    try (var h = node(Map.of("service", "db", "sql", select), "Europe/Berlin")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString())
          .isEqualTo(
              "[{\"d\":\"2026-12-08\",\"tm\":\"13:45:10.25\",\"dt\":\"2026-12-08T13:45:10.123456\",\"ts\":\"2026-12-08T13:45:10.5" + berlin + "\"},"
                  + "{\"d\":\"2026-07-01\",\"tm\":\"00:00:00\",\"dt\":\"2026-07-01T00:00:00\",\"ts\":\"2026-07-01T12:00:00" + berlin + "\"}]");
    }
    // the same instant, read by a server in UTC: the timestamp moves with the zone, the datetime does not
    String utc = java.time.OffsetDateTime.of(2026, 12, 8, 13, 45, 10, 500_000_000, berlin).withOffsetSameInstant(java.time.ZoneOffset.UTC)
        .format(java.time.format.DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    try (var h = node(Map.of("service", "db", "sql", "SELECT ts, dt FROM moments WHERE id = 1", "result", "first-row"), "UTC")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"ts\":\"" + utc + "\",\"dt\":\"2026-12-08T13:45:10.123456\"}");
    }
  }

  @Test
  void zeroDatesAndLengthsOfTimeStayAsTheDatabaseWritesThem() {
    db.sql("CREATE TABLE odd (tm time)");
    db.sql("INSERT INTO odd VALUES ('-12:30:00'), ('100:00:01'), ('23:59:59')");
    try (var h = node(Map.of("service", "db", "sql", "SELECT tm, CAST('0000-00-00' AS CHAR) AS z, CAST(NULL AS DATE) AS n FROM odd"), "UTC")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString())
          .isEqualTo("[{\"tm\":\"-12:30:00\",\"z\":\"0000-00-00\",\"n\":null},{\"tm\":\"100:00:01\",\"z\":\"0000-00-00\",\"n\":null},{\"tm\":\"23:59:59\",\"z\":\"0000-00-00\",\"n\":null}]");
    }
    // a zero date held by a date column (permitted by a loose sql_mode)
    db.sql("CREATE TABLE zero (d date, dt datetime)");
    db.sql("SET SESSION sql_mode = ''");
    try (var c = db.server().connect(db.database(), TestDb.USER, TestDb.PASSWORD, false); var s = c.createStatement()) {
      s.execute("SET SESSION sql_mode = ''");
      s.execute("INSERT INTO zero VALUES ('0000-00-00', '0000-00-00 00:00:00')");
    } catch (java.sql.SQLException e) {
      throw new IllegalStateException(e);
    }
    try (var h = node(Map.of("service", "db", "sql", "SELECT d, dt FROM zero", "result", "first-row"), "UTC")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString()).isEqualTo("{\"d\":\"0000-00-00\",\"dt\":\"0000-00-00 00:00:00\"}");
    }
  }

  @Test
  void jsonIsJsonBothWays() {
    db.sql("CREATE TABLE docs (id int, j json)");
    try (var h = node(Map.of("service", "db", "sql", "INSERT INTO docs VALUES (:id, :j)", "result", "nothing", "parameters", params("id", "j")), "UTC")) {
      h.send("{\"id\":1,\"j\":{\"a\":[1,2,{\"b\":null}],\"s\":\"x\",\"n\":1.5}}");
      h.next("out");
      h.send("{\"id\":2,\"j\":[true,\"two\"]}");
      h.next("out");
      h.send("{\"id\":3,\"j\":null}");
      h.next("out");
    }
    try (var h = node(Map.of("service", "db", "sql", "SELECT id, j, JSON_EXTRACT(j, '$[1]') AS second FROM docs ORDER BY id"), "UTC")) {
      h.send("{}");
      // MySQL keeps the keys of a json value in order of their length and name: so read by name
      JsonNode rows = h.next("out").payload();
      JsonNode doc = rows.get(0).get("j");
      assertThat(doc.get("a").toString()).isEqualTo("[1,2,{\"b\":null}]");
      assertThat(doc.get("s").asString()).isEqualTo("x");
      assertThat(doc.get("n").decimalValue()).isEqualByComparingTo("1.5");
      assertThat(rows.get(0).get("second").isNull()).isTrue();
      assertThat(rows.get(1).toString()).isEqualTo("{\"id\":2,\"j\":[true,\"two\"],\"second\":\"two\"}");
      assertThat(rows.get(2).toString()).isEqualTo("{\"id\":3,\"j\":null,\"second\":null}");
    }
  }

  @Test
  void binaryIsBase64OrAnAttachment() {
    db.sql("CREATE TABLE blobs (id int, b binary(4), vb varbinary(20), bl blob, lb longblob)");
    String insert = "INSERT INTO blobs VALUES (:id, FROM_BASE64(:b), FROM_BASE64(:vb), FROM_BASE64(:bl), FROM_BASE64(:lb))";
    try (var h = node(Map.of("service", "db", "sql", insert, "result", "nothing", "parameters", params("id", "b", "vb", "bl", "lb")), "UTC")) {
      h.send("{\"id\":1,\"b\":\"AQIDBA==\",\"vb\":\"q80=\",\"bl\":\"AAECAwQ=\",\"lb\":\"\"}");
      h.next("out");
      h.send("{\"id\":2,\"b\":null,\"vb\":null,\"bl\":null,\"lb\":null}");
      h.next("out");
    }
    try (var h = node(Map.of("service", "db", "sql", "SELECT b, vb, bl, lb FROM blobs ORDER BY id"), "UTC")) {
      h.send("{}");
      assertThat(h.next("out").payload().toString())
          .isEqualTo("[{\"b\":\"AQIDBA==\",\"vb\":\"q80=\",\"bl\":\"AAECAwQ=\",\"lb\":\"\"},{\"b\":null,\"vb\":null,\"bl\":null,\"lb\":null}]");
    }
    try (var h = node(Map.of("service", "db", "sql", "SELECT id, bl AS photo FROM blobs ORDER BY id", "binaryAsAttachment", true), "UTC")) {
      h.send("{}");
      Message out = h.next("out");
      assertThat(out.payload().toString()).isEqualTo("[{\"id\":1,\"photo\":\"photo-1\"},{\"id\":2,\"photo\":null}]");
      assertThat(out.attachments().get("photo-1").copyBytes()).containsExactly(0, 1, 2, 3, 4);
      assertThat(out.attachments().get("photo-1").contentType()).isEqualTo("application/octet-stream");
      assertThat(out.attachments()).hasSize(1);
    }
  }

  @Test
  void everyTypeCanBeNull() {
    db.sql(
        "CREATE TABLE nulls (a tinyint, b bigint unsigned, c decimal(10,2), d double, e bit(3), f varchar(5), g text, h enum('x'),"
            + " i date, j time, k datetime, l timestamp NULL, m year, n json, o blob, p varbinary(3), q binary(2), r char(2))");
    db.sql("INSERT INTO nulls VALUES ()");
    try (var h = node(Map.of("service", "db", "sql", "SELECT * FROM nulls", "result", "first-row"), "Europe/Berlin")) {
      h.send("{}");
      JsonNode r = h.next("out").payload();
      assertThat(r.size()).isEqualTo(18);
      r.forEach(v -> assertThat(v.isNull()).isTrue());
    }
  }

  @Test
  void aBooleanBoundIsOneOrZeroAndANumberStaysExact() {
    db.sql("CREATE TABLE flags (id int, on_ tinyint(1), amount decimal(20,4), big bigint unsigned)");
    try (var h = node(Map.of("service", "db", "sql", "INSERT INTO flags VALUES (:id, :on, :amount, :big)", "result", "nothing", "parameters", params("id", "on", "amount", "big")), "UTC")) {
      h.send("{\"id\":1,\"on\":true,\"amount\":1234567.8912,\"big\":18446744073709551615}");
      h.next("out");
      h.send("{\"id\":2,\"on\":false,\"amount\":-0.0001,\"big\":0}");
      h.next("out");
    }
    assertThat(db.column("SELECT CONCAT(id, ':', on_, ':', amount, ':', big) FROM flags ORDER BY id"))
        .containsExactly("1:1:1234567.8912:18446744073709551615", "2:0:-0.0001:0");
  }
}
