// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.JsonNode;

/** The line protocol as built from JSON values, without a server. */
class LineProtocolTest {
  static final JsonMapper J = JsonMapper.builder().build();

  static JsonNode j(String json) {
    return J.readTree(json);
  }

  static LineProtocol.Value v(String name, String json, String type) {
    return new LineProtocol.Value(name, j(json), type);
  }

  @Test
  void aPointIsMeasurementTagsFieldsAndTime() throws Exception {
    String line = LineProtocol.line("temperature", Map.of("room", "kitchen", "floor", "1"),
        List.of(v("celsius", "21.5", "auto"), v("ok", "true", "auto"), v("note", "\"fine\"", "auto")), 1_700_000_000_000L);
    // tags in key order, fields in the order given
    assertThat(line).isEqualTo("temperature,floor=1,room=kitchen celsius=21.5,ok=t,note=\"fine\" 1700000000000");
  }

  @Test
  void withoutATimeTheLineEndsAfterTheFields() throws Exception {
    assertThat(LineProtocol.line("m", Map.of(), List.of(v("a", "1", "auto")), null)).isEqualTo("m a=1.0");
  }

  @Test
  void spacesCommasAndEqualsSignsAreEscapedWhereTheProtocolAsksForIt() throws Exception {
    String line = LineProtocol.line("my measure,1", Map.of("a b", "c,d=e"), List.of(v("f g,h=i", "\"say \\\"hi\\\" \\\\ ok\"", "auto")), null);
    assertThat(line).isEqualTo("my\\ measure\\,1,a\\ b=c\\,d\\=e f\\ g\\,h\\=i=\"say \\\"hi\\\" \\\\ ok\"");
  }

  @Test
  void aTextFieldMayHoldALineBreakInsideItsQuotes() throws Exception {
    assertThat(LineProtocol.line("m", Map.of(), List.of(v("t", "\"a\\nb\"", "auto")), null)).isEqualTo("m t=\"a\nb\"");
  }

  @Test
  void typesAreTheFieldsOwn() throws Exception {
    assertThat(LineProtocol.line("m", Map.of(), List.of(v("a", "7", "integer"), v("b", "\"8\"", "integer"), v("c", "9.0", "integer"),
        v("d", "\"2.5\"", "float"), v("e", "\"true\"", "boolean"), v("f", "12", "string"), v("g", "[1,2]", "string"), v("h", "{\"k\":1}", "string")), null))
        .isEqualTo("m a=7i,b=8i,c=9i,d=2.5,e=t,f=\"12\",g=\"[1,2]\",h=\"{\\\"k\\\":1}\"");
  }

  @Test
  void aNumberIsFloatUnlessTheFieldSaysInteger() throws Exception {
    // InfluxDB refuses to mix the two in one field, so the plugin never guesses from the value
    assertThat(LineProtocol.line("m", Map.of(), List.of(v("a", "5", "auto"), v("b", "5", "float")), null)).isEqualTo("m a=5.0,b=5.0");
  }

  @Test
  void whatCannotBeWrittenExactlyIsRefusedInWords() {
    assertRefused(v("a", "\"abc\"", "float"), "The field a is the text 'abc', not a number.");
    assertRefused(v("a", "\"1.5\"", "integer"), "The field a is the text '1.5', not a whole number.");
    assertRefused(v("a", "1.5", "integer"), "The field a is 1.5, not a whole number, so it cannot be written as integer.");
    assertRefused(v("a", "99999999999999999999", "integer"), "The field a is too large for an integer (past 2^63-1).");
    assertRefused(v("a", "\"maybe\"", "boolean"), "The field a is not true or false, so it cannot be written as boolean.");
    assertRefused(v("a", "[1]", "auto"), "The field a is a list: give it the type string to write it as JSON text, or write its parts.");
    assertRefused(v("a", "{}", "auto"), "The field a is an object: give it the type string to write it as JSON text, or write its parts.");
    assertRefused(v("a", "1", "decimal"), "The field a has the type 'decimal': it is auto, float, integer, string or boolean.");
  }

  private static void assertRefused(LineProtocol.Value f, String words) {
    assertThatThrownBy(() -> LineProtocol.line("m", Map.of(), List.of(f), null)).isInstanceOf(NodeError.class).hasMessage(words);
  }

  @Test
  void namesThatLineProtocolCannotCarryAreRefused() {
    assertThatThrownBy(() -> LineProtocol.line("a\nb", Map.of(), List.of(v("f", "1", "auto")), null)).hasMessageContaining("holds a line break");
    assertThatThrownBy(() -> LineProtocol.line("m", Map.of("t", "x\\"), List.of(v("f", "1", "auto")), null)).hasMessageContaining("ends with a backslash");
    assertThatThrownBy(() -> LineProtocol.line("#m", Map.of(), List.of(v("f", "1", "auto")), null)).hasMessageContaining("comment");
    assertThatThrownBy(() -> LineProtocol.line("", Map.of(), List.of(v("f", "1", "auto")), null)).hasMessage("The measurement is empty.");
  }

  @Test
  void aTimeIsANumberOfTheUnitOrAnIsoText() throws Exception {
    assertThat(LineProtocol.time(j("1700000000123"), "ms")).isEqualTo(1_700_000_000_123L);
    assertThat(LineProtocol.time(j("\"1700000000123\""), "ms")).isEqualTo(1_700_000_000_123L);
    assertThat(LineProtocol.time(j("\"2025-03-01T12:00:00.123456789Z\""), "s")).isEqualTo(1_740_830_400L);
    assertThat(LineProtocol.time(j("\"2025-03-01T12:00:00.123456789Z\""), "ms")).isEqualTo(1_740_830_400_123L);
    assertThat(LineProtocol.time(j("\"2025-03-01T12:00:00.123456789Z\""), "us")).isEqualTo(1_740_830_400_123_456L);
    assertThat(LineProtocol.time(j("\"2025-03-01T12:00:00.123456789Z\""), "ns")).isEqualTo(1_740_830_400_123_456_789L);
    assertThat(LineProtocol.time(j("\"2025-03-01T13:00:00+01:00\""), "s")).isEqualTo(1_740_830_400L);
    assertThat(LineProtocol.time(j("\"2025-03-01T12:00:00\""), "s")).as("no offset is UTC").isEqualTo(1_740_830_400L);
    assertThat(LineProtocol.time(j("\"2025-03-01\""), "s")).isEqualTo(1_740_787_200L);
  }

  @Test
  void aTimeThatIsNeitherIsRefused() {
    assertThatThrownBy(() -> LineProtocol.time(j("\"yesterday\""), "ms")).hasMessageContaining("neither a number of milliseconds nor an ISO 8601 time");
    assertThatThrownBy(() -> LineProtocol.time(j("1.5"), "ms")).hasMessage("The time 1.5 is not a whole number of milliseconds.");
    assertThatThrownBy(() -> LineProtocol.time(j("\"9999-12-31T00:00:00Z\""), "ns")).hasMessageContaining("outside what InfluxDB stores");
  }
}
