// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.modcron.node.NodeError;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.node.ObjectNode;

/** Flux's annotated CSV answer, as read into rows. */
class FluxCsvTest {
  static List<ObjectNode> read(String csv, int most) throws Exception {
    return FluxCsv.rows(new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)), most);
  }

  static final String ONE_TABLE =
      "#datatype,string,long,dateTime:RFC3339,double,string,boolean,unsignedLong\r\n"
          + ",result,table,_time,_value,host,up,big\r\n"
          + ",_result,0,2025-03-01T12:00:00Z,21.5,a,true,18446744073709551615\r\n"
          + ",_result,0,2025-03-01T12:01:00Z,,\"b,\"\"c\"\"\nd\",false,3\r\n"
          + "\r\n";

  @Test
  void rowsAreObjectsByColumnTypedByTheDatatype() throws Exception {
    List<ObjectNode> rows = read(ONE_TABLE, 10);
    assertThat(rows).hasSize(2);
    assertThat(rows.get(0).toString())
        .isEqualTo("{\"table\":0,\"_time\":\"2025-03-01T12:00:00Z\",\"_value\":21.5,\"host\":\"a\",\"up\":true,\"big\":18446744073709551615}");
    // an empty cell is null; quotes, commas and line breaks inside quotes are kept
    assertThat(rows.get(1).path("_value").isNull()).isTrue();
    assertThat(rows.get(1).path("host").asString()).isEqualTo("b,\"c\"\nd");
    assertThat(rows.get(1).path("up").asBoolean()).isFalse();
    assertThat(rows.get(1).has("result")).isFalse();
  }

  @Test
  void severalTablesAreOneListOfRowsWithTheirTableNumber() throws Exception {
    String csv =
        "#datatype,string,long,double\n,result,table,_value\n,_result,0,1\n,_result,0,2\n\n"
            + "#datatype,string,long,string\n,result,table,name\n,_result,1,x\n\n";
    List<ObjectNode> rows = read(csv, 10);
    assertThat(rows.stream().map(ObjectNode::toString))
        .containsExactly("{\"table\":0,\"_value\":1.0}", "{\"table\":0,\"_value\":2.0}", "{\"table\":1,\"name\":\"x\"}");
  }

  @Test
  void nothingAnsweredIsNoRows() throws Exception {
    assertThat(read("", 10)).isEmpty();
    assertThat(read("\r\n", 10)).isEmpty();
  }

  @Test
  void anErrorTableIsTheFailureInWords() {
    String csv = "#datatype,string,string\n,error,reference\n,\"failed to create physical plan: bucket \"\"x\"\" not found\",897\n";
    assertThatThrownBy(() -> read(csv, 10)).isInstanceOf(NodeError.class)
        .hasMessage("InfluxDB could not run the query: failed to create physical plan: bucket \"x\" not found (reference 897)");
  }

  @Test
  void oneRowMoreThanTheMostIsRefusedNotCut() throws Exception {
    assertThat(read(ONE_TABLE, 2)).hasSize(2);
    assertThatThrownBy(() -> read(ONE_TABLE, 1)).isInstanceOf(FluxCsv.TooMany.class);
  }

  @Test
  void aLineBreakInAQuotedCellEndedWithCrlfIsTheLineFeedThatWasStored() throws Exception {
    List<ObjectNode> rows = read("#datatype,string,long,string\r\n,result,table,s\r\n,_result,0,\"a\r\nb\nc\"\r\n", 10);
    assertThat(rows.getFirst().path("s").asString()).isEqualTo("a\nb\nc");
  }

  @Test
  void anAnswerWithoutADatatypeKeepsText() throws Exception {
    assertThat(read(",result,table,v\n,_result,0,5\n", 10).getFirst().toString()).isEqualTo("{\"table\":\"0\",\"v\":\"5\"}");
  }

  @Test
  void aNumberThatIsNotOneStaysText() throws Exception {
    List<ObjectNode> rows = read("#datatype,string,long,double\n,result,table,_value\n,_result,0,NaN\n,_result,0,+Inf\n", 10);
    assertThat(rows.get(0).path("_value").asString()).isEqualTo("NaN");
    assertThat(rows.get(1).path("_value").asString()).isEqualTo("+Inf");
  }
}
