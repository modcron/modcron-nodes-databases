// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.engine.Engine;
import com.modcron.engine.NodeTypeInfo;
import com.modcron.node.ServiceView;
import java.util.List;
import org.junit.jupiter.api.Test;

/** What the configuration window and bots see of this plugin's types. */
class CatalogueTest {
  static List<NodeTypeInfo> load() {
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(InfluxdbWrite.class, InfluxdbQuery.class, InfluxdbService.class).build();
    engine.start();
    try {
      return engine.monitor().nodeTypes();
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
  }

  @Test
  void everyTypeIsDescribedAndEveryFieldHasHelp() {
    List<NodeTypeInfo> types = load();
    assertThat(types).extracting(NodeTypeInfo::id).containsExactlyInAnyOrder("influxdb-write", "influxdb-query");
    for (NodeTypeInfo t : types) {
      assertThat(t.category()).as(t.id()).isEqualTo("databases");
      assertThat(t.description()).as(t.id()).contains("not yet tried against a real InfluxDB 3");
      var service = t.fields().stream().filter(f -> f.name().equals("service")).findFirst().orElseThrow();
      assertThat(service.kind()).isEqualTo("service");
      assertThat(service.serviceType()).isEqualTo("influxdb");
      assertThat(service.required()).isTrue();
      for (var f : t.fields()) {
        assertThat(f.label()).as(t.id() + "." + f.name()).isNotBlank();
        assertThat(f.help()).as(t.id() + "." + f.name()).isNotBlank();
      }
    }
  }

  @Test
  void theTokenIsASecretAndNothingPrintsIt() {
    var s = new InfluxdbService("http://h:8086", "v2", "super-secret-token", "o", "b", false);
    assertThat(s.toString()).doesNotContain("super-secret-token");
    Engine engine = Engine.builder().classPathNodeTypes(false).nodeTypes(InfluxdbService.class).build();
    engine.start();
    try {
      var info = engine.monitor().serviceTypes().stream().filter(t -> t.id().equals("influxdb")).findFirst().orElseThrow();
      var token = info.fields().stream().filter(f -> f.name().equals("token")).findFirst().orElseThrow();
      assertThat(token.kind()).isEqualTo("secret");
    } finally {
      engine.shutdown(java.time.Duration.ZERO);
    }
  }

  static ServiceView services(InfluxdbService s) {
    return new ServiceView() {
      @Override
      @SuppressWarnings("unchecked")
      public <S extends Record> S service(String name, Class<S> type) {
        return name.equals("influx") ? (S) s : null;
      }
    };
  }

  @Test
  void aNodeSaysItSkipsTlsChecksOnlyWhenTheServiceDoesAndUsesHttps() {
    var write = new InfluxdbWrite();
    var query = new InfluxdbQuery();
    var wc = com.modcron.node.Configs.build(InfluxdbWrite.Config.class, java.util.Map.of("service", "influx", "measurement", "m"));
    var qc = com.modcron.node.Configs.build(InfluxdbQuery.Config.class, java.util.Map.of("service", "influx", "query", "q"));
    var skipping = services(new InfluxdbService("https://h", "v2", "t", "o", "b", true));
    var checking = services(new InfluxdbService("https://h", "v2", "t", "o", "b", false));
    var plainHttp = services(new InfluxdbService("http://h", "v2", "t", "o", "b", true));
    assertThat(write.skipsTlsChecks(wc, skipping)).isTrue();
    assertThat(query.skipsTlsChecks(qc, skipping)).isTrue();
    assertThat(write.skipsTlsChecks(wc, checking)).isFalse();
    assertThat(query.skipsTlsChecks(qc, plainHttp)).as("no TLS, nothing to skip").isFalse();
    assertThat(write.skipsTlsChecks(wc, ServiceView.NONE)).isFalse();
  }

  @Test
  void sizesAreSaidInMbAndKbNeverMibOrKib() {
    for (NodeTypeInfo t : load()) {
      org.assertj.core.api.Assertions.assertThat(String.valueOf(t.description()))
          .as(t.id())
          .doesNotContainPattern("[KMG]iB");
      unitsOf(t.id(), t.fields());
    }
  }

  private static void unitsOf(String where, java.util.List<com.modcron.engine.FieldInfo> fields) {
    if (fields == null) {
      return;
    }
    for (var f : fields) {
      org.assertj.core.api.Assertions.assertThat(f.label() + " / " + f.help())
          .as(where + "." + f.name())
          .doesNotContainPattern("[KMG]iB");
      unitsOf(where + "." + f.name(), f.fields());
    }
  }
}
