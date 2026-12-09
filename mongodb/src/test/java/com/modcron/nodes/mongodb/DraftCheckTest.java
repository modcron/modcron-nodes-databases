// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import com.modcron.node.Configs;
import com.modcron.node.Problem;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** What the draft check says, without a server. */
class DraftCheckTest {
  static List<String> check(Object... config) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("service", "db");
    m.put("collection", "c");
    for (int i = 0; i < config.length; i += 2) m.put((String) config[i], config[i + 1]);
    return new MongodbNode().validate(Configs.build(MongodbNode.Config.class, m), null).stream().map(p -> p.severity() + " " + p.field() + ": " + p.message()).toList();
  }

  @Test
  void aValidNodeHasNoProblem() {
    assertThat(check()).isEmpty();
    assertThat(check("operation", "update-many", "filter", "{\"a\": 1}", "update", "{\"$set\": {\"b\": 2}}")).isEmpty();
  }

  @Test
  void refusedInTheNodesOwnJson() {
    assertThat(check("filter", "{\"$where\": \"this.a\"}")).singleElement().asString().contains("filter: $where is refused");
    assertThat(check("filter", "{\"$expr\": {\"$function\": {\"body\": \"x\", \"args\": [], \"lang\": \"js\"}}}")).singleElement().asString().contains("$function is refused");
    assertThat(check("operation", "aggregate", "pipeline", "[{\"$out\": \"x\"}]")).singleElement().asString().contains("$out is refused");
    assertThat(check("operation", "aggregate", "pipeline", "[{\"$merge\": {\"into\": \"x\"}}]")).singleElement().asString().contains("$merge is refused");
    assertThat(check("operation", "aggregate", "pipeline", "[{\"$group\": {\"_id\": 1, \"a\": {\"$accumulator\": {}}}}]")).singleElement().asString().contains("$accumulator is refused");
    assertThat(check("filter", "{\"a\": \"{{payload.a}}\"}")).singleElement().asString().contains("never filled in from the message");
    assertThat(check("filter", "not json")).singleElement().asString().contains("is not a JSON object");
  }

  @Test
  void parametersAreCheckedBothWays() {
    assertThat(check("filter", "{\"a\": {\"$param\": \"x\"}}")).singleElement().asString().contains("{\"$param\": \"x\"} has no row in Parameters.");
    assertThat(check("parameters", List.of(Map.of("name", "y", "from", "value", "value", 1)))).singleElement().asString().startsWith("WARNING").contains("y is not used");
    assertThat(check("filter", "{\"a\": {\"$param\": \"x\", \"b\": 1}}", "parameters", List.of(Map.of("name", "x", "from", "value", "value", 1)))).anyMatch(s -> s.contains("placeholder is an object with that one key"));
    assertThat(check("filter", "{\"a\": {\"$param\": \"x\"}}", "parameters", List.of(Map.of("name", "x", "from", "message", "path", "payload..x")))).singleElement().asString().contains("not a path");
  }

  @Test
  void writesNeedAFilterOrAllowAll() {
    assertThat(check("operation", "delete-many", "filter", "{}")).singleElement().asString().contains("The filter is empty");
    assertThat(check("operation", "delete-many", "filter", "{}", "allowAll", true)).isEmpty();
    assertThat(check("operation", "update-one", "filter", "{}", "update", "{\"$set\": {\"a\": 1}}")).singleElement().asString().contains("The filter is empty");
    assertThat(check("operation", "find", "filter", "{}")).isEmpty();
  }

  @Test
  void updatesUseOperators() {
    assertThat(check("operation", "update-one", "filter", "{\"a\": 1}", "update", "{\"b\": 2}")).singleElement().asString().contains("uses operators");
    assertThat(check("operation", "update-one", "filter", "{\"a\": 1}", "update", "[]")).singleElement().asString().contains("no stage");
  }

  @Test
  void limitsAndNames() {
    assertThat(check("limit", 0)).singleElement().asString().contains("Limit is 1 to 100,000");
    assertThat(check("skip", -1)).singleElement().asString().contains("Skip is 0 to 1,000,000");
    assertThat(check("timeLimitSeconds", 301)).singleElement().asString().contains("1 to 300 seconds");
    assertThat(check("collection", "system.users")).singleElement().asString().contains("system.");
    assertThat(check("collection", "a$b")).singleElement().asString().contains("$");
  }
}
