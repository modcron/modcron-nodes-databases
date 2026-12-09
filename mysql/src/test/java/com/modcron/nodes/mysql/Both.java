// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mysql;

import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.EnumSource;

/** A test class that runs once against MariaDB and once against MySQL, each a real server, with a fresh database for each test. */
@ParameterizedClass(name = "{0}")
@EnumSource(Flavour.class)
abstract class Both {
  @Parameter Flavour flavour;
  @RegisterExtension TestDb db = new TestDb();
}
