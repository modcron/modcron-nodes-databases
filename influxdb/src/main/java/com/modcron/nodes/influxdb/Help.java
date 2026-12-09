// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

/** Words the nodes' descriptions share. */
final class Help {
  private Help() {}

  /** What has and has not been tried, said honestly in every node's description. */
  static final String NOT_TRIED =
      " Tried against a real InfluxDB 2.7 server (write, Flux, parameters, types and its error words)"
          + " and against a stand-in of the v3 API; not yet tried against a real InfluxDB 3 or your own server.";
}
