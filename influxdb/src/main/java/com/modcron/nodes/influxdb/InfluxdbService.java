// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.influxdb;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import com.modcron.node.ServiceView;
import java.net.URI;

/**
 * The service type {@code influxdb}: one InfluxDB server, how to reach it and sign in, and the
 * bucket (v2) or database (v3) the nodes use unless a node names another.
 */
@ServiceType(
    id = "influxdb",
    name = "InfluxDB",
    icon = "database",
    description =
        "An InfluxDB server, version 2 or 3: its address, the API token to sign in with, the"
            + " organisation (v2) and the bucket (v2) or database (v3) the InfluxDB nodes use."
            + " Talks to InfluxDB's HTTP API only.")
public record InfluxdbService(
    @Field(
            label = "URL",
            required = true,
            help =
                "Where InfluxDB is, for example http://localhost:8086 (v2) or https://influx.example.com."
                    + " Put no user, password, token or query in it: they have their own fields. A"
                    + " path is kept (InfluxDB behind a reverse proxy at /influx).")
        String url,
    @Field(
            label = "API version",
            kind = FieldKind.SELECT,
            options = {"v2", "v3"},
            defaultValue = "\"v2\"",
            help =
                "v2: InfluxDB 2.x (and 1.8 with its v2 API): writes line protocol to /api/v2/write and"
                    + " queries with Flux through /api/v2/query. v3: InfluxDB 3 (Core, Enterprise,"
                    + " Cloud Dedicated and Serverless): writes to /api/v3/write_lp and queries with SQL"
                    + " through /api/v3/query_sql.")
        String apiVersion,
    @Field(
            label = "API token",
            kind = FieldKind.SECRET,
            help =
                "The token to sign in with. Kept in the server's encrypted secrets file; never shown again, never"
                    + " written to a log line, an alarm, an error or a message. Empty sends none (an"
                    + " InfluxDB 3 started without authentication). A token that can only write is"
                    + " enough for InfluxDB Write; InfluxDB Query needs one that can read.")
        String token,
    @Field(
            label = "Organisation",
            help =
                "v2 only: the organisation's name or ID, which every v2 write and query names."
                    + " Not used by v3.")
        String org,
    @Field(
            label = "Bucket or database",
            help =
                "The v2 bucket, or the v3 database, that InfluxDB Write writes to and (v3) InfluxDB"
                    + " Query reads from. A node can name another. A v2 Flux query names its own"
                    + " bucket in from(bucket: \"...\").")
        String bucket,
    @Field(
            label = "Don't check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Off (the default): with https, InfluxDB's certificate must come from an authority this"
                    + " server trusts (Java's own, and those in modcron.tls.extra-certificates) and"
                    + " name the host in the URL. On: it is not checked at all (any issuer,"
                    + " self-signed, expired, any name), for a server whose certificate cannot be put in"
                    + " modcron.tls.extra-certificates. Anyone on the network path could then read or"
                    + " change the traffic, the token included. Has an effect only with https. The"
                    + " draft check and the log of each node using this service say so.")
        Boolean skipTlsChecks) {

  /** What the nodes need of a service, with its defaults filled in and checked. */
  record Target(
      String base, boolean v3, String token, String org, String bucket, boolean skipTlsChecks) {

    /** The header that signs in, or null for none. */
    String authorization() {
      if (token.isEmpty()) return null;
      return (v3 ? "Bearer " : "Token ") + token;
    }

    /** The bucket or database a node uses: its own, else the service's. */
    String bucketFor(String nodeBucket) throws NodeError {
      String b = nodeBucket == null || nodeBucket.isBlank() ? bucket : nodeBucket.strip();
      if (b.isEmpty())
        throw new NodeError(
            "There is no " + (v3 ? "database" : "bucket") + ": name one in the node, or in the"
                + " InfluxDB service's Bucket or database.");
      return b;
    }

    /** The organisation a v2 call names; the words if the service has none. */
    String orgForV2() throws NodeError {
      if (org.isEmpty())
        throw new NodeError("The InfluxDB service has no Organisation, which every v2 call needs.");
      return org;
    }
  }

  Target target() throws NodeError {
    String u = url == null ? "" : url.strip();
    if (u.isEmpty()) throw new NodeError("The InfluxDB service has no URL.");
    URI uri;
    try {
      uri = new URI(u);
    } catch (java.net.URISyntaxException e) {
      throw new NodeError("The InfluxDB service's URL is not an address, such as http://localhost:8086.");
    }
    String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase();
    if (!scheme.equals("http") && !scheme.equals("https"))
      throw new NodeError("The InfluxDB service's URL starts with http:// or https://.");
    if (uri.getHost() == null || uri.getHost().isEmpty())
      throw new NodeError("The InfluxDB service's URL has no host, such as http://localhost:8086.");
    if (uri.getUserInfo() != null)
      throw new NodeError("The InfluxDB service's URL holds no user or password: the token has its own field.");
    if (uri.getRawQuery() != null || uri.getRawFragment() != null)
      throw new NodeError("The InfluxDB service's URL holds no query or fragment, only the address.");
    String v = apiVersion == null || apiVersion.isBlank() ? "v2" : apiVersion.strip();
    if (!v.equals("v2") && !v.equals("v3"))
      throw new NodeError("The InfluxDB service's API version is v2 or v3.");
    String base = u.endsWith("/") ? u.substring(0, u.length() - 1) : u;
    return new Target(
        base,
        v.equals("v3"),
        token == null ? "" : token.strip(),
        org == null ? "" : org.strip(),
        bucket == null ? "" : bucket.strip(),
        Boolean.TRUE.equals(skipTlsChecks) && scheme.equals("https"));
  }

  /** The service a node names, with its settings. */
  static Target of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) throw new NodeError("Choose an InfluxDB service.");
    InfluxdbService s = host.service(name.strip(), InfluxdbService.class);
    if (s == null) throw new NodeError("The service " + name.strip() + " has no settings.");
    return s.target();
  }

  /** At the draft check: the settings of the service a config names; null if missing or not usable. */
  static Target of(ServiceView services, String name) {
    if (name == null || name.isBlank()) return null;
    InfluxdbService s = services.service(name.strip(), InfluxdbService.class);
    if (s == null) return null;
    try {
      return s.target();
    } catch (NodeError e) {
      return null;
    }
  }

  /** Without the token: for anything printed. */
  @Override
  public String toString() {
    return "InfluxdbService[url=" + url + ", apiVersion=" + apiVersion + "]";
  }
}
