// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.postgresql;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import com.modcron.node.ServiceView;

/**
 * The service type {@code postgresql}: one PostgreSQL database, how to reach it and sign in, and the
 * pool of connections the nodes using it share. Nodes whose services have equal settings share one
 * pool.
 */
@ServiceType(
    id = "postgresql",
    name = "PostgreSQL database",
    icon = "database",
    description =
        "A PostgreSQL database: where it is, how to sign in, and how many connections Modcron keeps"
            + " to it. All PostgreSQL Query nodes using services with the same settings share one"
            + " pool of connections. PostgreSQL Listen keeps a connection of its own.")
public record PostgresqlService(
    @Field(
            label = "Host",
            required = true,
            help =
                "The database server's host name or IP address, for example db.example.com. Put no"
                    + " user, password or port in it: they have their own fields.")
        String host,
    @Field(label = "Port", kind = FieldKind.NUMBER, defaultValue = "5432", help = "Usually 5432.")
        Integer port,
    @Field(label = "Database", required = true, help = "The name of the database to use.")
        String database,
    @Field(label = "User", required = true, help = "The user to sign in as.") String user,
    @Field(
            label = "Password",
            kind = FieldKind.SECRET,
            help =
                "The password to sign in with. Kept in the server's encrypted secrets file; never shown again, never"
                    + " written to a log line, an alarm, an error or a message. Empty signs in"
                    + " without one.")
        String password,
    @Field(
            label = "TLS",
            kind = FieldKind.SELECT,
            options = {"disable", "prefer", "require"},
            defaultValue = "\"prefer\"",
            help =
                "prefer (the default): TLS when the server offers it, otherwise without. require:"
                    + " TLS or no connection. disable: never TLS. Whenever TLS is used, the"
                    + " server's certificate is checked against the authorities this Modcron"
                    + " server trusts (Java's own, and those in modcron.tls.extra-certificates),"
                    + " and its name against Host, unless 'Don't check the server's certificate' is"
                    + " on. prefer goes on without TLS only when the server offers none; a"
                    + " certificate that fails the check is refused, never quietly replaced by"
                    + " no TLS. A stock Debian or Ubuntu PostgreSQL uses a self-signed"
                    + " certificate: add it to modcron.tls.extra-certificates, or turn on 'Don't"
                    + " check the server's certificate'. Without TLS the sign-in can be read on"
                    + " the way: with prefer, have the server sign in with scram-sha-256"
                    + " (pg_hba.conf), never password or md5, or use require.")
        String tls,
    @Field(
            label = "Don't check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Off (the default): with TLS, the database server's certificate must come from an"
                    + " authority this server trusts and name Host. On: it is not checked at all"
                    + " (any issuer, self-signed, expired, any name), for a database whose"
                    + " certificate cannot be put in modcron.tls.extra-certificates. Anyone on the"
                    + " network path could then read or change the traffic, the password"
                    + " included. Has an effect only with TLS. The draft check and the log of each"
                    + " node using this service say so.")
        Boolean skipTlsChecks,
    @Field(
            label = "Most connections",
            kind = FieldKind.NUMBER,
            defaultValue = "4",
            help =
                "The most connections the pool keeps open to this database at once (1 to 100)."
                    + " Every PostgreSQL Query node using this service shares them: a query waits"
                    + " up to 10 seconds for one to come free, then goes to the error output."
                    + " Each one counts in the server's memory for connections.")
        Integer mostConnections,
    @Field(
            label = "Idle close (minutes)",
            kind = FieldKind.NUMBER,
            defaultValue = "10",
            help =
                "A connection unused for this long is closed (1 to 1440). The next query opens a"
                    + " new one.")
        Integer idleCloseMinutes) {

  static final int DEFAULT_PORT = 5432;
  static final int DEFAULT_MOST_CONNECTIONS = 4;
  static final int DEFAULT_IDLE_CLOSE_MINUTES = 10;

  /** The settings this service describes, with its defaults filled in and checked. */
  Settings settings() throws NodeError {
    String h = host == null ? "" : host.strip();
    if (h.isEmpty()) throw new NodeError("The PostgreSQL service has no Host.");
    if (h.contains("/") || h.contains("@") || h.contains("?"))
      throw new NodeError(
          "The PostgreSQL service's Host is a host name or address only, such as db.example.com.");
    int p = port == null ? DEFAULT_PORT : port;
    if (p < 1 || p > 65535) throw new NodeError("The PostgreSQL service's Port is 1 to 65535.");
    String db = database == null ? "" : database.strip();
    if (db.isEmpty()) throw new NodeError("The PostgreSQL service has no Database.");
    String u = user == null ? "" : user.strip();
    if (u.isEmpty()) throw new NodeError("The PostgreSQL service has no User.");
    String mode = tls == null || tls.isBlank() ? "prefer" : tls.strip();
    if (!mode.equals("disable") && !mode.equals("prefer") && !mode.equals("require"))
      throw new NodeError("The PostgreSQL service's TLS is disable, prefer or require.");
    int most = mostConnections == null ? DEFAULT_MOST_CONNECTIONS : mostConnections;
    if (most < 1 || most > 100)
      throw new NodeError("The PostgreSQL service's Most connections is 1 to 100.");
    int idle = idleCloseMinutes == null ? DEFAULT_IDLE_CLOSE_MINUTES : idleCloseMinutes;
    if (idle < 1 || idle > 1440)
      throw new NodeError("The PostgreSQL service's Idle close is 1 to 1440 minutes.");
    return new Settings(
        h, p, db, u, password == null ? "" : password, mode, Boolean.TRUE.equals(skipTlsChecks), most, idle);
  }

  /** The service a node names, with its settings. */
  static Settings of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) throw new NodeError("Choose a PostgreSQL database service.");
    PostgresqlService s = host.service(name.strip(), PostgresqlService.class);
    if (s == null) throw new NodeError("The service " + name.strip() + " has no settings.");
    return s.settings();
  }

  /**
   * The settings of the service a config names, read at deploy; null when it is missing, of
   * another type or not usable (the draft check reports that config, and it declares no need).
   */
  static Settings of(ServiceView services, String name) {
    if (name == null || name.isBlank()) return null;
    PostgresqlService s = services.service(name.strip(), PostgresqlService.class);
    if (s == null) return null;
    try {
      return s.settings();
    } catch (NodeError e) {
      return null;
    }
  }
}
