// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.redis;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import com.modcron.node.ServiceView;

/**
 * The service type {@code redis}: one Redis server, how to reach it and sign in, and the pool of
 * connections the Redis nodes using it share. Nodes whose services have equal settings share one
 * pool. Redis In keeps a connection of its own.
 */
@ServiceType(
    id = "redis",
    name = "Redis server",
    icon = "database",
    description =
        "A Redis server (or a service that speaks its protocol, such as Valkey): where it is, how to"
            + " sign in, and how many connections Modcron keeps to it. All Redis nodes using"
            + " services with the same settings share one pool of connections. Redis In keeps a"
            + " connection of its own. Not supported: Redis Cluster, Sentinel, and RESP3 with"
            + " client-side caching (the service names one server and speaks RESP2).")
public record RedisService(
    @Field(
            label = "Host",
            required = true,
            help =
                "The server's host name or IP address, for example redis.example.com. Put no user,"
                    + " password or port in it: they have their own fields.")
        String host,
    @Field(label = "Port", kind = FieldKind.NUMBER, defaultValue = "6379", help = "Usually 6379.")
        Integer port,
    @Field(
            label = "User",
            help =
                "The user to sign in as (Redis 6 and later, with access control lists). Empty: the"
                    + " default user, signed in with the password alone (the older requirepass"
                    + " way), or with nothing if the server asks for none.")
        String user,
    @Field(
            label = "Password",
            kind = FieldKind.SECRET,
            help =
                "The password to sign in with. Kept in the server's encrypted secrets file; never shown again, never"
                    + " written to a log line, an alarm, an error or a message. Empty signs in"
                    + " without one.")
        String password,
    @Field(
            label = "Database number",
            kind = FieldKind.NUMBER,
            defaultValue = "0",
            help =
                "The numbered database to use (0 to 1023; a stock server has 0 to 15). Redis"
                    + " Cluster has only 0.")
        Integer database,
    @Field(
            label = "TLS",
            kind = FieldKind.SELECT,
            options = {"disable", "require"},
            defaultValue = "\"disable\"",
            help =
                "disable (the default): no TLS. require: TLS or no connection, with the server's"
                    + " certificate checked against the authorities this Modcron server trusts"
                    + " (Java's own, and those in modcron.tls.extra-certificates) and its name"
                    + " against Host, unless 'Don't check the server's certificate' is on. Without"
                    + " TLS the password and every value can be read on the way: use require on any"
                    + " network you do not control.")
        String tls,
    @Field(
            label = "Don't check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Off (the default): with TLS, the server's certificate must come from an authority"
                    + " this server trusts and name Host. On: it is not checked at all (any"
                    + " issuer, self-signed, expired, any name), for a server whose certificate"
                    + " cannot be put in modcron.tls.extra-certificates. Anyone on the network path"
                    + " could then read or change the traffic, the password included. Has an"
                    + " effect only with TLS. The draft check and the log of each node using this"
                    + " service say so.")
        Boolean skipTlsChecks,
    @Field(
            label = "Most connections",
            kind = FieldKind.NUMBER,
            defaultValue = "4",
            help =
                "The most connections the pool keeps open to this server at once (1 to 100). Every"
                    + " Redis node using this service shares them: a command waits up to 10 seconds"
                    + " for one to come free, then goes to the error output. Redis In does not use"
                    + " them.")
        Integer mostConnections,
    @Field(
            label = "Idle close (minutes)",
            kind = FieldKind.NUMBER,
            defaultValue = "10",
            help =
                "A connection unused for this long is closed (1 to 1440). The next command opens a"
                    + " new one.")
        Integer idleCloseMinutes) {

  static final int DEFAULT_PORT = 6379;
  static final int DEFAULT_MOST_CONNECTIONS = 4;
  static final int DEFAULT_IDLE_CLOSE_MINUTES = 10;

  /** The settings this service describes, with its defaults filled in and checked. */
  Settings settings() throws NodeError {
    String h = host == null ? "" : host.strip();
    if (h.isEmpty()) throw new NodeError("The Redis service has no Host.");
    if (h.contains("/") || h.contains("@") || h.contains("?") || h.contains(" "))
      throw new NodeError("The Redis service's Host is a host name or address only, such as redis.example.com.");
    int p = port == null ? DEFAULT_PORT : port;
    if (p < 1 || p > 65535) throw new NodeError("The Redis service's Port is 1 to 65535.");
    String u = user == null ? "" : user.strip();
    String pw = password == null ? "" : password;
    if (!u.isEmpty() && pw.isEmpty())
      throw new NodeError("The Redis service has a User but no Password: a user signs in with a password.");
    int db = database == null ? 0 : database;
    if (db < 0 || db > 1023) throw new NodeError("The Redis service's Database number is 0 to 1023.");
    String mode = tls == null || tls.isBlank() ? "disable" : tls.strip();
    if (!mode.equals("disable") && !mode.equals("require"))
      throw new NodeError("The Redis service's TLS is disable or require.");
    int most = mostConnections == null ? DEFAULT_MOST_CONNECTIONS : mostConnections;
    if (most < 1 || most > 100) throw new NodeError("The Redis service's Most connections is 1 to 100.");
    int idle = idleCloseMinutes == null ? DEFAULT_IDLE_CLOSE_MINUTES : idleCloseMinutes;
    if (idle < 1 || idle > 1440) throw new NodeError("The Redis service's Idle close is 1 to 1440 minutes.");
    return new Settings(h, p, u, pw, db, mode, Boolean.TRUE.equals(skipTlsChecks), most, idle);
  }

  /** The service a node names, with its settings. */
  static Settings of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) throw new NodeError("Choose a Redis server service.");
    RedisService s = host.service(name.strip(), RedisService.class);
    if (s == null) throw new NodeError("The service " + name.strip() + " has no settings.");
    return s.settings();
  }

  /**
   * The settings of the service a config names, read at deploy; null when it is missing, of another
   * type or not usable (the draft check reports that config, and it declares no need).
   */
  static Settings of(ServiceView services, String name) {
    if (name == null || name.isBlank()) return null;
    RedisService s = services.service(name.strip(), RedisService.class);
    if (s == null) return null;
    try {
      return s.settings();
    } catch (NodeError e) {
      return null;
    }
  }
}
