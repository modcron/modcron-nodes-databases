// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.mongodb;

import com.modcron.node.Field;
import com.modcron.node.FieldKind;
import com.modcron.node.NodeError;
import com.modcron.node.NodeHost;
import com.modcron.node.ServiceType;
import com.modcron.node.ServiceView;

/**
 * The service type {@code mongodb}: one MongoDB deployment and database, how to reach it and sign
 * in, and the client the nodes using it share. Nodes whose services have equal settings share one
 * client (and so one pool of connections).
 */
@ServiceType(
    id = "mongodb",
    name = "MongoDB database",
    icon = "database",
    description =
        "A MongoDB database: where it is, how to sign in, and how many connections Modcron keeps to"
            + " it. Give either a connection string (mongodb:// or mongodb+srv://, kept as a secret)"
            + " or a host, user and password. All MongoDB nodes using services with the same"
            + " settings share one client. MongoDB In keeps a client of its own.")
public record MongodbService(
    @Field(
            label = "Connection string",
            kind = FieldKind.SECRET,
            help =
                "A MongoDB connection string, such as mongodb+srv://user:password@cluster.example.net/shop"
                    + " or mongodb://user:password@db1:27017,db2:27017/shop?replicaSet=rs0. Kept in"
                    + " the server's encrypted secrets file; never shown again, never written to a log line, an alarm,"
                    + " an error or a message. When it is given, the host, port, user, password,"
                    + " authentication database and replica set fields below are not used. Its"
                    + " path names the database, unless Database below does. Whether a server's"
                    + " certificate is checked is decided by 'Don't check the server's"
                    + " certificate' below, not by options in the string (tlsInsecure, tlsCAFile"
                    + " and the like have no effect): put an authority in"
                    + " modcron.tls.extra-certificates instead. Not supported, and refused in"
                    + " words: compressors=snappy or zstd (zlib is fine), authMechanism=MONGODB-AWS"
                    + " or MONGODB-OIDC, streamType=netty, and a Unix socket as a host (a path such as"
                    + " %2Ftmp%2Fmongo.sock, or a name ending in .sock).")
        String connectionString,
    @Field(
            label = "Host",
            help =
                "The server's host name or IP address, for example db.example.com. No user, password or port."
                    + " With TLS, give the name the server's certificate names: a bare IP address is matched"
                    + " against the certificate by the name the Java runtime finds for that address.")
        String host,
    @Field(
            label = "Port",
            kind = FieldKind.NUMBER,
            defaultValue = "27017",
            help = "Usually 27017.")
        Integer port,
        String user,
    @Field(
            label = "Password",
            kind = FieldKind.SECRET,
            help = "The password to sign in with. Kept in the server's encrypted secrets file; never shown again, never written to a log line, an alarm, an error or a message.")
        String password,
    @Field(
            label = "Authentication database",
            defaultValue = "\"admin\"",
            help = "The database the user is defined in; usually admin.")
        String authDatabase,
    @Field(
            label = "Replica set",
            help =
                "The replica set's name, if the server is a member of one. Empty: the driver finds out."
                    + " MongoDB In needs a replica set (or a sharded cluster).")
        String replicaSet,
    @Field(
            label = "Database",
            help =
                "The database the nodes work in. Needed unless the connection string names one in its path.")
        String database,
    @Field(
            label = "Use TLS",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Connect with TLS. (With a connection string, mongodb+srv:// and tls=true switch it on.)"
                    + " Whenever TLS is used, the server's certificate is checked against the authorities"
                    + " this Modcron server trusts (Java's own, and those in"
                    + " modcron.tls.extra-certificates) and its name against the host, unless 'Don't check"
                    + " the server's certificate' is on. Without TLS, the sign-in and the data can be read"
                    + " on the way.")
        Boolean tls,
    @Field(
            label = "Don't check the server's certificate",
            kind = FieldKind.BOOLEAN,
            defaultValue = "false",
            help =
                "Off (the default): with TLS, the server's certificate must come from an authority this"
                    + " server trusts and name the host. On: it is not checked at all (any issuer,"
                    + " self-signed, expired, any name). Anyone on the network path could then read or"
                    + " change the traffic, the password included. Has an effect only with TLS. The draft"
                    + " check and the log of each node using this service say so.")
        Boolean skipTlsChecks,
    @Field(
            label = "Most connections",
            kind = FieldKind.NUMBER,
            defaultValue = "4",
            help =
                "The most connections the client keeps open to the server at once (1 to 100). Every"
                    + " MongoDB node using this service shares them: an operation waits up to 10 seconds"
                    + " for one to come free, then goes to the error output. A connection keeps the buffers"
                    + " it has grown to the replies it carried, while the client is open: about 70 KiB"
                    + " where documents are 5 KB, about 1 MiB for documents of 40 KB, and more for larger"
                    + " ones. The server counts 512 KiB for each connection.")
        Integer mostConnections,
    @Field(
            label = "Idle close (minutes)",
            kind = FieldKind.NUMBER,
            defaultValue = "10",
            help = "A connection unused for this long is closed (1 to 1440). The next operation opens a new one.")
        Integer idleCloseMinutes) {

  static final int DEFAULT_PORT = 27017;
  static final int DEFAULT_MOST_CONNECTIONS = 4;
  static final int DEFAULT_IDLE_CLOSE_MINUTES = 10;

  /** The settings this service describes, with its defaults filled in and checked. */
  Settings settings() throws NodeError {
    String cs = connectionString == null ? "" : connectionString.strip();
    String db = database == null ? "" : database.strip();
    String h = host == null ? "" : host.strip();
    int p = port == null ? DEFAULT_PORT : port;
    String u = user == null ? "" : user.strip();
    String auth = authDatabase == null || authDatabase.isBlank() ? "admin" : authDatabase.strip();
    String rs = replicaSet == null ? "" : replicaSet.strip();
    if (cs.isEmpty()) {
      if (h.isEmpty()) throw new NodeError("The MongoDB service has neither a Connection string nor a Host.");
      if (Settings.unixSocketName(h)) throw new NodeError(Settings.UNIX_SOCKET_WORDS);
      if (h.contains("/") || h.contains("@") || h.contains("?") || h.contains(","))
        throw new NodeError("The MongoDB service's Host is one host name or address only, such as db.example.com.");
      if (p < 1 || p > 65535) throw new NodeError("The MongoDB service's Port is 1 to 65535.");
    } else {
      // before the driver reads it: some of these it would reject in its own words, or fail at connect
      String unsupported = Settings.unsupportedOption(cs);
      if (unsupported != null) throw new NodeError(unsupported);
      String named = Settings.databaseOf(cs);
      if (named == null)
        throw new NodeError(
            "The MongoDB service's Connection string is not a MongoDB connection string (it starts mongodb:// or"
                + " mongodb+srv://, then hosts, and may end with /database?options).");
      if (db.isEmpty()) db = named;
    }
    if (db.isEmpty()) throw new NodeError("The MongoDB service has no Database (name it in the field, or in the connection string's path).");
    if (db.contains("/") || db.contains("\\") || db.contains(".") || db.contains(" ") || db.contains("\0") || db.contains("$"))
      throw new NodeError("The MongoDB service's Database is a name without spaces, dots, slashes or $.");
    int most = mostConnections == null ? DEFAULT_MOST_CONNECTIONS : mostConnections;
    if (most < 1 || most > 100) throw new NodeError("The MongoDB service's Most connections is 1 to 100.");
    int idle = idleCloseMinutes == null ? DEFAULT_IDLE_CLOSE_MINUTES : idleCloseMinutes;
    if (idle < 1 || idle > 1440) throw new NodeError("The MongoDB service's Idle close is 1 to 1440 minutes.");
    return new Settings(
        cs, h, p, u, password == null ? "" : password, auth, rs, db, Boolean.TRUE.equals(tls),
        Boolean.TRUE.equals(skipTlsChecks), most, idle);
  }

  /** The service a node names, with its settings. */
  static Settings of(NodeHost<?> host, String name) throws NodeError {
    if (name == null || name.isBlank()) throw new NodeError("Choose a MongoDB database service.");
    MongodbService s = host.service(name.strip(), MongodbService.class);
    if (s == null) throw new NodeError("The service " + name.strip() + " has no settings.");
    return s.settings();
  }

  /** The settings of the service a config names, read at deploy; null when missing, of another type or unusable. */
  static Settings of(ServiceView services, String name) {
    if (name == null || name.isBlank()) return null;
    MongodbService s = services.service(name.strip(), MongodbService.class);
    if (s == null) return null;
    try {
      return s.settings();
    } catch (NodeError e) {
      return null;
    }
  }
}
