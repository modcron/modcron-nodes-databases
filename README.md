# modcron-nodes-databases

Modcron plugins for databases, one plugin jar per database, in one repository. **Status: beta.** It has been tried against a real PostgreSQL 17 server (queries, types, preview, a wrong password, a restart), and its tests run against an embedded PostgreSQL 18, with and without TLS, and with Listen. **Not tried:** TLS or Listen against a real server of your own, and production databases. The words these plugins use are in [GLOSSARY.md](GLOSSARY.md).

| Plugin (id) | Module | Version | Status |
|---|---|---|---|
| `modcron-nodes-postgresql` | `postgresql/` | 0.1.1 | beta |
| `modcron-nodes-redis` | `redis/` | 0.1.0 | not released |
| `modcron-nodes-influxdb` | `influxdb/` | 0.1.0 (not yet released) | beta |
| `modcron-nodes-mongodb` | `mongodb/` | 0.1.0-SNAPSHOT | not released |
| `modcron-nodes-mysql` | `mysql/` | 0.1.0-SNAPSHOT | not released |
| `modcron-nodes-sqlserver` | `sqlserver/` | 0.1.0 | in review |

Each module is versioned on its own and released on its own. A release is tagged `<plugin id>/v<version>` (for example `modcron-nodes-postgresql/v0.1.0`) and carries that plugin's jar and its `.sha256`.

## PostgreSQL (`modcron-nodes-postgresql`)

- **PostgreSQL database** (service `postgresql`): host, port, database, user, password (kept in the server's encrypted secrets file),
  TLS (disable, prefer or require; the server's certificate is checked whenever TLS is used, unless the service
  says not to), and the pool: *Most connections* (4) and *Idle close* (10 minutes). Query nodes whose services have
  the same settings share one pool.
- **Sign-in:** password (scram or md5) and the server's own TLS. **SSPI sign-in** (Windows, `sspi` in `pg_hba.conf`) is not supported: a server that asks for it is refused in words ("The server asks for SSPI sign-in, which this plugin does not do: use password (scram) sign-in…"), not with a driver error.
- **PostgreSQL Query**: runs the node's own SQL with values from the message bound to `:name` parameters, and puts
  the rows, the first row or the row count on the message. The SQL is never filled in from the message. A result is
  whole or refused in words; a statement that may have reached the database is never sent again. Integers
  (smallint, integer, serial, bigint) and numeric are exact JSON numbers, also past 2^53 (cast to text in the SQL
  where a JavaScript reader would round them). In a test run only a plain SELECT runs, read-only and rolled back,
  on one connection of its own outside the pool, closed at once; the node type is not simulate-safe, so a test run
  is confirmed first.
- **PostgreSQL Listen**: `LISTEN` on a channel, a message for each `NOTIFY`, on a connection of its own that is
  made again when it is lost (notifications sent meanwhile are lost: PostgreSQL keeps none).

## MongoDB (`modcron-nodes-mongodb`)

- **MongoDB database** (service `mongodb`): either a *connection string* (`mongodb://` or `mongodb+srv://`, kept in the
  server's encrypted secrets file) or a host, port, user, password (secret), authentication database and replica set; the database the
  nodes work in; *Use TLS* (the server's certificate is checked whenever TLS is used, unless the service says not
  to); and the client's *Most connections* (4) and *Idle close* (10 minutes). Nodes whose services have the same
  settings share one client. A host given as a bare IP address is matched against the certificate by the name the
  Java runtime finds for that address, so give the host name the certificate names. The bundled driver has none of its
  optional parts, so these are **not supported** and a connection string that asks for them is refused in words, before
  the driver tries: `compressors=snappy` or `zstd` (`zlib` is fine), `authMechanism=MONGODB-AWS` and `MONGODB-OIDC`,
  `streamType=netty`, and a Unix socket as a host (a path such as `%2Ftmp%2Fmongo.sock`, or a name ending in `.sock`); nor is client-side encryption.
- With TLS, the server's certificate must carry the Host exactly as typed in the service: a name for a name, and for an IP address Host an IP address in the certificate (never the name the address resolves back to).
- **MongoDB**: one operation on a collection: *find* (filter, projection, sort, skip, limit), *insert one* or *many*,
  *update one* or *many*, *delete one* or *many*, or *aggregate* (a pipeline that only reads). The filter, update and
  pipeline are the node's own Extended JSON; values from the message go in only at `{"$param": "name"}`
  placeholders, so a message can give a value but never change what an operation does. A value that holds an
  operator (`$ne` …), a regular expression or code is refused in words. `$where`, `$function`, `$accumulator`,
  `$out` and `$merge` are refused, and an update or delete with an empty filter needs *Allow all documents*.
  Types are Extended JSON both ways (relaxed, or canonical when chosen). A find or aggregate returns at most *Limit*
  documents and is refused in words past about 4 MB, never cut. An operation that may have reached the server is
  never sent again (the driver's own retries are off), and a lost connection says in words whether it may have taken
  effect. In a simulation a find or aggregate runs read-only on a client of its own and shows its first 5 documents;
  a write shows what it would send and sends nothing.
- **MongoDB In**: a change stream on one collection, a message for each change (`operationType`, `ns`,
  `documentKey`, `fullDocument`, `updateDescription`, `clusterTime`). **It needs a replica set (a one-node replica
  set will do) or a sharded cluster**: a standalone server has no change streams, and the node says so in an alarm.
  Its place in the stream (the resume token) is saved in the plugin's data folder after each change the flow has
  taken, so a restart, an upgrade of the plugin or a lost connection goes on from there (a change may be sent twice
  if the server stops between sending and saving it). If the server no longer has that place, the node goes on from
  now and says so; the changes in between are missed.

**Beta: not tried against a real MongoDB server beyond the test mongod.** It bundles the official MongoDB Java driver (Apache-2.0), relocated under `com.modcron.mongodb.shaded`; see
[NOTICE](NOTICE). Its tests need a real `mongod`, which you supply: **mongod is licensed under the SSPL, so this build never downloads it.** Give the path of a MongoDB 7.0 or later `mongod` executable in the environment variable `MODCRON_TEST_MONGOD` (or `-Dmodcron.test.mongod=/path/to/mongod`); the tests start it on loopback (a one-node replica set, a standalone, one with sign-in, two with TLS) and stop it again. Without it the tests that need it are skipped, saying so, and the draft-check, settings and jar-contents tests still run: `MODCRON_TEST_MONGOD=/usr/bin/mongod mvn verify` in `mongodb/`. Set `MODCRON_TEST_REQUIRE_SERVERS=1` to have a missing mongod fail those tests, naming `MODCRON_TEST_MONGOD`, instead of skipping them.

The PostgreSQL plugin is built for Node API 0.5: it loads on a Modcron server with Node API 0.5 or a later 0.x; a server with an
older Node API (0.4) refuses it.

It bundles the PostgreSQL JDBC driver (pgjdbc) and HikariCP, relocated under `com.modcron.postgresql.shaded`; see
[NOTICE](NOTICE).

## Redis (`modcron-nodes-redis`)

- **Redis server** (service `redis`): host, port, user and password (Redis 6 access lists, or the older password
  alone; kept in the server's encrypted secrets file), database number, TLS (disable or require; the server's certificate is checked
  whenever TLS is used, unless the service says not to), and the pool: *Most connections* (4) and *Idle close*
  (10 minutes). Redis nodes whose services have the same settings share one pool.
- **Redis**: one operation: get, set (with an expiry, and only if the key is new or exists), delete, incr, hash get
  and set, list push and pop, publish, or a raw command with its arguments as a list. Keys, channels and values are
  filled in from the message (`user:{{payload.id}}`); a value the message does not have refuses the message, never a
  key with a hole in it. The operation and a raw command's name are the node's own and never come from a message.
  A reply is whole or refused in words: *Largest reply* (1 MB by default, 16 MB at most) is checked while the reply
  is read, so a larger one is never held in memory, and a list pop refuses an element over the limit before it
  removes it. A command that may have reached the server is never sent again. In a test run, get and hash get read
  for real on a connection of their own; everything else shows the command it would send.
- **Redis In**: subscribes to channels and patterns on a connection of its own, and sends a message
  `{channel, pattern, payload}` for each message published. It connects again after a lost connection, with an
  alarm meanwhile; Redis keeps nothing for a subscriber that is away, so messages published meanwhile are lost.

Its client of the Redis protocol (RESP2) is its own code, so the jar bundles no library. Why: the Java
clients we looked at allocate a reply's whole announced length before reading it, which cannot be bounded; this one
checks it against the limit first and counts as it reads. It is tried against Redis 6.2; a server that speaks the same protocol should work, but none other is tried. Redis
Cluster, Sentinel and RESP3 with client-side caching are not supported: the service names one server and speaks RESP2.
## SQL Server (`modcron-nodes-sqlserver`)

- **SQL Server database** (service `sqlserver`): host, port (1433), database, user, password (kept in the server's encrypted secrets
  file), TLS (require, the default, or disable; the server's certificate is checked whenever TLS is used, unless the
  service says not to), and the pool: *Most connections* (4) and *Idle close* (10 minutes). A named instance is
  reached by its port, not its name.
- **SQL Server Query**: runs the node's own SQL, as one batch in one transaction, with values from the message bound
  to `:name` parameters (a list becomes one value each, so `IN (:ids)` works), and puts the rows, the first row or
  the row count on the message. The SQL is never filled in from the message. A result is whole or refused in words
  (also a single huge text or binary value); a batch that may have reached the database is never sent again.
  Integers, `decimal`, `numeric` and `money` are exact JSON numbers; `datetimeoffset` keeps its own offset; the
  other date and time types are ISO 8601 without a zone. In a test run only a single plain SELECT (or WITH … SELECT, no second statement) runs (SQL Server has no
  read-only transaction, so it runs in a transaction that is rolled back, and a SELECT with `INTO`, `NEXT VALUE
  FOR`, `OPENROWSET` or the like, or anything else that is not a plain read, is shown and not run); the node
  type is not simulate-safe, so a test run is confirmed first. Use a login that can only read for the SELECTs a
  flow runs.
- TLS trust: the driver does its own TLS inside its protocol, so it is given the server's trust manager (the
  authorities Java trusts plus `modcron.tls.extra-certificates`) and checks the server's name against Host itself. A
  database with its own certificate needs that certificate added there, or *Don't check the server's certificate*.
- Not offered, and why: TLS *strict* (TDS 8.0) could not be tried against a server here. The only sign-in is SQL
  Server's own, with a user and password (a SQL login). **Windows (integrated) and Kerberos sign-in, NTLM, Microsoft
  Entra (Azure AD) sign-in, access tokens, client certificates, Azure Key Vault and Always Encrypted are not
  supported**: the driver needs optional libraries for them that this plugin does not carry, and the plugin never
  sets the driver's settings for them (a test checks that), so the driver never loads them. The service has no
  field for them; use a SQL login.

It bundles Microsoft's JDBC driver for SQL Server (mssql-jdbc, MIT) and HikariCP, relocated under
`com.modcron.sqlserver.shaded`; see [NOTICE](NOTICE).

## InfluxDB (`modcron-nodes-influxdb`)

InfluxDB 2 and 3 over their HTTP APIs, with no vendor library: the plugin's own HTTP client (the [plugin kit](https://github.com/modcron/modcron-plugin-kit)'s `KitHttp`, relocated into the jar) does the calls.

- **InfluxDB** (service `influxdb`): URL, API version (v2 or v3), API token (kept in the server's encrypted secrets file), organisation (v2), bucket (v2) or database (v3), and *Don't check the server's certificate* for a self-signed https server (off by default).
- **InfluxDB Write**: turns the points on a message (one object, or a list of objects) into line protocol: a measurement, the tags and fields you list from each point's keys (or every other key as a field), and a time from the point or InfluxDB's own clock. Written in batches of *Batch size* lines (5,000), at most 1 MB a request. Every point is checked and built before the first request, so a point that cannot be written exactly (a text where the field is a number) refuses the whole message with nothing written; at most *Most points* (100,000) and 8 MB of lines a message. A request that may have reached InfluxDB is not sent again, and a failed batch says which points were written before it and which were not. v2 writes to `/api/v2/write`, v3 to `/api/v3/write_lp` with `accept_partial=false`. If the server is stopped, or a deploy or a plugin update changes the node, in a wait between two requests of one message (InfluxDB's 429, or a connection that was not made), what happens depends on the points. **If every point has a time of its own,** the node writes them all again from the beginning, by its settings as they are then: a point overwrites itself, so that completes the message and changes nothing more. Only when the deploy changed the measurement, the tags, the *Time key* or the bucket, the first points are then in InfluxDB twice, once under each setting. **If InfluxDB gives the time to any of them,** the node writes nothing again when it starts again, as those points would be there twice, at two times: the message goes to the error output, which says how many points were written. If the stop falls in a request instead, the message goes to the error output in both cases and nothing is written again, but that error says only that the node was stopped: how much was written is in the node log, for points without a time. A node that crashes there and is set to try again does as after a stop. If the server is killed there, a message that the node keeps on disk (*Keep waiting messages on disk*) is handled again when the server starts: from the beginning if nothing was saved yet, else as after a stop. After a killed server or a crash more points may have been written than the error says, so look at the bucket or database first. Without *Keep waiting messages on disk* the message is lost when the server is killed. If the node's context is full, how much was written cannot be kept: the node log says so, and a stop, a deploy or a plugin update there writes all points again from the beginning.
- **InfluxDB Query**: runs the node's own query, Flux on a v2 service (`/api/v2/query`) or SQL on a v3 service (`/api/v3/query_sql`), and puts the rows, the first row or the row count on the message. The query is never filled in from the message: values go in as parameters (v3's `$name`; v2 as Flux variables named before the query). A result is whole or refused in words: more than *Most rows* (10,000), or an answer of more than 4 MB, goes to the error output. Flux rows are typed by the datatype InfluxDB gives each column. In a simulation a read runs and shows its first 5 rows; a Flux query is run only if every package it imports is on a read-only list (array, date, dict, json, math, regexp, strings, timezone, types, universe, schema, v1) and it never uses the name `to` (the writer, also when bound to another name) or `host:`; any other is not run, and says so.

**Tried against:** a real InfluxDB 2.7 server (`influxd`, started by the tests when you give its path: `INFLUXD=/path/to/influxd mvn verify`; there is no Maven-provided binary, so without it those tests are skipped, or, with `MODCRON_TEST_REQUIRE_SERVERS=1`, fail naming `INFLUXD`) and a stand-in of both APIs that the other tests run on. **Running the real-server test:** download InfluxDB 2's open-source server from <https://portal.influxdata.com/downloads/> (for Linux x86-64: `curl -LO https://dl.influxdata.com/influxdb/releases/influxdb2-2.7.10_linux_amd64.tar.gz && tar xzf influxdb2-2.7.10_linux_amd64.tar.gz`; the binary is `influxdb2-2.7.10/usr/bin/influxd`), then run `INFLUXD=$PWD/influxdb2-2.7.10/usr/bin/influxd mvn -pl influxdb verify`. The test starts `influxd` on loopback in a temporary folder, sets it up with a test token, and stops and removes it.

**Not tried:** a real InfluxDB 3, InfluxDB Cloud, and your own server. The v3 calls follow InfluxDB 3's documented API.

It is built for Node API 0.7. It bundles the plugin kit only (Apache-2.0, relocated to `com.modcron.nodes.influxdb.kit`); see [NOTICE](NOTICE).

## MySQL and MariaDB (`modcron-nodes-mysql`)

- **MySQL / MariaDB database** (service `mysql`): host, port (3306), database, user, password (kept in the server's encrypted secrets
  file), TLS (disable, prefer or require; the server's certificate is checked whenever TLS is used, unless the
  service says not to), and the pool: *Most connections* (4) and *Idle close* (10 minutes). One driver, MariaDB
  Connector/J, serves both servers. Sign-in is by password (`caching_sha2_password`, `mysql_native_password`, `sha256_password` over TLS, `client_ed25519`); a server that asks for another method (WebAuthn, LDAP SASL, Windows SSPI) is refused in words, naming the method, not with a driver error.
- **MySQL Query**: runs the node's own SQL with values from the message bound to `:name` parameters, prepared on the
  server so they travel apart from the SQL, and puts the rows, the first row or the row count on the message. The SQL
  is never filled in from the message. A result is whole or refused in words; a statement that may have reached the
  database is never sent again. Integers (also unsigned and bigint) and decimal are exact JSON numbers; `tinyint(1)`
  is a number; `json` is JSON; binary is base64 or an attachment; a `timestamp` has the offset of the server's time
  zone. When simulating, only a plain SELECT runs, read-only and rolled back.
- **No Listen node.** MySQL and MariaDB have no `LISTEN` or `NOTIFY`. To react to changes, use a Schedule and a
  Query on an updated-at column (`WHERE updated_at > :last_seen`).
- A transaction holds only what the engine can roll back: InnoDB tables, not MyISAM, and a statement that changes the
  schema commits what came before it.

**Contains MariaDB Connector/J (LGPL-2.1).** Unlike the PostgreSQL plugin, the driver is **not shaded**: MariaDB Connector/J is LGPL-2.1, so the plugin jar carries
it unmodified, as `lib/mariadb-java-client-<version>.jar`, where it can be replaced by another version of the same
library. HikariCP and SLF4J (Apache-2.0 and MIT) are relocated under `com.modcron.mysql.shaded`; see [NOTICE](NOTICE).
It is built for Node API 0.7.

## For each database module: no DriverManager

A plugin's JDBC driver must never be in `java.sql.DriverManager`: DriverManager cannot find drivers through a
plugin's class loader, and a driver registered there keeps that class loader alive as long as the server runs, so an
upgraded or removed plugin is never freed. The PostgreSQL module shows the pattern (`PgDataSource`):

- a `DataSource` of the plugin's own, holding one driver instance and calling `driver.connect(url, properties)`;
  the pool is given this `DataSource` (never a JDBC URL or a driver class name, which make HikariCP's own
  `DriverDataSource` go through DriverManager), and the driver's own data sources are not used if they call
  DriverManager (pgjdbc's do);
- `deregister` as soon as the driver class has loaded, since most drivers register themselves in a static block;
- the driver's `META-INF/services/java.sql.Driver` left out of the shaded jar, so DriverManager's scan cannot find it;
- an integration test on the built jar that replaces the plugin on a running engine and checks that DriverManager
  holds no driver of the plugin and the old class loader is collected (`ShadedJarIT`).

For the next database modules: a test run's host offers no connection leases (`host.connections()`), so a preview
that reads the database uses a short-lived connection of its own, never the pool; `SimulateInEngineTest` runs it
through the engine's own simulator (`NodeTester`), not only the test harness. And a column's type is read by its
PostgreSQL name: the driver names an integer column with a sequence default `serial`, also through `id::int`.

## Testing the SQL Server module

Microsoft SQL Server is proprietary software and a **test tool only**: this project does not ship, fetch or start it (the
build and the tests never download or pull anything), so the module's tests that need a
real server run only when one is named: set `MODCRON_TEST_SQLSERVER_URL` to `sqlserver://user:password@host:port`
(percent-encode the user and password if they need it), for a server where that user may create and drop
databases and logins: SQL Server 2022 Developer edition (free for development and testing) in Microsoft's
container is the one these tests were written against. Each test class makes a database of its own and drops it.
To start and stop a server for a test run, on a port of its own bound to loopback so it cannot clash with anything
else on a shared machine (the sign-in password is yours to choose; the server wants about 2 GB, so stop it when the
tests are done):

    docker run -d --name mssql-test -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e 'MSSQL_SA_PASSWORD=<a strong password>' \
      -p 127.0.0.1:14330:1433 mcr.microsoft.com/mssql/server:2022-latest
    MODCRON_TEST_SQLSERVER_URL='sqlserver://sa:<the password>@127.0.0.1:14330' mvn -pl sqlserver verify
    docker rm -f mssql-test

Without a container, the Linux package's `sqlservr` can be run as an ordinary user the same way (`MSSQL_TCP_PORT=14330`
and `ipaddress = 127.0.0.1` under `[network]` in its `mssql.conf`). With `MODCRON_TEST_REQUIRE_SERVERS=1` set, a missing variable fails the tests instead, naming it. Without the variable those tests are skipped, saying so; the draft-check, SQL-reading and jar-content tests run
anyway. Two more variables are optional: `MODCRON_TEST_SQLSERVER_TRUST_DIR`, a folder with `trust.p12` (password
`changeit`) holding the certificate of a server that has one for the name `localhost` (it enables the test that a
certificate that is trusted and names the host is taken, and one for another name is not):

    keytool -genkeypair -alias sql -keyalg RSA -keysize 2048 -validity 30 -dname CN=localhost -ext SAN=dns:localhost \
      -storetype PKCS12 -keystore server.p12 -storepass changeit
    keytool -exportcert -alias sql -keystore server.p12 -storepass changeit -rfc -file server.crt
    keytool -importcert -noprompt -alias sql -file server.crt -storetype PKCS12 -keystore trust.p12 -storepass changeit
    openssl pkcs12 -in server.p12 -nodes -nocerts -passin pass:changeit | openssl pkcs8 -topk8 -nocrypt -out server.key

and give `server.crt` and `server.key` to the server (`network.tlscert` and `network.tlskey` in `mssql.conf`).

## Build

Needs Java 26 or newer and Maven. It compiles against the [Modcron Node API](https://github.com/modcron/modcron-node-api) (`com.modcron:modcron-node-api`; its [releases page](https://github.com/modcron/modcron-node-api/releases) has the jar and the `mvn install:install-file` command in its README). Its tests run on Modcron's engine and test harness, which are not public yet, so the full `mvn verify` cannot be run from outside yet.

`mvn -pl redis verify` runs the Redis tests against a real Redis 6.2 that they start on this machine, on loopback, and stop
again, with and without TLS: the server binary comes as a Maven dependency (`com.github.codemonstur:embedded-redis`,
Linux x86-64).

`mvn verify` for PostgreSQL runs the tests against a real PostgreSQL that they start on this machine, on loopback, and stop again:
the binaries come as a Maven dependency (`io.zonky.test:embedded-postgres`, Linux x86-64). Nothing else is needed,
and nothing is reached beyond this machine.

The MySQL module's tests run every test against a **real MariaDB and a real MySQL**, each started on loopback and
stopped again (Linux x86-64). **The database servers are test tools you supply, never fetched by this build or its
tests, and no Maven dependency brings one** (they are GPL-licensed software of their own, not part of this plugin):
unpack a generic Linux MariaDB server and a generic Linux MySQL server somewhere, and set `MODCRON_MARIADB_HOME` (a
folder holding `bin/mariadbd` and `scripts/mariadb-install-db`) and `MODCRON_MYSQL_HOME` (holding `bin/mysqld`), or
`-Dmodcron.mariadb.home` and `-Dmodcron.mysql.home`. Without one, the runs against that server are **skipped, and say
so**; with `MODCRON_TEST_REQUIRE_SERVERS=1` set, a missing server **fails** them instead, naming the variable. Both servers need the system library libaio (Debian: `libaio1t64`); a copy in `<cache>/lib`
(`MODCRON_TEST_CACHE`, default `~/.cache/modcron-test`) is used if the system has none. A server that is supplied but
cannot be started fails its tests, in words.

## Licence

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). Copyright 2026 Luumo Factory Limited.
