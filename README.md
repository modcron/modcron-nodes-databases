# modcron-nodes-databases

Modcron plugins for databases, one plugin jar per database, in one repository. **Status: beta.** It has been tried against a real PostgreSQL 17 server (queries, types, preview, a wrong password, a restart), and its tests run against an embedded PostgreSQL 18, with and without TLS, and with Listen. **Not tried:** TLS or Listen against a real server of your own, and production databases. The words these plugins use are in [GLOSSARY.md](GLOSSARY.md).

| Plugin (id) | Module | Version | Status |
|---|---|---|---|
| `modcron-nodes-postgresql` | `postgresql/` | 0.1.1 | beta |

Each module is versioned on its own and released on its own. A release is tagged `<plugin id>/v<version>` (for example `modcron-nodes-postgresql/v0.1.0`) and carries that plugin's jar and its `.sha256`.

## PostgreSQL (`modcron-nodes-postgresql`)

- **PostgreSQL database** (service `postgresql`): host, port, database, user, password (kept in the secrets store),
  TLS (disable, prefer or require; the server's certificate is checked whenever TLS is used, unless the service
  says not to), and the pool: *Most connections* (4) and *Idle close* (10 minutes). Query nodes whose services have
  the same settings share one pool.
- **PostgreSQL Query**: runs the node's own SQL with values from the message bound to `:name` parameters, and puts
  the rows, the first row or the row count on the message. The SQL is never filled in from the message. A result is
  whole or refused in words; a statement that may have reached the database is never sent again. Integers
  (smallint, integer, serial, bigint) and numeric are exact JSON numbers, also past 2^53 (cast to text in the SQL
  where a JavaScript reader would round them). In a test run only a plain SELECT runs, read-only and rolled back,
  on one connection of its own outside the pool, closed at once; the node type is not simulate-safe, so a test run
  is confirmed first.
- **PostgreSQL Listen**: `LISTEN` on a channel, a message for each `NOTIFY`, on a connection of its own that is
  made again when it is lost (notifications sent meanwhile are lost: PostgreSQL keeps none).

It is built for Node API 0.5: it loads on a Modcron server with Node API 0.5 or a later 0.x; a server with an
older Node API (0.4) refuses it.

It bundles the PostgreSQL JDBC driver (pgjdbc) and HikariCP, relocated under `com.modcron.postgresql.shaded`; see
[NOTICE](NOTICE).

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

## Build

Needs Java 26 or newer and Maven. It compiles against the [Modcron Node API](https://github.com/modcron/modcron-node-api) (`com.modcron:modcron-node-api`; its [releases page](https://github.com/modcron/modcron-node-api/releases) has the jar and the `mvn install:install-file` command in its README). Its tests run on Modcron's engine and test harness, which are not public yet, so the full `mvn verify` cannot be run from outside yet.

`mvn verify` runs the tests against a real PostgreSQL that they start on this machine, on loopback, and stop again:
the binaries come as a Maven dependency (`io.zonky.test:embedded-postgres`, Linux x86-64). Nothing else is needed,
and nothing is reached beyond this machine.

## Licence

Apache License 2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE). Copyright 2026 Luumo Factory Limited.
