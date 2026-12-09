# Glossary

The words of the Modcron database plugins. The Modcron core's own glossary (node, flow, service, alarm, working
memory, test run …) applies too; these are the words these plugins add.

**Batch** — The SQL of a SQL Server Query node, sent to the server whole: it may hold several statements and `DECLARE`s that stay in force to its end. It runs in one transaction (Transaction `per-message`) or in none; a batch that may have reached the server is never sent again.
_Avoid_: script

**Channel** — The name PostgreSQL Listen listens on and `NOTIFY` sends to. Taken exactly as given (it is quoted):
PostgreSQL lower-cases a name the sender does not quote.

**Connection** — One open connection to the database (PostgreSQL calls it a session). A Query node's connections come from the pool of its service;
a Listen node keeps one of its own, outside the pool.
_Avoid_: link (in the code, a node's hold on a pool, not a connection)

**Most connections** — A service's setting: the most connections its pool keeps open at once. What the pool declares
to the server's connections share is this many connections.

**Notification** — One `NOTIFY` (or `pg_notify`) PostgreSQL delivers to a listener: a channel, a payload text and
the sending process's id. PostgreSQL keeps none for a listener that is not connected.

**Parameter** — A value bound to `:name` in a Query node's SQL, from a path in the message or a fixed value. Sent
to the database apart from the SQL, as text of no stated type. The SQL itself never comes from the message.
_Avoid_: placeholder, variable, template

**Pool** — The connections shared by every Query node whose service has the same settings: one HikariCP pool per
distinct setting, made when the first such node starts and closed when the last one stops. Connects lazily.

**Result** — What a Query node puts on the message: `rows` (a list of objects), `first-row`, `row-count` or
`nothing`. Whole or refused in words, never cut: past Most rows or past about 4 MiB (as the server counts messages)
the message goes to the error output and the statement's changes are rolled back.

**Statement** — One SQL command. A Query node's SQL is one statement (Transaction `per-message`) or several
separated by `;` run in one transaction, all or nothing (`several-statements`). A statement that may have reached
the database is never sent again.

**Time limit** — How long one statement may run, as PostgreSQL's `statement_timeout`: past it the database
cancels it.

## Redis

**Channel** (Redis) — A name that Redis publishes messages to and Redis In subscribes to. A *pattern* is a glob of
channel names (`orders.*`). Redis keeps no message for a subscriber that is not connected.

**Largest reply** — The Redis node's limit on what the server's reply may come to, as the protocol counts it (the
bytes of each value plus a small overhead for each). A larger reply is not read past the limit and goes to the
error output in words, never cut short; its connection is closed. Redis In's *Largest message* is the same limit for
one published message, which is skipped with a log line instead.
_Avoid_: size limit, max length

**Operation** — What the Redis node does: get, set, delete, incr, hash-get, hash-set, list-push, list-pop, publish,
or command. It is the node's own and never comes from a message.

**Raw command** — The Redis node's `command` operation: a command name written in the node, and its arguments as a
list, filled in from the message. A command that changes what a shared connection is (SUBSCRIBE, MULTI, SELECT …) is
refused.
_Avoid_: custom command, script

**Value** (Redis) — The text stored at a key or sent to a channel: text as it is, anything else as its JSON text.
Read back as text, JSON or base64 (*Read as*).

## InfluxDB

**Batch** — The lines InfluxDB Write sends in one request: at most *Batch size* lines and 1 MiB (a line alone may be more).
A message's points are written as one batch after another; a request that may have arrived is never sent again.

**Bucket** — Where a v2 server keeps points. A v3 server calls it a *database*: the service's *Bucket or database* holds either.

**Field** — A measured value of a point (a temperature, a load), not indexed by InfluxDB. Written as float, integer,
string or boolean; a number is float unless the field's type says integer.
_Avoid_: column (Flux and SQL rows call it that when read)

**Line** — One point in InfluxDB's line protocol: `measurement,tag=value field=1 time`.

**Measurement** — The name a point is written under (such as `temperature`): the table of a v3 server.

**Point** — One measurement at one time: a measurement, its tags, its fields and a time. A Write node's message holds
one point (an object) or a list of them.
_Avoid_: record, row (a Query node's results are rows)

**Precision** — The unit of the times a Write node writes, s, ms, us or ns, told to InfluxDB with each request.

**Row** — One result of an InfluxDB Query: an object by column name. A Flux row is typed by its column's datatype; an
empty cell is null.

**Tag** — A text of a point that identifies its series (a sensor, a room), indexed by InfluxDB. Never empty: a missing
or empty value leaves the tag out.

## MongoDB

**Change** — One event of a change stream: an insert, update, replace or delete of a document in the watched collection. MongoDB In sends a message for each.
_Avoid_: notification, event (PostgreSQL's NOTIFY is a Notification)

**Change stream** — MongoDB's feed of the changes of a collection. It exists only on a replica set or a sharded cluster. MongoDB In keeps one open on a client of its own.

**Client** — The driver's connection to a MongoDB deployment, with its pool of connections and its monitor threads. All MongoDB nodes whose services have the same settings share one client; MongoDB In keeps one of its own.
_Avoid_: pool (PostgreSQL's word for what a client holds)

**Collection** — A named set of documents in the service's database, the thing a MongoDB node or MongoDB In works on.

**Document** — One JSON-like record of a collection, with types (ObjectId, date, long, decimal …) written as Extended JSON in a message.
_Avoid_: row, record

**Extended JSON** — MongoDB's JSON with types: `{"$oid": …}`, `{"$date": …}`, `{"$numberLong": …}`, `{"$numberDecimal": …}`. Relaxed (the default) writes numbers plainly; canonical types every number. Read in both forms.

**Limit** — A MongoDB node's setting: the most documents a find or aggregate returns. Past it the result stops, by design; past about 4 MiB the message is refused, never cut.

**Parameter** — A value bound at a `{"$param": "name"}` placeholder in a MongoDB node's JSON, from a path in the message or a fixed value. It is only ever a value: one holding an operator, a regular expression or code is refused.
_Avoid_: placeholder (the `{"$param"}` object is the placeholder; the row is the Parameter), variable, template

**Place** — Where a MongoDB In node has got to in its change stream: the stream's resume token, kept in the plugin's data folder after each change the flow has taken.
_Avoid_: position, offset, cursor

**Replica set** — A set of MongoDB servers that keep the same data. A one-node replica set is enough for a change stream.

## MySQL and MariaDB

**MySQL / MariaDB** — One plugin and one service type (`mysql`) for both servers, which speak the same protocol and
are reached by the same driver. The node and the service say "MySQL" for short.

**List** — A parameter whose value is a list of plain values, written as one `?` for each value where it stands alone
inside `IN (:name)`. Anywhere else a list or an object is sent as its JSON text (for a `json` column).
_Avoid_: array (MySQL has none)

**Time zone** — The server's own time zone setting (`modcron.time-zone`), which the session of a Query node is put in:
by name when the database has its time zone tables loaded, otherwise as the offset the zone has now. A `timestamp` is
shown with that offset; a `datetime` has none.

**No listen** — MySQL has no `LISTEN` or `NOTIFY`, so this family has no MySQL Listen node. To react to changes, use a
Schedule and a Query on an updated-at column.
