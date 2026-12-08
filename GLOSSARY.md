# Glossary

The words of the Modcron database plugins. The Modcron core's own glossary (node, flow, service, alarm, working
memory, test run …) applies too; these are the words these plugins add.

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
