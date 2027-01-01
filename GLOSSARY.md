# JDBCX

JDBCX extends JDBC with dynamic multi-language queries and federated access,
delivered as a JDBC driver and a standalone bridge server.

## Query language

**Query**:
The text submitted to JDBCX for execution: SQL optionally containing **Executable Blocks** and **Variables**.
_Avoid_: statement, request

**Dynamic Query**:
A **Query** containing at least one **Function Block**.
_Avoid_: template query, script query

**Static Query**:
A **Query** with no **Function Block**; it may still contain **Procedure Blocks**.
_Avoid_: plain SQL query

**Executable Block**:
A part of a **Query** that invokes an **Extension**; either a **Function Block** or a **Procedure Block**.
_Avoid_: macro, directive

**Function Block**:
An **Executable Block** whose result is substituted into the **Query** (written `{{ ... }}` by default).
_Avoid_: value block, call block

**Procedure Block**:
An **Executable Block** executed for its effect that produces no substituted output (written `{% ... %}` by default).
_Avoid_: statement block, void block

**Extension**:
A named capability invoked by an **Executable Block**, such as `db`, `script`, `shell`, or `bridge`; it may accept an ID, options, and a body.
_Avoid_: plugin, driver extension, query extension, executor

**Alias**:
An alternative name for an **Extension** (for example `sql` for `db`, or `cli` for `shell`).
_Avoid_: synonym, short name

**Variable**:
A named value referenced in a **Query** using the active **Variable Tag** syntax.
_Avoid_: placeholder, parameter

**Variable Tag**:
The delimiter family that delimits **Function Blocks**, **Procedure Blocks**, and **Variables** in a **Query**; one of BRACE, ANGLE_BRACKET, or SQUARE_BRACKET.
_Avoid_: syntax style, bracket mode

## Data sources

**Datasource**:
The connection settings (driver, URL, credentials, and options) used to open connections to a database.
_Avoid_: database (unless the database itself), data source, connection profile

**Named Datasource**:
A **Datasource** stored under the `db` configuration category and addressed by its ID, for example `db.mysql1`.
_Avoid_: named database, named connection, database entry

**Default Datasource**:
The **Datasource** a **Bridge Server** uses when a request does not name another datasource.
_Avoid_: default database

## Bridge

**Bridge Server**:
The standalone HTTP service that executes **Queries** against a **Default Datasource** or **Named Datasources** and returns results in the requested format and compression.
_Avoid_: bridge (bare), server (bare), proxy

**Bridge Extension**:
The `bridge` **Extension** through which the driver sends a **Query** to a **Bridge Server** and receives its result.
_Avoid_: bridge (bare), remote driver

**Bridge Table**:
A **Function Block** with the `table` keyword that substitutes a table-shaped result fetched through the **Bridge Server**, for example `{{ table.db.ch-play: ... }}`.
_Avoid_: table extension, remote table

**Bridge Values**:
A **Function Block** with the `values` keyword that substitutes rows fetched through the **Bridge Server** in JDBCX values format, for example `{{ values.db.duckdb-local: ... }}`.
_Avoid_: values extension, batch insert block

**Query Mode**:
How a **Bridge Server** handles a submitted **Query**: submit, redirect, async, direct, mutation, or batch.
_Avoid_: execution mode, request mode

**Direct Query**:
A **Query** handled in direct **Query Mode**: executed immediately and its result returned in the HTTP response.
_Avoid_: immediate query, synchronous query

**Tenant**:
An isolation scope for secrets and configuration variables; a request is bound to a **Tenant** by its token claim or tenant header, and that **Tenant**'s secrets resolve **Variables** in the request.
_Avoid_: account, organization
