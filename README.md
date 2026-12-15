# persistent4s

A purely functional event sourcing library for Scala, built on [Typelevel](https://typelevel.org/) libraries (cats-effect, fs2, skunk).

> **Early stage project** — persistent4s is in active prototyping. APIs will change, modules may be added or removed, and nothing is stable yet. Feedback and ideas are welcome via [issues](https://github.com/antoniojimeneznieto/persistent4s/issues).

## Overview

persistent4s is **aggregateless**: commands and projections fold the events they actually need, declaring the scopes
they touch instead of loading an aggregate root.

- **Typed scopes** — declare durable history and concurrency boundaries once, including multi-scope and multi-key commands.
- **Command handling** — fold the state a command needs, return typed rejections, and append under an optimistic-concurrency check.
- **Evolvable events** — stable event IDs, payload versions, aliases, and Circe JSON upcasters.
- **Bounded replay** — versioned command snapshots backed by PostgreSQL, with event history remaining the source of truth.
- **Projections** — exactly-once handlers, per-key parallel folding, and leader election so a horizontally scaled service keeps one writer per checkpoint.
- **Atomic read models** — PostgreSQL repositories can commit projection state and its checkpoint in one transaction.
- **Read-your-writes** — optionally wait for a projection to catch up before a command returns.
- **Transactional outbox** — events and outgoing messages enqueued in the same transaction that appends, then relayed to Kafka.
- **Sagas** — orchestration across services: requests leave through the outbox, replies arrive as messages, and no event of one service ever enters another's log.

## Modules

| Module | Artifact | Description |
|---|---|---|
| core | `persistent4s-core` | Pure abstractions — `EventStore[F]`, command handling, projections, domain types |
| postgres | `persistent4s-postgres` | PostgreSQL implementation via [Skunk](https://github.com/tpolecat/skunk) — requires PostgreSQL 13 or newer |
| circe | `persistent4s-circe` | JSON serialization via [Circe](https://github.com/circe/circe) |
| kafka | `persistent4s-kafka` | Event and message relaying via [fs2-kafka](https://github.com/fd4s/fs2-kafka) |
| monitoring | `persistent4s-monitoring` | Developer-facing HTTP page for projection checkpoints — pause, resume, reindex |

## Getting started

```scala
libraryDependencies ++= Seq(
  "io.github.persistent4s" %% "persistent4s-core"       % "<version>",
  "io.github.persistent4s" %% "persistent4s-postgres"   % "<version>",
  "io.github.persistent4s" %% "persistent4s-circe"      % "<version>",
  "io.github.persistent4s" %% "persistent4s-kafka"      % "<version>",
  "io.github.persistent4s" %% "persistent4s-monitoring" % "<version>",
)
```

Runnable examples live in `modules/examples`, each with its own `docker-compose.yml` and README.

## PostgreSQL module and domains

A service builds one `PostgresModule`, then one `PostgresDomain` per event type it stores:

```scala
for
  database <- PostgresModule.make[IO](enableMessageOutbox = true)
  library  <- database.domain(LibraryEvent.eventCodec)
  billing  <- database.domain(BillingEvent.eventCodec, outbox = true)
yield ...
```

The module owns what every domain shares: the connection pool (`sessions`), the tables, projection checkpoints,
command snapshots, leader election, the message outbox, the saga repository and `sendNotification`. Each domain has
its own `eventStore`, `transactionalStore`, `commandRuntime`, projection runtimes and `startSync`.

### Schema of the persistent4s tables

By default the module creates its tables (`events`, `event_tags`, `event_outbox`, `message_outbox`,
`projection_checkpoints`, `command_snapshots`, `leader_leases`, `saga_instances`) in PostgreSQL's `public` schema.
Set `schema` to keep them apart from the application's own tables:

```hocon
persistent4s.postgres {
  host = "localhost"
  user = "app"
  password = "secret"
  database = "app"
  schema = "persistent4s"
}
```

The module creates the schema at startup when it is missing, and every statement it runs names its tables with that
schema, so the connection's `search_path` does not matter. Application tables stay where the application puts them;
queries joining both remain plain SQL, e.g. `JOIN persistent4s.events e ON ...`. SQL outside persistent4s that reads
these tables, such as CDC triggers, must name the schema too.

Changing `schema` on a database that already has an event store does not move it. On the first start in the new schema
the module checks the other schemas, and if one already holds persistent4s events it fails with
`PostgresModuleError.EventsInOtherSchema` instead of starting with an empty store. Move the tables first, e.g.
`ALTER TABLE public.events SET SCHEMA persistent4s` for each persistent4s table (indexes and sequences follow), or keep
`schema` pointing at where the events are. An empty event store elsewhere does not block the start, but two services
sharing one database must not each keep events in their own schema.

`module.sessions` is a `PostgresSessions[F]`: the pool (`sessions.pool`, `sessions.use(...)`) together with that
schema. Repositories, stores and outboxes take it instead of a bare pool, so they always address the module's tables.

All projections and outbox relays of a module receive PostgreSQL notifications through one listening session, opened
on first use. If that session fails, the module reconnects with exponential backoff (500 ms, doubling up to 5 s) and,
once reconnected, wakes every projection so it re-reads what it may have missed. Nothing is woken while the database is
unreachable, since a projection whose read fails pauses until it is resumed.

`domain.mapEventStore(f)` wraps a domain's event store, for instance to add headers to every append; its command
runtime, projection runtimes and `startSync` then use the wrapped store. `module.mapCheckpoint(f)` wraps the
projection checkpoint store of every domain built from the returned module, for instance to stop the service when a
projection pauses with an error.

Projection names must be unique across the domains of a module, because checkpoints and leader election leases are
keyed by name: starting a projection whose name is already running fails with `DuplicateProjectionNames`. Only one
domain per module may enable the event outbox, since its relay decodes every queued event with that domain's codec.

## Optimistic concurrency

A command must select at least one tag. Include every history that can change its decision. Each event must carry
the tags of the histories it changes, including usage tags that the command itself may never read. A projection or
an ordinary read can still select all events with `EventFilter()`.

Command handlers record the last position seen **for each selected tag** during replay. An empty history starts
at zero. An event matching multiple tags advances all of them and passes through the reducer once. A late commit
can change one tag while leaving the maximum position of the union unchanged.

PostgreSQL locks the union of selected and emitted tags in a consistent order before assigning positions.
After acquiring the locks, it checks all selected tags with the same event type constraints as replay. A mismatch
raises `IndexConflictException` and the handler retries from a fresh read. Unchecked appends lock their emitted
tags too, including broker imports. They skip revision validation.

### Upgrading from 0.4.0-RC16

- Recompile stores and decorators. Replace `append(filter, index, events)` with `append(check, events)` and
  `appendWithMessages(filter, index, messages, events)` with `appendWithMessages(check, messages, events)`.
  Forward `isCurrent(check)` through every decorator. Command handlers with nonempty scopes need no changes.
- For manual appends, fold `ConsistencyCheck.empty(filter)` alongside the decision state, calling
  `check.observe(envelope.metadata)` for every matching event. Preserve tags that have no events.
  `currentRevision(filter)` returns a single position for read operations and cannot validate a multi-tag decision.
- Stop all old writers, including importers, before switching versions. Every writer must use the same locking
  protocol. Keep history immutable. The PostgreSQL module checks at startup that the event column owns an
  increasing, noncycling sequence with `CACHE 1`. It leaves the sequence configuration unchanged.
  Verify that `event_tags` contains exactly the tags in each event's metadata before upgrading an existing store.
- Startup adds the nullable `scope_revisions JSONB` column to `command_snapshots`. If a separate role owns migrations,
  apply `ALTER TABLE persistent4s.command_snapshots ADD COLUMN IF NOT EXISTS scope_revisions JSONB` in the configured
  schema. Existing cached snapshots are discarded on use. New snapshots are validated under the tag locks before
  saving. Events, projection checkpoints and CDC offsets stay in place.

## Event definitions

Events only need their fields and JSON codecs:

```scala
import io.circe.{Decoder, Encoder}
import persistent4s.Event
import persistent4s.circe.CirceEventCodec

sealed trait PatientEvent extends Event

final case class PatientCreated(number: Int, name: String)
    extends PatientEvent derives Encoder, Decoder

val eventCodec = CirceEventCodec.derived[PatientEvent]
```

The default event name is `PatientCreated`, with version `1`. An explicit `EventSchema`
still takes precedence when you need a fixed name, aliases, versions, or shared scope definitions.
Renaming an event class changes its default stored name; use an explicit schema to keep the old name.

For events without declared scopes, command handlers select their history with `scope(...)`
and accept those events with `on[PatientCreated].allEvents`. Projections provide the key directly,
for example `on[PatientCreated](_.number).create(...)`. Scope keys are never guessed from fields.

### Partial updates

Use `PatchCodec` for update events with fields of type `Option[Option[A]]`:

```scala
import persistent4s.circe.PatchCodec

final case class PatientUpdated(
  number: Int,
  name: Option[Option[String]] = None,
) extends PatientEvent derives PatchCodec
```

`PatchCodec` supplies both Circe `Encoder` and `Decoder`. It uses the case class's field names.

| Scala value | JSON field | Meaning |
| --- | --- | --- |
| `None` | omitted | Keep the current value |
| `Some(None)` | `"name": null` | Clear the value |
| `Some(Some("Alice"))` | `"name": "Alice"` | Set the value |

Ordinary `Option[A]` fields keep Circe's usual behavior. Commands decide which fields may be
cleared and omit supplied values that already match the current state. Event handlers apply only
the supplied fields. `CirceEventCodec.derived` uses patch codecs like any other event codecs,
including custom schemas, aliases, and older-version readers.

## Releases

The GitHub release workflow publishes `persistent4s` to Maven Central.
Applications use a published version through sbt; no private repository or local
publication is required. Library changes must be released before applications
can depend on them.

## Waiting for a projection

Call `runSync` directly on a command handler when its response needs the updated read model:

```scala
AddBook.Handler.runSync[IO](command)
```

It returns the same `Either[AddBook.Error, List[EventEnvelope[LibraryEvent]]]` as `run`, after the selected projection
has saved the command's events. Typed rejections stay `Left` and command errors remain unchanged. A projection that
fails on one of the events raises `ProjectionEventFailed`, with the projection's error as its cause; a projection that
does not catch up in time raises `ProjectionCatchUpTimeout`. A paused projection answers at once with
`ProjectionPaused`, naming the first line of the error that paused it, instead of letting the command wait for its
timeout; it processes those events once it is resumed. In every case the events are already saved.

Configure the shared runtime once at startup and pass it as a given to the service:

```scala
val service = for
  database <- PostgresModule.make[IO]()
  library  <- database.domain(LibraryEvent.eventCodec)
  books     = BookRepository.make(database.sessions)
  commands <- library.startSync(BookProjection(books), timeout = 5.seconds)
yield BookServiceImpl(books)(using commands)

class BookServiceImpl(repository: BookRepository)(using SyncCommandRuntime[IO, LibraryEvent]):
  def add(command: AddBook) = AddBook.Handler.runSync[IO](command)
```

`startSync` starts and stops that projection with the resource. Use `timeoutError = ...` to customize only the
projection wait timeout. Saved events are kept when waiting fails. Commands that emit nothing return immediately;
read the repository if their response still needs the current state.

Notifications stay within one application instance, so run a single instance for this setup. If projections are
already started together, use `SyncCommandRuntime.fromTopic(...)` with the topic passed to the selected projection.
The library example keeps this shared startup so its server can monitor all projection workers.

## Derived PostgreSQL projection repositories

Projection states can use generated Skunk persistence without database annotations or handwritten CRUD:

```scala
final case class BookState(
  bookId: UUID,
  title: String,
  availableCopies: Int,
)

object BookRepository:
  val table =
    PostgresTable
      .derived[BookState]("books")
      .key(_.bookId)

final class BookRepository(sessions: PostgresSessions[IO])
    extends DerivedPostgresRepository[IO, UUID, BookState](sessions, BookRepository.table):

  def findWithCopies(copies: Int): IO[List[BookState]] =
    filterBy(_.availableCopies).is(copies).run

  def findByIds(ids: List[UUID]): IO[List[BookState]] =
    filterBy(_.bookId).in(ids).run
```

`PostgresTable.derived` preserves case-class field order, maps field names to `snake_case`, and generates batched
`find`, `findMany`, `all`, full-row upsert, and delete operations. Table identity and keys remain explicit because they
are part of the durable database contract. Composite keys select a tuple of state fields:

```scala
PostgresTable
  .derived[BorrowingState]("borrowings")
  .key(state => (state.bookId, state.memberId))

// Option fields expose null-aware filtering.
borrowingRepository.filterBy(_.returnedAt).isNull.run
```

Use an explicit flattened row for nested products stored in existing columns:

```scala
final case class Address(city: Option[String], state: Option[String])
final case class Person(id: Long, address: Option[Address], language: String)

given PostgresRow[Person] = PostgresRow.flattened[Person](
  path => path.replace(".", "").toLowerCase(java.util.Locale.ROOT),
  PostgresRow.columnCodec[Person](_.language)(skunk.codec.all.varchar(10)),
  PostgresRow.columnCodec[Person](_.address.flatMap(_.state))(skunk.codec.all.varchar(5).opt),
)
val people = PostgresTable.derived[Person]("people").key(_.id)
```

The naming function receives paths such as `address.city`; this example preserves legacy `addresscity` names.
Optional products decode as `None` when every column is null. A supplied `PostgresField` takes precedence and keeps
its value in one column. Typed overrides handle differences such as `varchar` and `text` without changing the model.
Nested selectors also work in filters and ordering; use `Option.map` or `flatMap` for optional products.
Composite keys can select required fields inside nested products.

Filters are immutable query builders, so conditions can be composed before executing them once:

```scala
repository.filterBy(_.author).in(authors).and(_.availableCopies).is(Some(copies)).run
```

Optional filter inputs make frontend parameters straightforward: `None` omits that condition, while `Some(value)` or
`Some(values)` adds it. Passing an empty collection directly to `in` matches no rows. If every optional condition is
omitted, `run` loads all rows unless a limit is supplied.

Ranges, counts, and related-table conditions also run in SQL:

```scala
val borrowed = borrowingRepository.filterBy(_.memberId).is(memberId)
  .and(_.returnedAt).isNull.select(_.bookId)
val matching = repository.filterBy(_.availableCopies).between(1, 5).and(_.bookId).in(borrowed)

matching.count                         // Total matching books
matching.countBy(_.availableCopies)     // Counts grouped by available copies
matching.orderBy(_.bookId).withLimit(50, maxLimit = 200).withOffset(100).run
```

`between` includes both bounds. `select` builds a SQL subquery; it does not load identifiers into memory.
Its conditions apply to the same related row, and repeated child matches do not duplicate parents.
`count` and `countBy` ignore ordering and pagination while still rejecting invalid pagination arguments.

Apply ordering and pagination before `run` so PostgreSQL does the work:

```scala
repository.query.orderBy(_.bookId).withLimit(100).withOffset(200).run

repository.filterBy(_.author).is(author)
  .orderBy(_.bookId)
  .withLimit(50, maxLimit = 300)
  .withOffset(200)
  .run
```

`query` starts without filters. `orderBy` sorts ascending; `orderByDescending` sorts descending. Repeated ordering
calls add tie breakers. Include a unique field for stable pages. `withLimit` caps the requested count at 200 by default;
`withLimit(5000, maxLimit = 300)` returns at most 300 rows. `withOffset` skips rows in SQL. Negative counts and offsets
fail with `PaginationError.NegativeLimit` and `PaginationError.NegativeOffset` when `run` executes, before opening a
database connection. Both extend `IllegalArgumentException`. A negative maximum is a configuration error and fails
with `IllegalArgumentException`. A zero limit or maximum returns no rows. `limit` and `offset` remain aliases.

For deep pages, `filterBy(_.bookId).greaterThan(lastBookId)` can continue from an indexed unique value instead of
counting skipped rows. A missing optional `greaterThan` input omits that condition, which selects the first page.

Ordered or paged `IN` filters use one SQL statement, so the order and limit apply to the complete result. Plans exceeding
the PostgreSQL parameter limit are rejected. Unordered, unbounded `IN` filters retain batched execution. Calling `run`
without `withLimit` still loads all matches; sorting or taking rows from its returned list happens in application memory.

Custom SQL can use the same pagination checks with `PostgresQuery.paginated`:

```scala
PostgresQuery.paginated[IO, List[UUID]] { (limit, offset) =>
  pool.use(_.execute(
    sql"SELECT book_id FROM books ORDER BY book_id LIMIT $int4 OFFSET $int8".query(uuid)
  )((limit, offset)))
}.withLimit(100, maxLimit = 200).withOffset(20).run
```

Bind the supplied limit and offset in SQL and acquire connections inside the callback. Invalid pagination fails
before the callback runs. A zero limit still runs the callback, allowing custom queries to return a total and an
empty page together. Use `.validate` to check pagination without executing a page query, such as for count-only requests.

The generated repository uses the existing `PostgresAtomicRepository`, so projection-state writes and checkpoint
updates run on the same Skunk session and transaction. Schema migrations, constraints, indexes, and application queries
remain explicit. SQL identifiers are validated and double-quoted exactly as declared. Use
`.column(_.scalaField, "database_column")` for legacy names, define a `PostgresField[A]` for a custom scalar codec, or
replace generated callbacks with `DerivedPostgresRepository.customized`. Concrete repositories can continue to use
`useSession` and the derived `rowCodec` for specialized Skunk queries; `all` may also be overridden.

Override `enrich(session, rows)` to attach related data after `find`, `findMany`, `all`, or a filtered query.
Preserve the rows' keys and order, and load related rows in a batch with the supplied session. Generated table
operations and filtered deletes can compose parent and child writes inside the same transaction:

```scala
session.transaction.use { _ =>
  parentTable.upsert(session, parents) *>
    children.filterBy(_.parentId).in(parentIds).delete(session) *>
    childTable.upsert(session, replacementChildren)
}
```

`table.fetch`, `upsert`, and `delete` handle empty inputs and batching. Inside projection callbacks, use the session
already supplied by `PostgresRepositoryTable`; it shares the transaction with the projection checkpoint.

Generated inserts and partial updates can also use an existing connection and transaction:

```scala
repository.insert(session, book) // false if this key already exists; existing rows stay unchanged

repository.update(bookId)
  .setWhenDefined(_.title)(newTitle)
  .set(_.availableCopies)(remainingCopies)
  .whereEqual(_.availableCopies)(previousCopies)
  .run(session)
```

The update returns `true` when a row changed, or `false` when the key is missing or a condition does not match.
`whereEqual` and `whereLessThan` add SQL conditions to the same update statement. `setWhenDefined` skips `None`;
for nullable fields, `Some(None)` clears the field and `Some(Some(value))` sets it. `set` always assigns the supplied value.
Key assignments, repeated assignments to one field, and empty updates are rejected. Other database constraint errors
remain errors. Composite keys and column overrides work for these writes too.

`insert(session, row)` and `run(session)` leave transaction ownership with the caller, so an incoming event's receipt
and table changes can commit or roll back together. `insert(row)` and `run` use a pooled connection for a single write.

## Reading a view with its projection cursor

`readWithCursor` runs a read and loads the projection's checkpoint in one read-only `REPEATABLE READ` snapshot.
Because a projection commits its rows and its checkpoint in one transaction, the result reflects exactly the events
up to the returned `ReadCursor`, which is `ReadCursor.Start` before the first checkpoint:

```scala
def forTherapist(therapistId: String): IO[(List[AppointmentState], ReadCursor)] =
  readWithCursor("appointment-projection")(session =>
    filterBy(_.therapistId).is(therapistId).run(session),
  )
```

The read must use the supplied session: `find(session, key)`, `findMany(session, keys)`, a filtered query's
`run(session)`, or any Skunk statement on it. `PostgresProjectionCheckpoint.cursor(session, schema, name)` is
available for custom read models that manage their own transaction.

## PostgreSQL telemetry

`PostgresModule.make` and `makeWithConfig` use Skunk 2.0.0-RC3. Supply `TracerProvider[F]` and
`MeterProvider[F]` from the same telemetry SDK as the existing `Tracer[F]` and `Meter[F]`.
Tests and examples that disable telemetry can supply the providers' explicit `noop` instances.

Database spans keep the caller's trace and use SQL summaries such as `SELECT patients`.
Pool and PostgreSQL protocol spans are disabled. Query attributes omit bound parameter values;
the SQL analyzer removes literal values from unparameterized query text. Skunk's exception details
and queries mixing literals with parameters can still contain values, so applications must sanitize
those fields before export. Database duration and pool wait metrics remain available. Applications
control sampling, including whether background database operations should start their own traces,
through their telemetry SDK.

Failures are reported with an `error.type` attribute: the SQLSTATE code for PostgreSQL errors, such as
`53200` when the server is out of memory, and the class name otherwise. Projection failures are named
after the error that caused them.

| Metric | Attributes | Meaning |
| --- | --- | --- |
| `persistent4s.eventstore.errors` | `operation`, `error.type`, event filter | Failed event store operations, excluding concurrency conflicts |
| `persistent4s.projector.paused` | `projection.name`, `error.type` | Times a projection paused on an error |
| `persistent4s.projector.failed` | `projection.name` | 1 while a projection is paused by an error, until it is resumed |

## Design principles

- **Purely functional** — built on cats-effect `IO` and fs2 `Stream`
- **Backend agnostic** — core abstractions have no database dependency
- **Observable** — built-in support for tracing and metrics via [otel4s](https://github.com/typelevel/otel4s)
- **Minimal** — pull in only the modules you need
