/*
 * Copyright 2026 Antonio Jimenez and Bastien Jolidon
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package persistent4s.postgres

import java.time.OffsetDateTime
import java.util.UUID

import cats.effect.*
import cats.effect.std.{SecureRandom, UUIDGen}
import cats.syntax.all.*

import fs2.Stream

import io.circe.Json
import io.circe.parser.parse as parseJson
import org.typelevel.log4cats.Logger

import persistent4s.*

import skunk.*
import skunk.circe.codec.all.jsonb
import skunk.codec.all.*
import skunk.data.{Arr, Identifier, TransactionAccessMode, TransactionIsolationLevel}
import skunk.implicits.*

/** A pending event's storage form: the schema the codec owns plus its payload parsed as JSON. */
final private case class EncodedStorageRow(
  eventType: EventTypeName,
  version: Int,
  payload: Json,
)

/** A PostgreSQL-backed implementation of the EventStore trait. This implementation uses Skunk for database access and
  * implements optimistic concurrency control for event appending.
  *
  * Events are stored in a table with the following schema:
  *   - sequence_number: BIGSERIAL PRIMARY KEY (global position)
  *   - event_id: UUID NOT NULL UNIQUE (idempotency key)
  *   - event_type: TEXT NOT NULL
  *   - event_version: INTEGER NOT NULL
  *   - tags: JSONB NOT NULL (array of tag strings)
  *   - payload: JSONB NOT NULL
  *   - is_external: BOOLEAN NOT NULL
  *   - headers: JSONB NOT NULL
  *   - recorded_at: TIMESTAMPTZ NOT NULL
  *   - commit_group: BIGINT NOT NULL (id of the writing transaction; drives projection delivery order, see
  *     [[readForProjection]])
  *
  * [[readFrom]] streams events lazily using a PostgreSQL server-side cursor (fetching 256 rows per round-trip), so it
  * is safe to use on stores with millions of events without loading them all into memory. A read-only transaction is
  * held open for the lifetime of the stream; callers must ensure the stream is fully consumed or cancelled to release
  * the connection back to the pool.
  *
  * Notifications are sent via PostgreSQL NOTIFY/LISTEN mechanism, enabling cross-process and cross-machine event
  * notifications for horizontal scaling. They are received through a [[PostgresNotificationHub]], so every projection
  * of the process shares one listening session.
  *
  * @param sessions
  *   the session pool and the schema of the event tables
  * @param codec
  *   the event codec for serializing/deserializing events; encoded payload strings must be valid JSON
  * @param notificationHub
  *   the shared listener [[notification]] subscribes to; it must listen on `channelId`
  * @param outboxEnabled
  *   when true, every newly-inserted non-external event also enqueues an outbox row in the same transaction
  */
final class PostgresEventStore[F[_]: Async: Logger: SecureRandom, A <: Event] private (
  sessions: PostgresSessions[F],
  codec: EventCodec[A],
  notificationHub: PostgresNotificationHub[F],
  channelId: Identifier,
  outboxEnabled: Boolean,
) extends EventStore[F, A]
    with EventNotification[F]
    with TransactionalMessages[F, A]:

  import PostgresEventStore.*

  private val statements = Statements(sessions.schema)

  private val outboxStatements = PostgresOutbox.Statements(sessions.schema)

  private val messageStatements = PostgresMessageOutbox.Statements(sessions.schema)

  import statements.*

  override def storageSchema(event: A): Option[EventStorageSchema] =
    Some(EventStorageSchema(codec.eventType(event), codec.eventVersion(event)))

  override def currentRevision(eventFilter: EventFilter): F[Long] =
    sessions.use(session => currentRevision(session, eventFilter.tags, eventFilter.eventTypes))

  override def append(
    check: ConsistencyCheck,
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    runAppend(Some(check), events.flatten.toList, Nil)

  override def appendUnchecked(
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    runAppend(None, events.flatten.toList, Nil)

  /** Atomic append with optimistic-concurrency check, plus message enqueue in the same transaction. */
  override def appendWithMessages(
    check: ConsistencyCheck,
    messages: List[OutgoingMessage],
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    runAppend(Some(check), events.flatten.toList, messages)

  /** Atomic append without OCC, plus message enqueue in the same transaction. */
  override def appendUncheckedWithMessages(
    messages: List[OutgoingMessage],
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    runAppend(None, events.flatten.toList, messages)

  /** Shared transactional body for all four append entry points: optional OCC check, batched event insert, outbox and
    * message enqueues, then the notifications — all committed together or not at all.
    */
  private def runAppend(
    occ: Option[ConsistencyCheck],
    flatEvents: List[PendingEvent[A]],
    messages: List[OutgoingMessage],
  ): F[List[EventEnvelope[A]]] =
    if flatEvents.isEmpty && messages.isEmpty then Async[F].pure(List.empty)
    else
      sessions.use { session =>
        session.transaction(TransactionIsolationLevel.ReadCommitted, TransactionAccessMode.ReadWrite).use { _ =>
          for
            // Even unchecked imports must serialize on their write tags before nextval. Message-only
            // transactions have no event history to protect.
            _ <-
              if flatEvents.isEmpty then Async[F].unit
              else
                val tags = flatEvents.iterator.flatMap(_.tags).toSet ++ occ.iterator.flatMap(_.revisions.keysIterator)
                acquireAppendLocks(session, tags) *> occ.traverse_ { check =>
                  conflict(session, check).flatMap(_.fold(Async[F].unit)(Async[F].raiseError[Unit]))
                }
            envelopes <- if flatEvents.nonEmpty then insertEvents(session, flatEvents) else Async[F].pure(List.empty)
            _         <- enqueueMessages(session, messages)
            _         <-
              if flatEvents.nonEmpty then
                session.channel(channelId).notify(PostgresNotification.encode(EventStoreNotification.EventsAppended))
              else Async[F].unit
            // Assumes the message relay listens on PostgresMessageOutbox's default channel, as PostgresModule wires
            // both sides. If the outbox is built with a custom channel, this notify would need to be told about it.
            _ <-
              if messages.nonEmpty then session.channel(PostgresMessageOutbox.NotificationChannel).notify("")
              else Async[F].unit
          yield envelopes
        }
      }

  override def readFrom(
    fromPosition: Long,
    eventFilter: EventFilter,
    maxEvents: Option[Int] = None,
  ): Stream[F, EventEnvelope[A]] =
    val eventTypesList = eventFilter.eventTypes.toList.map(_.value)
    val tagsList = eventFilter.tags.map(_.value).toList

    Stream.resource(sessions.pool).flatMap { session =>
      Stream.resource(session.transaction).flatMap { _ =>
        val rowStream: Stream[F, EventRow] =
          (eventTypesList.isEmpty, tagsList.isEmpty, maxEvents) match
            case (true, true, None) =>
              Stream
                .eval(session.prepare(readAllQuery))
                .flatMap(
                  _.stream(fromPosition, FetchSize),
                )
            case (true, true, Some(max)) =>
              Stream
                .eval(session.prepare(readAllLimitedQuery))
                .flatMap(
                  _.stream(fromPosition *: max *: EmptyTuple, FetchSize),
                )
            case (false, true, None) =>
              Stream
                .eval(session.prepare(readByEventTypesQuery(eventTypesList.size)))
                .flatMap(
                  _.stream(fromPosition *: eventTypesList *: EmptyTuple, FetchSize),
                )
            case (false, true, Some(max)) =>
              Stream
                .eval(session.prepare(readByEventTypesLimitedQuery(eventTypesList.size)))
                .flatMap(
                  _.stream(fromPosition *: eventTypesList *: max *: EmptyTuple, FetchSize),
                )
            case (true, false, None) =>
              Stream
                .eval(session.prepare(readByTagsQuery(tagsList.size)))
                .flatMap(
                  _.stream(fromPosition *: tagsList *: EmptyTuple, FetchSize),
                )
            case (true, false, Some(max)) =>
              Stream
                .eval(session.prepare(readByTagsLimitedQuery(tagsList.size)))
                .flatMap(
                  _.stream(fromPosition *: tagsList *: max *: EmptyTuple, FetchSize),
                )
            case (false, false, None) =>
              Stream
                .eval(session.prepare(readByBothQuery(eventTypesList.size, tagsList.size)))
                .flatMap(
                  _.stream(fromPosition *: eventTypesList *: tagsList *: EmptyTuple, FetchSize),
                )
            case (false, false, Some(max)) =>
              Stream
                .eval(session.prepare(readByBothLimitedQuery(eventTypesList.size, tagsList.size)))
                .flatMap(
                  _.stream(fromPosition *: eventTypesList *: tagsList *: max *: EmptyTuple, FetchSize),
                )

        rowStream.evalMap(toEnvelope)
      }
    }

  /** Delivers events in (commit_group, sequence_number) order, and only from commit groups below the snapshot's xmin:
    * every transaction with an id below xmin has committed or rolled back, so no row can ever appear behind the
    * returned cursor. Both statements share one REPEATABLE READ snapshot, so `heldBack` describes exactly the rows the
    * read had to leave out.
    */
  override def readForProjection(
    after: ReadCursor,
    eventFilter: EventFilter,
    maxEvents: Int,
  ): F[ProjectionRead[A]] =
    val read = projectionReadFragment(
      after,
      eventFilter.eventTypes.toList.map(_.value),
      eventFilter.tags.toList.map(_.value),
      maxEvents,
    )
    sessions.use { session =>
      session.transaction(TransactionIsolationLevel.RepeatableRead, TransactionAccessMode.ReadOnly).use { _ =>
        for
          rows     <- session.execute(read.fragment.query(eventDecoder))(read.argument)
          heldBack <- session.unique(heldBackQuery)
          events   <- rows.traverse(toEnvelope)
        yield ProjectionRead(events, heldBack)
      }
    }

  override def cursorAt(globalPosition: Long): F[ReadCursor] =
    if globalPosition <= 0L then Async[F].pure(ReadCursor.Start)
    else
      sessions.use(_.option(cursorAtQuery)(globalPosition)).map {
        case Some(commitGroup *: position *: EmptyTuple) => ReadCursor(commitGroup, position)
        case None                                        => ReadCursor.Start
      }

  private def toEnvelope(row: EventRow): F[EventEnvelope[A]] =
    row match
      case (seqNum, eventId, eventType, eventVersion, tags, payload, isExternal, headers, recordedAt, commitGroup) =>
        val eventTypeName = EventTypeName.fromString(eventType)
        parsePayload(seqNum, eventTypeName, eventVersion, payload).map { event =>
          EventEnvelope(
            EventMetadata(
              globalPosition = seqNum, id = eventId, tags = tags, eventType = eventTypeName, isExternal = isExternal,
              timestamp = recordedAt.toInstant, headers = headers, eventVersion = eventVersion,
              commitGroup = commitGroup,
            ),
            event,
          )
        }

  /** Returns a stream of notifications for new events appended to the store, received through the shared
    * [[PostgresNotificationHub]]. Once the subscription is registered, an initial wake-up makes projectors catch up on
    * events committed before registration. Later PostgreSQL notifications are decoded into an EventStoreNotification,
    * and each hub catch-up becomes a wake-up.
    */
  override def notification(projectionName: String): Stream[F, EventStoreNotification] =
    Stream.resource(notificationHub.listenR(channelId)).flatMap { messages =>
      Stream.emit(EventStoreNotification.EventsAppended) ++ messages.map {
        case PostgresNotificationHub.Message.Payload(value) => PostgresNotification.decode(value)
        case PostgresNotificationHub.Message.CatchUp        => EventStoreNotification.EventsAppended
      }.collect {
        case p @ EventStoreNotification.EventsAppended                                               => p
        case p @ EventStoreNotification.PauseProjection(proj) if proj == projectionName              => p
        case p @ EventStoreNotification.ResumeProjection(proj) if proj == projectionName             => p
        case p @ EventStoreNotification.UpdateCheckpointIndex(proj, index) if proj == projectionName => p
      }
    }

  /** Sends a notification to all listeners on the PostgreSQL channel.
    *
    * @param n
    *   the notification to send
    */
  def notify(n: EventStoreNotification): F[Unit] =
    sessions.use(_.channel(channelId).notify(PostgresNotification.encode(n)))

  override def isCurrent(check: ConsistencyCheck): F[Boolean] =
    sessions.use { session =>
      session.transaction(TransactionIsolationLevel.ReadCommitted, TransactionAccessMode.ReadWrite).use { _ =>
        acquireAppendLocks(session, check.revisions.keySet) *> conflict(session, check).map(_.isEmpty)
      }
    }

  // Use a separate READ COMMITTED statement after the locks, so a writer that committed while we waited is visible.
  private def conflict(session: Session[F], check: ConsistencyCheck): F[Option[IndexConflictException]] =
    val tags = Arr(check.revisions.keysIterator.map(_.value).toList*)
    val rows = if check.eventTypes.isEmpty then session.execute(revisionsByTagQuery)(tags)
    else session.execute(filteredRevisionsByTagQuery)(tags *: Arr(check.eventTypes.toList.map(_.value)*) *: EmptyTuple)
    rows.map { result =>
      val positions = result.map { case tag *: position *: EmptyTuple => tag -> position }.toMap
      check.conflict(tag => positions(tag.value))
    }

  private def currentRevision(
    session: Session[F],
    tags: Set[Tag],
    eventTypes: Set[EventTypeName],
  ): F[Long] =
    val tagList = tags.toList.map(_.value)
    val eventTypeList = eventTypes.toList.map(_.value)

    (tagList.isEmpty, eventTypeList.isEmpty) match
      case (true, true) =>
        session.unique(lastSequenceQuery)
      case (true, false) =>
        session.unique(lastSequenceByEventTypesQuery(eventTypeList.size))(eventTypeList)
      case (false, true) =>
        session.unique(lastSequenceByTagsQuery)(Arr(tagList*))
      case (false, false) =>
        session.unique(lastSequenceByBothQuery(tagList.size, eventTypeList.size))(
          tagList *: eventTypeList *: EmptyTuple,
        )

  private def acquireAppendLocks(
    session: Session[F],
    tags: Set[Tag],
  ): F[Unit] =
    if tags.isEmpty then Async[F].unit
    else session.execute(acquireTagLocksQuery)(Arr(tags.toList.map(_.value)*)).void

  private def insertEvents(
    session: Session[F],
    events: List[PendingEvent[A]],
  ): F[List[EventEnvelope[A]]] =
    for
      encoded  <- events.traverse(pending => encodeForStorage(pending).map(pending -> _))
      resolved <- encoded.traverse { case (pending, enc) =>
                    resolveId(pending.id).map(id => (id, pending, enc))
                  }
      uniqueByEventId = resolved.distinctBy(_._1)
      rows            = uniqueByEventId.map { case (id, pending, enc) =>
               id *: enc.eventType.value *: enc.version *: tagsToJson(pending.tags) *: enc.payload *:
                 pending.isExternal *: headersToJson(pending.headers) *: EmptyTuple
             }
      inserted <- chunked(rows, paramsPerRow = 7)
                    .flatTraverse(chunk => session.execute(insertEventsQuery(chunk.size))(chunk))
                    .map(_.map { case id *: seq *: recordedAt *: commitGroup *: EmptyTuple =>
                      id -> (seq, recordedAt, commitGroup)
                    }.toMap)
      fresh = uniqueByEventId.flatMap { case (id, pending, enc) =>
                inserted.get(id).map { case (position, recordedAt, commitGroup) =>
                  EventEnvelope(
                    EventMetadata(
                      globalPosition = position, id = id, tags = pending.tags, eventType = enc.eventType,
                      isExternal = pending.isExternal, timestamp = recordedAt.toInstant, headers = pending.headers,
                      eventVersion = enc.version, commitGroup = commitGroup,
                    ),
                    pending.payload,
                  )
                }
              }
      tagPairs = fresh.flatMap { event =>
                   event.metadata.tags.toList.map(tag => tag.value *: event.metadata.globalPosition *: EmptyTuple)
                 }
      _ <- chunked(tagPairs, paramsPerRow = 2)
             .traverse_(chunk => session.execute(insertEventTagsCommand(chunk.size))(chunk).void)
      _ <- enqueueOutbox(
             session,
             fresh.collect {
               case event if !event.metadata.isExternal => event.metadata.globalPosition
             },
           )
      // A concurrent insert may only become visible after ON CONFLICT waits. Read duplicates in a new statement.
      duplicates = uniqueByEventId.map(_._1).filterNot(inserted.contains)
      existing  <- chunked(duplicates, paramsPerRow = 1)
                    .flatTraverse(chunk => session.execute(eventsByIdQuery(chunk.size))(chunk))
                    .flatMap(_.traverse(toEnvelope))
      byId = (fresh ++ existing).map(event => event.metadata.id -> event).toMap
    yield resolved.map { case (id, _, _) => byId(id) }

  private def enqueueOutbox(session: Session[F], globalPositions: List[Long]): F[Unit] =
    if !outboxEnabled || globalPositions.isEmpty then Async[F].unit
    else session.prepare(outboxStatements.insertCommand).flatMap(cmd => globalPositions.traverse_(cmd.execute))

  private def enqueueMessages(session: Session[F], messages: List[OutgoingMessage]): F[Unit] =
    if messages.isEmpty then Async[F].unit
    else session.prepare(messageStatements.insertCommand).flatMap(cmd => messages.traverse_(cmd.execute))

  /** The storage form of a pending event: the schema the codec owns plus its payload as JSON.
    *
    * Fails fast when the caller's declared `eventType` disagrees with the codec's registered schema (the legacy
    * class-name identity is still accepted), and surfaces payload-encoding errors instead of silently writing `{}`.
    */
  private def encodeForStorage(pending: PendingEvent[A]): F[EncodedStorageRow] =
    val schemaEventType = codec.eventType(pending.payload)
    val version = codec.eventVersion(pending.payload)
    val storage = EventStorageSchema(schemaEventType, version)
    val declared = EventStorageSchema(pending.eventType, version)
    val legacyEventType = EventTypeName.fromInstance(pending.payload)

    if pending.eventType != schemaEventType && pending.eventType != legacyEventType then
      Async[F].raiseError(EventSchemaMismatch(declared, storage, pending.payload.getClass.getName))
    else
      codec.encodeWithSchema(pending.payload) match
        case Left(error) =>
          Async[F].raiseError(EventEncodingFailed(pending.payload.getClass.getName, error))
        case Right(encoded) =>
          parseJson(encoded.payload) match
            case Left(error)        => Async[F].raiseError(error)
            case Right(payloadJson) => Async[F].pure(EncodedStorageRow(encoded.eventType, encoded.version, payloadJson))

  private def resolveId(idOpt: Option[UUID]): F[UUID] = idOpt.fold(UUIDGen.randomUUID[F])(_.pure[F])

  private def chunked[T](rows: List[T], paramsPerRow: Int): List[List[T]] =
    rows.grouped(MaxUsableBindParams / paramsPerRow).toList

  private def parsePayload(
    globalPosition: Long,
    eventType: EventTypeName,
    eventVersion: Int,
    payload: Json,
  ): F[A] =
    codec.decode(eventType, eventVersion, payload.noSpaces) match
      case Right(event) => Async[F].pure(event)
      case Left(error)  =>
        Logger[F].error(error)(
          s"Failed to decode event of type ${eventType.value} at position $globalPosition",
        ) *> Async[F].raiseError(error)

  private def tagsToJson(tags: Set[Tag]): Json =
    Json.arr(tags.map(t => Json.fromString(t.value)).toSeq*)

  private def headersToJson(headers: Map[String, String]): Json =
    Json.obj(headers.view.mapValues(Json.fromString).toSeq*)

object PostgresEventStore:

  /** The PostgreSQL channel name used for NOTIFY/LISTEN event notifications. */
  val NotificationChannel: Identifier =
    Identifier
      .fromValue("persistent4s_events")
      .getOrElse(
        sys.error("Invalid channel identifier"),
      )

  /** Max number of parameters supported by PostgreSQL within a query */
  private val MaxBindParams: Int = 32767

  private val BindParamSafetyMargin: Int = 16

  private val MaxUsableBindParams: Int = MaxBindParams - BindParamSafetyMargin

  /** Number of rows fetched per cursor round-trip when streaming events from PostgreSQL. */
  private val FetchSize: Int = 256

  /** Create a new PostgresEventStore.
    *
    * @param sessions
    *   the session pool and the schema of the event tables
    * @param codec
    *   the event codec for serializing/deserializing events
    * @param notificationHub
    *   the shared listener projections subscribe to; it must listen on `channelId`
    * @param channelId
    *   the PostgreSQL channel identifier for NOTIFY/LISTEN (default: "persistent4s_events")
    * @return
    *   a new PostgresEventStore instance
    */
  def apply[F[_]: Async: Logger: SecureRandom, A <: Event](
    sessions: PostgresSessions[F],
    codec: EventCodec[A],
    notificationHub: PostgresNotificationHub[F],
    channelId: Identifier = NotificationChannel,
    outboxEnabled: Boolean = false,
  ): PostgresEventStore[F, A] =
    new PostgresEventStore[F, A](sessions, codec, notificationHub, channelId, outboxEnabled)

  private val tagsCodec: Codec[Set[Tag]] = jsonb.imap { json =>
    json.asArray
      .map(_.flatMap(_.asString).flatMap(Tag.fromString).toSet)
      .getOrElse(Set.empty)
  }(tags => Json.arr(tags.map(t => Json.fromString(t.value)).toSeq*))

  private val headersCodec: Codec[Map[String, String]] = jsonb.imap { json =>
    json.asObject
      .map(_.toMap.flatMap { case (k, v) => v.asString.map(k -> _) })
      .getOrElse(Map.empty)
  }(headers => Json.obj(headers.view.mapValues(Json.fromString).toSeq*))

  // Widened so PostgresOutbox can reuse the same row shape and decoder for its join against `events`; keeping one
  // definition is what stops the two SELECT column lists from drifting apart.
  private[postgres] type EventRow =
    Long *: UUID *: String *: Int *: Set[Tag] *: Json *: Boolean *: Map[String, String] *: OffsetDateTime *: Long *:
      EmptyTuple

  private[postgres] val eventDecoder: Decoder[EventRow] =
    int8 *: uuid *: text *: int4 *: tagsCodec *: jsonb *: bool *: headersCodec *: timestamptz *: int8

  final private[postgres] class Statements(schema: PostgresSchema):

    val acquireTagLocksQuery: Query[Arr[String], String] =
      sql"""
        SELECT pg_advisory_xact_lock(t.lock_key)::text
        FROM (SELECT DISTINCT hashtextextended(tag, 0) AS lock_key FROM unnest($_text) AS tags(tag) ORDER BY 1) AS t
      """.query(text)

    def eventsByIdQuery(n: Int): Query[List[UUID], EventRow] =
      sql"""
        SELECT sequence_number, event_id, event_type, event_version, tags, payload, is_external, headers, recorded_at,
               commit_group
        FROM #${schema.events}
        WHERE event_id = ANY(ARRAY[${uuid.list(n)}])
      """.query(eventDecoder)

    def insertEventsQuery(
      n: Int,
    ): Query[
      List[UUID *: String *: Int *: Json *: Json *: Boolean *: Json *: EmptyTuple],
      UUID *: Long *: OffsetDateTime *: Long *: EmptyTuple,
    ] =
      val rows = (uuid *: text *: int4 *: jsonb *: jsonb *: bool *: jsonb).values.list(n)
      sql"""
        INSERT INTO #${schema.events} (event_id, event_type, event_version, tags, payload, is_external, headers)
        VALUES $rows
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id, sequence_number, recorded_at, commit_group
      """.query(uuid *: int8 *: timestamptz *: int8)

    def insertEventTagsCommand(
      n: Int,
    ): Command[List[String *: Long *: EmptyTuple]] =
      val pairs = (text *: int8).values.list(n)
      sql"""
        INSERT INTO #${schema.eventTags} (tag, sequence_number)
        VALUES $pairs
        ON CONFLICT DO NOTHING
      """.command

    val lastSequenceQuery: Query[Void, Long] =
      sql"""
        SELECT COALESCE(MAX(sequence_number), 0)
        FROM #${schema.events}
      """.query(int8)

    def lastSequenceByEventTypesQuery(
      numEventTypes: Int,
    ): Query[List[String], Long] =
      sql"""
        SELECT COALESCE(MAX(sequence_number), 0)
        FROM #${schema.events}
        WHERE event_type = ANY(ARRAY[${text.list(numEventTypes)}])
      """.query(int8)

    val revisionsByTagQuery: Query[Arr[String], String *: Long *: EmptyTuple] =
      sql"""
        SELECT t.tag, COALESCE((
          SELECT MAX(et.sequence_number) FROM #${schema.eventTags} et WHERE et.tag = t.tag
        ), 0)
        FROM unnest($_text) AS t(tag)
      """.query(text *: int8)

    val filteredRevisionsByTagQuery: Query[Arr[String] *: Arr[String] *: EmptyTuple, String *: Long *: EmptyTuple] =
      sql"""
        SELECT t.tag, COALESCE(per_tag.latest, 0)
        FROM unnest($_text) AS t(tag)
        CROSS JOIN LATERAL (
          SELECT MAX(et.sequence_number) AS latest
          FROM #${schema.eventTags} et JOIN #${schema.events} e USING (sequence_number)
          WHERE et.tag = t.tag AND e.event_type = ANY($_text)
        ) AS per_tag
      """.query(text *: int8)

    val lastSequenceByTagsQuery: Query[Arr[String], Long] =
      sql"""
        SELECT COALESCE(MAX(perTag.latest), 0)
        FROM unnest($_text) AS t(tag)
        CROSS JOIN LATERAL (
          SELECT MAX(et.sequence_number) AS latest
          FROM #${schema.eventTags} et
          WHERE et.tag = t.tag
        ) AS perTag
      """.query(int8)

    def lastSequenceByBothQuery(
      numTags: Int,
      numEventTypes: Int,
    ): Query[List[String] *: List[String] *: EmptyTuple, Long] =
      sql"""
        SELECT COALESCE(MAX(et.sequence_number), 0)
        FROM #${schema.eventTags} et
        JOIN #${schema.events} e ON e.sequence_number = et.sequence_number
        WHERE et.tag = ANY(ARRAY[${text.list(numTags)}])
          AND e.event_type = ANY(ARRAY[${text.list(numEventTypes)}])
      """.query(int8)

    // A scalar subquery so the horizon is computed once per statement, not once per row.
    val horizon: Fragment[Void] =
      sql"(SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint)"

    def projectionReadFragment(
      after: ReadCursor,
      eventTypes: List[String],
      tags: List[String],
      maxEvents: Int,
    ): AppliedFragment =
      val base =
        sql"""
          SELECT e.sequence_number, e.event_id, e.event_type, e.event_version, e.tags, e.payload, e.is_external,
                 e.headers, e.recorded_at, e.commit_group
          FROM #${schema.events} e
          WHERE e.commit_group < $horizon
            AND (e.commit_group, e.sequence_number) > ($int8, $int8)
        """.apply(after.commitGroup *: after.globalPosition *: EmptyTuple)
      val byEventType =
        if eventTypes.isEmpty then AppliedFragment.empty
        else sql"AND e.event_type = ANY(ARRAY[${text.list(eventTypes.size)}])".apply(eventTypes)
      val byTag =
        if tags.isEmpty then AppliedFragment.empty
        else sql"""
            AND EXISTS (
              SELECT 1
              FROM #${schema.eventTags} et
              WHERE et.sequence_number = e.sequence_number
                AND et.tag = ANY(ARRAY[${text.list(tags.size)}])
            )
          """.apply(tags)
      val page = sql"ORDER BY e.commit_group, e.sequence_number LIMIT $int4".apply(maxEvents)
      base |+| byEventType |+| byTag |+| page

    /** Visible rows at or past the horizon are exactly those a projection read leaves out to wait for an earlier write. */
    val heldBackQuery: Query[Void, Boolean] =
      sql"""
        SELECT EXISTS (SELECT 1 FROM #${schema.events} WHERE commit_group >= $horizon)
      """.query(bool)

    val cursorAtQuery: Query[Long, Long *: Long *: EmptyTuple] =
      sql"""
        SELECT commit_group, sequence_number
        FROM #${schema.events}
        WHERE sequence_number <= $int8
        ORDER BY sequence_number DESC
        LIMIT 1
      """.query(int8 *: int8)

    val readAllQuery: Query[Long, EventRow] =
      sql"""
        SELECT sequence_number, event_id, event_type, event_version, tags, payload, is_external, headers, recorded_at,
               commit_group
        FROM #${schema.events}
        WHERE sequence_number > $int8
        ORDER BY sequence_number ASC
      """.query(eventDecoder)

    val readAllLimitedQuery: Query[Long *: Int *: EmptyTuple, EventRow] =
      sql"""
        SELECT sequence_number, event_id, event_type, event_version, tags, payload, is_external, headers, recorded_at,
               commit_group
        FROM #${schema.events}
        WHERE sequence_number > $int8
        ORDER BY sequence_number ASC
        LIMIT $int4
      """.query(eventDecoder)

    def readByEventTypesQuery(
      numEventTypes: Int,
    ): Query[Long *: List[String] *: EmptyTuple, EventRow] =
      sql"""
        SELECT sequence_number, event_id, event_type, event_version, tags, payload, is_external, headers, recorded_at,
               commit_group
        FROM #${schema.events}
        WHERE sequence_number > $int8
          AND event_type = ANY(ARRAY[${text.list(numEventTypes)}])
        ORDER BY sequence_number ASC
      """.query(eventDecoder)

    def readByEventTypesLimitedQuery(
      numEventTypes: Int,
    ): Query[Long *: List[String] *: Int *: EmptyTuple, EventRow] =
      sql"""
        SELECT sequence_number, event_id, event_type, event_version, tags, payload, is_external, headers, recorded_at,
               commit_group
        FROM #${schema.events}
        WHERE sequence_number > $int8 
          AND event_type = ANY(ARRAY[${text.list(numEventTypes)}])
        ORDER BY sequence_number ASC
        LIMIT $int4
      """.query(eventDecoder)

    def readByTagsQuery(
      numTags: Int,
    ): Query[Long *: List[String] *: EmptyTuple, EventRow] =
      sql"""
        SELECT e.sequence_number, e.event_id, e.event_type, e.event_version, e.tags, e.payload, e.is_external,
               e.headers, e.recorded_at, e.commit_group
        FROM #${schema.events} e
        WHERE e.sequence_number > $int8
          AND EXISTS (
            SELECT 1
            FROM #${schema.eventTags} et
            WHERE et.sequence_number = e.sequence_number
              AND et.tag = ANY(ARRAY[${text.list(numTags)}])
          )
        ORDER BY e.sequence_number ASC
      """.query(eventDecoder)

    def readByTagsLimitedQuery(
      numTags: Int,
    ): Query[Long *: List[String] *: Int *: EmptyTuple, EventRow] =
      sql"""
        SELECT e.sequence_number, e.event_id, e.event_type, e.event_version, e.tags, e.payload, e.is_external,
               e.headers, e.recorded_at, e.commit_group
        FROM #${schema.events} e
        WHERE e.sequence_number > $int8
          AND EXISTS (
            SELECT 1
            FROM #${schema.eventTags} et
            WHERE et.sequence_number = e.sequence_number
              AND et.tag = ANY(ARRAY[${text.list(numTags)}])
          )
        ORDER BY e.sequence_number ASC
        LIMIT $int4
      """.query(eventDecoder)

    def readByBothQuery(
      numEventTypes: Int,
      numTags: Int,
    ): Query[Long *: List[String] *: List[String] *: EmptyTuple, EventRow] =
      sql"""
        SELECT e.sequence_number, e.event_id, e.event_type, e.event_version, e.tags, e.payload, e.is_external,
               e.headers, e.recorded_at, e.commit_group
        FROM #${schema.events} e
        WHERE e.sequence_number > $int8
          AND e.event_type = ANY(ARRAY[${text.list(numEventTypes)}])
          AND EXISTS (
            SELECT 1
            FROM #${schema.eventTags} et
            WHERE et.sequence_number = e.sequence_number
              AND et.tag = ANY(ARRAY[${text.list(numTags)}])
          )
        ORDER BY e.sequence_number ASC
      """.query(eventDecoder)

    def readByBothLimitedQuery(
      numEventTypes: Int,
      numTags: Int,
    ): Query[Long *: List[String] *: List[String] *: Int *: EmptyTuple, EventRow] =
      sql"""
        SELECT e.sequence_number, e.event_id, e.event_type, e.event_version, e.tags, e.payload, e.is_external,
               e.headers, e.recorded_at, e.commit_group
        FROM #${schema.events} e
        WHERE e.sequence_number > $int8
          AND e.event_type = ANY(ARRAY[${text.list(numEventTypes)}])
          AND EXISTS (
            SELECT 1
            FROM #${schema.eventTags} et
            WHERE et.sequence_number = e.sequence_number
              AND et.tag = ANY(ARRAY[${text.list(numTags)}])
          )
        ORDER BY e.sequence_number ASC
        LIMIT $int4
      """.query(eventDecoder)
