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

package persistent4s

import cats.effect.Async
import cats.syntax.all.*
import fs2.Stream
import org.typelevel.otel4s.Attribute
import org.typelevel.otel4s.metrics.{Counter, Histogram, Meter}
import org.typelevel.otel4s.trace.Tracer

/** Decorates any [[EventStore]] with otel4s spans and metrics.
  *
  * Emits:
  *   - span `persistent4s.eventstore.append` per append call
  *   - span `persistent4s.eventstore.read_from` per readFrom stream (open for the stream's lifetime)
  *   - span `persistent4s.eventstore.read_for_projection` per readForProjection call
  *   - span `persistent4s.eventstore.append_unchecked` per appendUnchecked call (reuse the same
  *     `persistent4s.events.appended` counter and `persistent4s.append.duration` histogram as `append`)
  *   - counter `persistent4s.events.appended`
  *   - counter `persistent4s.events.read`
  *   - histogram `persistent4s.append.duration` (ms)
  *   - counter `persistent4s.conflicts` on [[IndexConflictException]]
  *   - counter `persistent4s.eventstore.errors` on any other failure, with its `operation` and `error.type`
  */
final class InstrumentedEventStore[F[_]: Async: Tracer, A <: Event] private (
  inner: EventStore[F, A],
  eventsAppended: Counter[F, Long],
  eventsRead: Counter[F, Long],
  appendDuration: Histogram[F, Double],
  conflicts: Counter[F, Long],
  errors: Counter[F, Long],
  errorType: ErrorType,
) extends EventStore[F, A]:

  /** Delegated unchanged: the decorator must not hide the inner store's schema registry, or schema-aware handlers would
    * stop failing fast on a shadowed [[EventSchema]].
    */
  override def storageSchema(event: A): Option[EventStorageSchema] = inner.storageSchema(event)

  override def currentRevision(eventFilter: EventFilter): F[Long] = inner.currentRevision(eventFilter)

  override def isCurrent(check: ConsistencyCheck): F[Boolean] = inner.isCurrent(check)

  override def append(
    check: ConsistencyCheck,
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    val eventCount = events.flatten.size.toLong
    val eventFilter = check.filter
    val spanAttrs = spanAttributes(eventFilter)
    val metricAttrs = metricAttributes(eventFilter)
    Tracer[F]
      .spanBuilder("persistent4s.eventstore.append")
      .addAttributes(spanAttrs*)
      .addAttribute(Attribute("event.count", eventCount))
      .build
      .surround(
        Telemetry.timed(appendDuration, metricAttrs*)(inner.append(check, events*)).flatMap {
          case Right(written) =>
            eventsAppended.add(eventCount, metricAttrs*).as(written)
          case Left(e: IndexConflictException) =>
            conflicts.add(1L, metricAttrs*) *> Async[F].raiseError(e)
          case Left(e) =>
            recordError("append", e, metricAttrs) *> Async[F].raiseError(e)
        },
      )

  override def appendUnchecked(
    events: List[PendingEvent[A]]*,
  ): F[List[EventEnvelope[A]]] =
    val eventCount = events.flatten.size.toLong
    Tracer[F]
      .spanBuilder("persistent4s.eventstore.append_unchecked")
      .addAttributes(Attribute("event.count", eventCount))
      .build
      .surround(
        Telemetry.timed(appendDuration)(inner.appendUnchecked(events*)).flatMap {
          case Right(w) => eventsAppended.add(eventCount).as(w)
          case Left(e)  => recordError("append_unchecked", e, Nil) *> Async[F].raiseError(e)
        },
      )

  override def readFrom(
    fromPosition: Long,
    eventFilter: EventFilter,
    maxEvents: Option[Int] = None,
  ): Stream[F, EventEnvelope[A]] =
    val spanAttrs = spanAttributes(eventFilter)
    val metricAttrs = metricAttributes(eventFilter)
    Stream
      .resource(
        Tracer[F]
          .spanBuilder("persistent4s.eventstore.read_from")
          .addAttribute(Attribute("from_position", fromPosition))
          .addAttributes(spanAttrs*)
          .build
          .resource,
      )
      .flatMap(_ => inner.readFrom(fromPosition, eventFilter, maxEvents).evalTap(_ => eventsRead.add(1L, metricAttrs*)))
      .handleErrorWith(e => Stream.exec(recordError("read_from", e, metricAttrs)) ++ Stream.raiseError[F](e))

  override def readForProjection(
    after: ReadCursor,
    eventFilter: EventFilter,
    maxEvents: Int,
  ): F[ProjectionRead[A]] =
    val spanAttrs = spanAttributes(eventFilter)
    val metricAttrs = metricAttributes(eventFilter)
    Tracer[F]
      .spanBuilder("persistent4s.eventstore.read_for_projection")
      .addAttribute(Attribute("after.commit_group", after.commitGroup))
      .addAttribute(Attribute("after.position", after.globalPosition))
      .addAttributes(spanAttrs*)
      .build
      .surround(
        inner
          .readForProjection(after, eventFilter, maxEvents)
          .flatTap(read => eventsRead.add(read.events.size.toLong, metricAttrs*))
          .onError(e => recordError("read_for_projection", e, metricAttrs)),
      )

  override def cursorAt(globalPosition: Long): F[ReadCursor] = inner.cursorAt(globalPosition)

  private def recordError(operation: String, error: Throwable, metricAttrs: List[Attribute[String]]): F[Unit] =
    errors.add(
      1L,
      metricAttrs ++ List(Attribute("operation", operation), Attribute("error.type", errorType.name(error)))*,
    )

  private def spanAttributes(f: EventFilter): List[Attribute[String]] =
    List(
      Attribute("filter.tags", f.tags.map(_.value).mkString(",")),
      Attribute("filter.event_types", f.eventTypes.map(_.value).mkString(",")),
    )

  private def metricAttributes(f: EventFilter): List[Attribute[String]] =
    List(
      Attribute("filter.tag_categories", f.tags.map(_.category).mkString(",")),
      Attribute("filter.event_types", f.eventTypes.map(_.value).mkString(",")),
    )

object InstrumentedEventStore:

  /** @param errorType
    *   names failures in the `persistent4s.eventstore.errors` metric (default: their class name)
    */
  def make[F[_]: Async: Tracer: Meter, A <: Event](
    inner: EventStore[F, A],
    errorType: ErrorType = ErrorType.default,
  ): F[InstrumentedEventStore[F, A]] =
    for
      eventsAppended <- Meter[F]
                          .counter[Long]("persistent4s.events.appended")
                          .withDescription("Number of events written to the event store")
                          .withUnit("{events}")
                          .create
      eventsRead <- Meter[F]
                      .counter[Long]("persistent4s.events.read")
                      .withDescription("Number of events emitted by readFrom streams")
                      .withUnit("{events}")
                      .create
      appendDuration <- Meter[F]
                          .histogram[Double]("persistent4s.append.duration")
                          .withDescription("End-to-end append latency")
                          .withUnit("ms")
                          .create
      conflicts <- Meter[F]
                     .counter[Long]("persistent4s.conflicts")
                     .withDescription("Number of optimistic concurrency conflicts")
                     .withUnit("{conflicts}")
                     .create
      errors <- Meter[F]
                  .counter[Long]("persistent4s.eventstore.errors")
                  .withDescription("Number of failed event store operations, excluding concurrency conflicts")
                  .withUnit("{errors}")
                  .create
    yield new InstrumentedEventStore(inner, eventsAppended, eventsRead, appendDuration, conflicts, errors, errorType)

  /** Like [[make]], but preserves [[EventNotification]] from the inner store. */
  def makeWithNotification[F[_]: Async: Tracer: Meter, A <: Event](
    inner: EventStore[F, A] & EventNotification[F],
    errorType: ErrorType = ErrorType.default,
  ): F[EventStore[F, A] & EventNotification[F]] =
    make(inner, errorType).map { instrumented =>
      new EventStore[F, A] with EventNotification[F]:
        export instrumented.{append, appendUnchecked, currentRevision, isCurrent, cursorAt, readForProjection, readFrom}
        override def storageSchema(event: A): Option[EventStorageSchema] = instrumented.storageSchema(event)
        def notification(projectionName: String): fs2.Stream[F, EventStoreNotification] =
          inner.notification(projectionName)
    }
