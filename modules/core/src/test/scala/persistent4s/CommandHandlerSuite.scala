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

import cats.effect.IO
import cats.effect.Ref
import fs2.Stream
import org.typelevel.otel4s.trace.Tracer
import org.typelevel.otel4s.metrics.Counter
import weaver.SimpleIOSuite
import java.util.UUID

object CommandHandlerSuite extends SimpleIOSuite:

  given Tracer[IO] = Tracer.Implicits.noop

  given CommandHandlerMetrics[IO] = CommandHandlerMetrics(Counter.noop[IO, Long])

  // ---------------------------------------------------------------------------
  // Test domain
  // ---------------------------------------------------------------------------

  sealed trait TestCmd

  final case class CreateItem(id: String) extends TestCmd

  final case class RenameItem(id: String, newName: String) extends TestCmd

  sealed trait TestEvent extends Event

  final case class ItemCreated(id: String) extends TestEvent

  final case class ItemRenamed(id: String, name: String) extends TestEvent

  object TestHandler extends CommandHandler[TestCmd, Option[String], TestEvent]:

    def tags(cmd: TestCmd): Set[Tag] = cmd match
      case CreateItem(id)    => Set(Tag("item", id))
      case RenameItem(id, _) => Set(Tag("item", id))

    def initial: Option[String] = None

    def evolve(cmd: TestCmd, state: Option[String], event: TestEvent): Option[String] = event match
      case ItemCreated(id)      => Some(id)
      case ItemRenamed(_, name) => Some(name)

    def validate(state: Option[String], cmd: TestCmd): Either[Throwable, Unit] = Right(())

    def decide(state: Option[String], cmd: TestCmd): List[(Set[Tag], TestEvent)] = cmd match
      case CreateItem(id)       => List((Set(Tag("item", id)), ItemCreated(id)))
      case RenameItem(id, name) => List((Set(Tag("item", id)), ItemRenamed(id, name)))

  // ---------------------------------------------------------------------------
  // Minimal in-memory store
  // ---------------------------------------------------------------------------

  final class InMemoryStore[A <: Event](ref: Ref[IO, Vector[EventEnvelope[A]]]) extends EventStore[IO, A]:

    def append(
      check: ConsistencyCheck,
      evts: List[PendingEvent[A]]*,
    ): IO[List[EventEnvelope[A]]] =
      ref.modify { current =>
        val actual = current.foldLeft(ConsistencyCheck.empty(check.filter))((acc, e) => acc.observe(e.metadata))
        check.conflict(actual.revisions) match
          case Some(error) => (current, Left(error))
          case None        =>
            val last = current.lastOption.map(_.metadata.globalPosition).getOrElse(0L)
            val newEvt = evts.flatten.zipWithIndex.map { case (pending, i) =>
              EventEnvelope(
                EventMetadata(
                  last + i.toLong + 1L,
                  pending.id.getOrElse(UUID.randomUUID()),
                  pending.tags,
                  pending.eventType,
                  pending.isExternal,
                  java.time.Instant.now(),
                  pending.headers,
                ),
                pending.payload,
              )
            }
            (current ++ newEvt, Right(newEvt.toList))
      }.flatMap(_.fold(IO.raiseError, IO.pure))

    def appendUnchecked(evts: List[PendingEvent[A]]*): IO[List[EventEnvelope[A]]] =
      IO.pure(List.empty) // not needed for these tests

    def isCurrent(check: ConsistencyCheck): IO[Boolean] =
      readFrom(0L, check.filter, None).compile
        .fold(ConsistencyCheck.empty(check.filter))((acc, e) => acc.observe(e.metadata))
        .map(_ == check)

    def currentRevision(eventFilter: EventFilter): IO[Long] =
      readFrom(0L, eventFilter, None).compile.toList
        .map(_.lastOption.map(_.metadata.globalPosition).getOrElse(0L))

    def readForProjection(after: ReadCursor, eventFilter: EventFilter, maxEvents: Int): IO[ProjectionRead[A]] =
      ProjectionRead.byPosition(readFrom(after.globalPosition, eventFilter, Some(maxEvents)))

    def cursorAt(globalPosition: Long): IO[ReadCursor] =
      IO.pure(if globalPosition <= 0L then ReadCursor.Start else ReadCursor(0L, globalPosition))

    def readFrom(
      fromPosition: Long,
      eventFilter: EventFilter,
      maxEvents: Option[Int] = None,
    ): Stream[IO, EventEnvelope[A]] =
      Stream.eval(ref.get).flatMap(Stream.emits).filter { env =>
        env.metadata.globalPosition > fromPosition &&
        (eventFilter.tags.isEmpty || env.metadata.tags.exists(eventFilter.tags.contains)) &&
        (eventFilter.eventTypes.isEmpty || eventFilter.eventTypes.contains(env.metadata.eventType))
      }

  // ---------------------------------------------------------------------------
  // Tests
  // ---------------------------------------------------------------------------

  test("run appends the decided events") {
    for
      ref                            <- Ref.of[IO, Vector[EventEnvelope[TestEvent]]](Vector.empty)
      given EventStore[IO, TestEvent] = InMemoryStore(ref)
      _                              <- TestHandler.run[IO](CreateItem("x"))
      stored                         <- ref.get
    yield expect(stored.size == 1 && stored.head.payload == ItemCreated("x"))
  }

  test("run reads current state before deciding") {
    for
      ref                            <- Ref.of[IO, Vector[EventEnvelope[TestEvent]]](Vector.empty)
      given EventStore[IO, TestEvent] = InMemoryStore(ref)
      _                              <- TestHandler.run[IO](CreateItem("x"))
      _                              <- TestHandler.run[IO](RenameItem("x", "renamed"))
      stored                         <- ref.get
    yield expect(stored.size == 2 && stored.last.payload == ItemRenamed("x", "renamed"))
  }

  test("run retries on IndexConflictException up to maxRetries") {
    for
      attemptsRef  <- Ref.of[IO, Int](0)
      storeRef     <- Ref.of[IO, Vector[EventEnvelope[TestEvent]]](Vector.empty)
      conflictStore = new EventStore[IO, TestEvent]:
                        def append(
                          check: ConsistencyCheck,
                          evts: List[PendingEvent[TestEvent]]*,
                        ): IO[List[EventEnvelope[TestEvent]]] =
                          attemptsRef.update(_ + 1) *> IO.raiseError(IndexConflictException(0L, 1L))
                        def appendUnchecked(
                          evts: List[PendingEvent[TestEvent]]*,
                        ): IO[List[EventEnvelope[TestEvent]]] =
                          IO.pure(List.empty)
                        def isCurrent(check: ConsistencyCheck): IO[Boolean] =
                          readFrom(0L, check.filter, None).compile
                            .fold(ConsistencyCheck.empty(check.filter))((acc, e) => acc.observe(e.metadata))
                            .map(_ == check)

                        def currentRevision(eventFilter: EventFilter): IO[Long] =
                          readFrom(0L, eventFilter, None).compile.toList
                            .map(_.lastOption.map(_.metadata.globalPosition).getOrElse(0L))

                        def readForProjection(
                          after: ReadCursor,
                          eventFilter: EventFilter,
                          maxEvents: Int,
                        ): IO[ProjectionRead[TestEvent]] =
                          ProjectionRead.byPosition(readFrom(after.globalPosition, eventFilter, Some(maxEvents)))

                        def cursorAt(globalPosition: Long): IO[ReadCursor] =
                          IO.pure(if globalPosition <= 0L then ReadCursor.Start else ReadCursor(0L, globalPosition))

                        def readFrom(
                          fp: Long,
                          ef: EventFilter,
                          maxEvents: Option[Int] = None,
                        ): Stream[IO, EventEnvelope[TestEvent]] =
                          Stream.eval(storeRef.get).flatMap(Stream.emits)
      given EventStore[IO, TestEvent] = conflictStore
      retryHandler                    = new CommandHandler[TestCmd, Option[String], TestEvent]:
                       def tags(cmd: TestCmd) = Set(Tag("item", "x"))
                       def initial = None
                       def evolve(cmd: TestCmd, state: Option[String], ev: TestEvent) = state
                       def validate(state: Option[String], cmd: TestCmd) = Right(())
                       def decide(state: Option[String], cmd: TestCmd) = List((Set.empty, ItemCreated("x")))
                       override def maxRetries = 2
      result   <- retryHandler.run[IO](CreateItem("x")).attempt
      attempts <- attemptsRef.get
    yield expect(result.isLeft && attempts == 3) // 1 initial + 2 retries
  }
