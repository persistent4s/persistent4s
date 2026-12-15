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

import scala.annotation.implicitNotFound
import scala.collection.mutable.ListBuffer
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import cats.effect.Concurrent
import cats.syntax.all.*

/** Raised when an emitted event declares a durable scope that the command did not acquire. */
final case class CommandScopeViolation(
  eventType: EventTypeName,
  missingScopes: Set[ScopeId],
) extends IllegalArgumentException(
      s"Event ${eventType.value} uses command scopes that were not acquired: " +
        missingScopes.toList.map(_.value).sorted.mkString(", "),
    )
    with Persistent4sFailure

/** Raised when a high-level command emits an event type that it did not register with `on[Event]`. */
final case class UnregisteredCommandEvent(eventClass: String)
    extends IllegalArgumentException(
      s"No event schema is registered for emitted event $eventClass; declare an on[Event] transition or ignore it",
    )
    with Persistent4sFailure

final private case class EventDescription(
  eventType: EventTypeName,
  version: Int,
  scopes: Set[ScopeId],
)

final private case class RetryableCommandAppendConflict(conflict: IndexConflictException)
    extends RuntimeException(conflict)

/** A typed state transition registered by an [[EventSourcedCommandHandler]]. */
final class CommandEventHandler[C, S, A <: Event] private (
  private[persistent4s] val acceptedEventTypes: Set[EventTypeName],
  private[persistent4s] val version: Int,
  private val acceptsPayload: A => Boolean,
  private val describePayload: A => Option[EventDescription],
  private val run: (C, S, A) => S,
):

  private[persistent4s] def accepts(event: A): Boolean =
    acceptsPayload(event)

  private[persistent4s] def describe(event: A): Option[EventDescription] =
    describePayload(event)

  private[persistent4s] def evolve(command: C, state: S, event: A): S =
    run(command, state, event)

object CommandEventHandler:

  private[persistent4s] def make[C, S, A <: Event, E <: A](
    accepts: (C, E) => Boolean,
    transition: (S, C, E) => S,
  )(using classTag: ClassTag[E], schema: EventSchema[E]): CommandEventHandler[C, S, A] =
    new CommandEventHandler[C, S, A](
      schema.acceptedEventTypes,
      schema.version,
      event => classTag.unapply(event).isDefined,
      event =>
        classTag
          .unapply(event)
          .map(typed => EventDescription(schema.eventType, schema.version, schema.resolveScopes(typed))),
      (command, state, event) =>
        classTag.unapply(event) match
          case Some(typedEvent) if accepts(command, typedEvent) => transition(state, command, typedEvent)
          case Some(_)                                          => state
          case None                                             =>
            throw EventPayloadTypeMismatch(
              schema.eventType,
              classTag.runtimeClass.getName,
              event.getClass.getName,
            ),
    )

final private case class CommandScopeResolver[C](
  name: String,
  resolve: C => List[ScopeId],
)

final private case class ResolvedCommandSelection(
  scopes: List[ScopeId],
  tags: Set[Tag],
  scopeBased: Boolean,
)

final private case class CommandEmission[A <: Event](
  explicitTags: Option[Set[Tag]],
  event: A,
)

final private case class CommandSnapshotDefinition[C, S](
  id: SnapshotId,
  version: Int,
  every: Int,
  failureMode: SnapshotFailureMode,
  key: (C, ResolvedCommandSelection) => String,
  codec: SnapshotCodec[S],
)

/** The immutable definition collected by an [[EventSourcedCommandHandler.handler]] block. */
final class CommandBehavior[C, S, A <: Event, R] private[persistent4s] (
  private[persistent4s] val initial: S,
  private val resolveLegacyTags: Option[C => Set[Tag]],
  private val scopes: List[CommandScopeResolver[C]],
  private val handlers: List[CommandEventHandler[C, S, A]],
  private val rejection: PartialFunction[(S, C), R],
  private val emitEvents: (S, C) => List[CommandEmission[A]],
  private[persistent4s] val snapshot: Option[CommandSnapshotDefinition[C, S]],
):

  private lazy val byType: Map[EventTypeName, CommandEventHandler[C, S, A]] =
    handlers.flatMap(handler => handler.acceptedEventTypes.toList.map(_ -> handler)).toMap

  private[persistent4s] val eventTypes: Set[EventTypeName] = byType.keySet

  private[persistent4s] val eventSchemas: Set[EventStorageSchema] =
    handlers.flatMap(handler => handler.acceptedEventTypes.map(EventStorageSchema(_, handler.version))).toSet

  private[persistent4s] val scopeNames: Set[String] = scopes.map(_.name).toSet

  private[persistent4s] def selection(command: C): ResolvedCommandSelection =
    if scopes.nonEmpty then
      val resolved = scopes.flatMap(_.resolve(command)).distinct
      require(resolved.nonEmpty, "Command behavior resolved no scope keys")
      ResolvedCommandSelection(resolved, resolved.iterator.map(_.toTag).toSet, scopeBased = true)
    else ResolvedCommandSelection(Nil, resolveLegacyTags.fold(Set.empty[Tag])(_(command)), scopeBased = false)

  private[persistent4s] def evolve(command: C, state: S, event: A): S =
    handlers.find(_.accepts(event)).fold(state)(_.evolve(command, state, event))

  private[persistent4s] def evolve(command: C, state: S, event: EventEnvelope[A]): S =
    byType.get(event.metadata.eventType).fold(state)(_.evolve(command, state, event.payload))

  private[persistent4s] def validate(state: S, command: C): Either[R, Unit] =
    rejection.lift((state, command)).toLeft(())

  private[persistent4s] def describe(event: A): EventDescription =
    handlers.iterator.flatMap(_.describe(event)).nextOption().getOrElse {
      throw UnregisteredCommandEvent(event.getClass.getName)
    }

  private[persistent4s] def decide(
    state: S,
    command: C,
    selection: ResolvedCommandSelection,
  ): List[(Set[Tag], A)] =
    emitEvents(state, command).map { emission =>
      val description = describe(emission.event)
      val eventScopeTags = description.scopes.map(_.toTag)
      val missingScopes = description.scopes.filterNot(scope => selection.scopes.contains(scope))
      if missingScopes.nonEmpty then throw CommandScopeViolation(description.eventType, missingScopes)

      val tags = emission.explicitTags.getOrElse {
        if eventScopeTags.nonEmpty then eventScopeTags else selection.tags
      }
      val missingEventTags = eventScopeTags.filterNot(tags.contains)
      if missingEventTags.nonEmpty then
        throw CommandScopeViolation(description.eventType, description.scopes.filter(s => missingEventTags(s.toTag)))

      tags -> emission.event
    }

/** The registration context supplied inside an [[EventSourcedCommandHandler.handler]] block. */
@implicitNotFound("Command behavior must be declared inside `handler(initial): ...`")
final class CommandBehaviorCollector[C, S, A <: Event, R] private[persistent4s] ():

  private val eventHandlers = ListBuffer.empty[CommandEventHandler[C, S, A]]

  private val commandScopes = ListBuffer.empty[CommandScopeResolver[C]]

  private var resolveTags: Option[C => Set[Tag]] = None

  private var rejection: PartialFunction[(S, C), R] = PartialFunction.empty

  private var emitEvents: Option[(S, C) => List[CommandEmission[A]]] = None

  private var snapshotDefinition: Option[CommandSnapshotDefinition[C, S]] = None

  private[persistent4s] def add(handler: CommandEventHandler[C, S, A]): Unit =
    eventHandlers += handler

  private[persistent4s] def setTags(resolve: C => Set[Tag]): Unit =
    require(resolveTags.isEmpty, "Command behavior must declare legacy tags exactly once")
    require(commandScopes.isEmpty, "Use either typed scopes or legacy tags, not both")
    resolveTags = Some(resolve)

  private[persistent4s] def addScope[K](scope: Scope[K], key: C => K): Unit =
    addScopes(scope, command => key(command) :: Nil)

  private[persistent4s] def addScopes[K](scope: Scope[K], keys: C => IterableOnce[K]): Unit =
    require(resolveTags.isEmpty, "Use either typed scopes or legacy tags, not both")
    require(!commandScopes.exists(_.name == scope.name), s"Command behavior already declares scope ${scope.name}")
    commandScopes += CommandScopeResolver(
      scope.name,
      command => keys(command).iterator.map(scope(_)).toList.distinct,
    )

  private[persistent4s] def resolveScopes[K](scope: Scope[K], command: C): Set[ScopeId] =
    resolveScopes(scope.name, command)

  private[persistent4s] def resolveScopes(scopeName: String, command: C): Set[ScopeId] =
    commandScopes
      .find(_.name == scopeName)
      .map(_.resolve(command).toSet)
      .getOrElse(throw new IllegalArgumentException(s"Command behavior does not declare scope $scopeName"))

  private[persistent4s] def hasScope(name: String): Boolean =
    commandScopes.exists(_.name == name)

  private[persistent4s] def hasTypedScopes: Boolean =
    commandScopes.nonEmpty

  private[persistent4s] def hasLegacyTags: Boolean =
    resolveTags.nonEmpty

  private[persistent4s] def sharedScopeNames[E](schema: EventSchema[E]): Set[String] =
    commandScopes.iterator.map(_.name).toSet.intersect(schema.scopeNames)

  private[persistent4s] def addRejection(rule: PartialFunction[(S, C), R]): Unit =
    rejection = rejection.orElse(rule)

  private[persistent4s] def setEmitter(emit: (S, C) => List[CommandEmission[A]]): Unit =
    require(emitEvents.isEmpty, "Command behavior must declare one emitter")
    emitEvents = Some(emit)

  private[persistent4s] def setSnapshot(definition: CommandSnapshotDefinition[C, S]): Unit =
    require(snapshotDefinition.isEmpty, "Command behavior must declare at most one snapshot policy")
    snapshotDefinition = Some(definition)

  private[persistent4s] def result(initial: S): CommandBehavior[C, S, A, R] =
    val allHandlers = eventHandlers.toList
    require(allHandlers.nonEmpty, "Command behavior must declare at least one event handler")
    require(commandScopes.nonEmpty || resolveTags.nonEmpty, "Command behavior must declare at least one scope")

    val duplicateEventTypes =
      allHandlers
        .flatMap(handler => handler.acceptedEventTypes.toList.map(_ -> handler))
        .groupBy(_._1)
        .collect { case (eventType, _ :: _ :: _) => eventType.value }
        .toList
        .sorted
    require(duplicateEventTypes.isEmpty, s"Duplicate command event handlers: ${duplicateEventTypes.mkString(", ")}")

    new CommandBehavior(
      initial, resolveTags, commandScopes.toList, allHandlers, rejection,
      emitEvents.getOrElse(throw new IllegalArgumentException("Command behavior must declare an emitter")),
      snapshotDefinition,
    )

/** The staged definition returned by [[EventSourcedCommandHandler.on]]. Event selection is fail-closed: when the
  * command and event share exactly one typed scope, that scope is matched automatically; when they share none, the
  * handler must opt in with [[allEvents]]; and when they share several, it must choose with [[within]] or
  * [[withinAll]].
  */
final class CommandEventHandlerDefinition[C, S, A <: Event, R, E <: A] private[persistent4s] (
  collector: CommandBehaviorCollector[C, S, A, R],
  accepts: (C, E) => Boolean = (_: C, _: E) => true,
  explicitScopes: Set[String] = Set.empty,
  acceptsAllEvents: Boolean = false,
)(using classTag: ClassTag[E], schema: EventSchema[E]):

  private def updated(
    nextAccepts: (C, E) => Boolean = accepts,
    nextExplicitScopes: Set[String] = explicitScopes,
    nextAcceptsAllEvents: Boolean = acceptsAllEvents,
  ): CommandEventHandlerDefinition[C, S, A, R, E] =
    new CommandEventHandlerDefinition(collector, nextAccepts, nextExplicitScopes, nextAcceptsAllEvents)

  /** Apply this transition only when `predicate` holds. Chained predicates are combined with `&&`. */
  def when(predicate: (C, E) => Boolean): CommandEventHandlerDefinition[C, S, A, R, E] =
    updated(nextAccepts = (command, event) => accepts(command, event) && predicate(command, event))

  /** Apply this transition when a key derived from the command equals a key derived from the event. */
  def matching[K](commandKey: C => K, eventKey: E => K): CommandEventHandlerDefinition[C, S, A, R, E] =
    when((command, event) => commandKey(command) == eventKey(event))

  /** Apply this transition only to the event history selected by the command's typed `scope`. The corresponding event
    * key comes from `EventSchema[E].scopedBy(scope)(...)`, so it is declared only once.
    */
  def within[K](scope: Scope[K]): CommandEventHandlerDefinition[C, S, A, R, E] =
    require(!acceptsAllEvents, "Cannot combine allEvents with within")
    require(collector.hasScope(scope.name), s"Command behavior must declare scope ${scope.name} before using within")
    require(
      schema.scopeNames.contains(scope.name),
      s"Event ${schema.eventType.value} does not declare scope ${scope.name}",
    )
    updated(
      nextAccepts = (command, event) =>
        accepts(command, event) &&
          schema.resolveScopeIds(scope, event).exists(collector.resolveScopes(scope, command).contains),
      nextExplicitScopes = explicitScopes + scope.name,
    )

  /** Match every typed scope shared by this command and event. Use this when matching all shared scopes is deliberate;
    * ambiguous multi-scope handlers are otherwise rejected.
    */
  def withinAll: CommandEventHandlerDefinition[C, S, A, R, E] =
    require(!acceptsAllEvents, "Cannot combine allEvents with withinAll")
    require(explicitScopes.isEmpty, "Declare either individual within scopes or withinAll, not both")
    val shared = collector.sharedScopeNames(schema)
    require(
      shared.nonEmpty,
      s"Event ${schema.eventType.value} shares no typed scope with this command; use allEvents to accept it explicitly",
    )
    updated(
      nextAccepts = (command, event) =>
        accepts(command, event) && shared.forall { scopeName =>
          schema.resolveScopeIds(scopeName, event).exists(collector.resolveScopes(scopeName, command).contains)
        },
      nextExplicitScopes = shared,
    )

  /** Deliberately accept this event from the command's complete selected history without scope-key matching. This is
    * required for an event that shares no typed scope with the command.
    */
  def allEvents: CommandEventHandlerDefinition[C, S, A, R, E] =
    require(explicitScopes.isEmpty, "Cannot combine within scopes with allEvents")
    updated(nextAcceptsAllEvents = true)

  /** Evolve state without inspecting the command or event. */
  def evolve(transition: S => S): Unit =
    evolve((state: S, _: E) => transition(state))

  /** Evolve state using the typed event. */
  def evolve(transition: (S, E) => S): Unit =
    evolve((state: S, _: C, event: E) => transition(state, event))

  /** Evolve state using the current state, command and typed event. */
  def evolve(transition: (S, C, E) => S): Unit =
    collector.add(CommandEventHandler.make(resolveScopeSelection, transition))

  /** Include this event type in replay while leaving state unchanged. */
  def ignore: Unit =
    evolve(identity[S])

  private def resolveScopeSelection: (C, E) => Boolean =
    if acceptsAllEvents || explicitScopes.nonEmpty || collector.hasLegacyTags then accepts
    else if !collector.hasTypedScopes then
      throw new IllegalArgumentException(
        s"Command behavior must declare at least one scope before on[${schema.eventType.value}]",
      )
    else
      collector.sharedScopeNames(schema).toList.sorted match
        case scopeName :: Nil =>
          (command, event) =>
            accepts(command, event) &&
              schema.resolveScopeIds(scopeName, event).exists(collector.resolveScopes(scopeName, command).contains)
        case Nil =>
          throw new IllegalArgumentException(
            s"Event ${schema.eventType.value} shares no typed scope with this command; " +
              "declare allEvents to accept it explicitly",
          )
        case scopeNames =>
          throw new IllegalArgumentException(
            s"Event ${schema.eventType.value} shares multiple command scopes " +
              s"(${scopeNames.mkString(", ")}); declare within(scope) or withinAll explicitly",
          )

/** A command handler described by one typed behavior block. Domain rejections are returned as `Left[R]`; storage,
  * decoding, callback and exhausted concurrency failures remain failures in `F`.
  */
trait EventSourcedCommandHandler[C, S, A <: Event, R]:

  /** The stable command definition. Build it with [[handler]]. */
  protected val behavior: CommandBehavior[C, S, A, R]

  /** Set to `true` only for legacy tag-based handlers that deliberately need every event type. Typed scope handlers
    * always read every event in their scopes so concurrency revisions are independent from reducer filters.
    */
  protected def readAllEventTypes: Boolean = false

  /** Maximum number of retry attempts after an optimistic concurrency conflict. */
  protected def maxRetries: Int = 3

  /** Collect one command's scopes, state transitions, rejection rules, optional snapshot and event emission. */
  final protected def handler(
    initial: S,
  )(declare: CommandBehaviorCollector[C, S, A, R] ?=> Unit): CommandBehavior[C, S, A, R] =
    given collector: CommandBehaviorCollector[C, S, A, R] = new CommandBehaviorCollector
    declare
    collector.result(initial)

  /** Declare one typed history and concurrency scope. Call repeatedly for multi-scope commands. */
  final protected def scope[K](definition: Scope[K])(key: C => K)(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.addScope(definition, key)

  /** Acquire several keys from the same typed scope, for example both accounts participating in a transfer. */
  final protected def scopeMany[K](definition: Scope[K])(keys: C => IterableOnce[K])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.addScopes(definition, keys)

  /** Legacy escape hatch. New handlers should use [[scope]] so consistency boundaries have one stable typed definition. */
  final protected def tags(resolve: C => Set[Tag])(using collector: CommandBehaviorCollector[C, S, A, R]): Unit =
    collector.setTags(resolve)

  /** Start a typed state transition declaration. Events use a class-name schema unless a custom one is provided. A
    * single typed scope shared by the command and event is matched automatically. No shared scope requires an explicit
    * `.allEvents`, while multiple shared scopes require `.within(scope)` or `.withinAll`.
    */
  final protected def on[E <: A: ClassTag: EventSchema: ConcreteEvent](using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): CommandEventHandlerDefinition[C, S, A, R, E] =
    new CommandEventHandlerDefinition(collector)

  /** Reject the first matching state/command combination with a typed domain error. */
  final protected def reject(rule: PartialFunction[(S, C), R])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.addRejection(rule)

  /** Cache caught-up command state every `every` replayed events. Snapshot state formats are versioned independently
    * from event formats. Increment `version` whenever state, its codec, reducer logic, matching predicates or scope-key
    * encoding changes. The default key is the command's canonical set of resolved scopes, and cache failures are
    * best-effort unless [[SnapshotFailureMode.Strict]] is selected.
    */
  final protected def snapshot(
    id: String,
  )(using collector: CommandBehaviorCollector[C, S, A, R], codec: SnapshotCodec[S]): Unit =
    snapshot(SnapshotId(id))

  final protected def snapshot(
    id: SnapshotId,
    version: Int = 1,
    every: Int = 100,
    failureMode: SnapshotFailureMode = SnapshotFailureMode.BestEffort,
  )(using collector: CommandBehaviorCollector[C, S, A, R], codec: SnapshotCodec[S]): Unit =
    snapshotBy(id, version, every, failureMode)((_, selection) => canonical(selection.tags.map(_.value)))

  /** Configure a snapshot with an explicit key for state that depends on command fields beyond its scopes. */
  final protected def snapshotBy(
    id: SnapshotId,
    version: Int = 1,
    every: Int = 100,
    failureMode: SnapshotFailureMode = SnapshotFailureMode.BestEffort,
  )(
    key: C => String,
  )(using collector: CommandBehaviorCollector[C, S, A, R], codec: SnapshotCodec[S]): Unit =
    snapshotBy(id, version, every, failureMode)((command, _) => key(command))

  private def snapshotBy(
    id: SnapshotId,
    version: Int,
    every: Int,
    failureMode: SnapshotFailureMode,
  )(
    key: (C, ResolvedCommandSelection) => String,
  )(using collector: CommandBehaviorCollector[C, S, A, R], codec: SnapshotCodec[S]): Unit =
    require(version >= 1, "Snapshot version must be at least 1")
    require(every >= 1, "Snapshot frequency must be at least 1")
    collector.setSnapshot(CommandSnapshotDefinition(id, version, every, failureMode, key, codec))

  /** Emit one event. Its tags are derived from its declared event scopes, falling back to all command scopes. */
  final protected def emit(event: C => A)(using collector: CommandBehaviorCollector[C, S, A, R]): Unit =
    emit((_: S, command: C) => event(command))

  /** Emit one event using the state and command. */
  final protected def emit(event: (S, C) => A)(using collector: CommandBehaviorCollector[C, S, A, R]): Unit =
    collector.setEmitter((state, command) => CommandEmission(None, event(state, command)) :: Nil)

  /** Emit several events using their declared event scopes. */
  final protected def emitMany(events: C => IterableOnce[A])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    emitMany((_: S, command: C) => events(command))

  /** Emit several events using the state and command. */
  final protected def emitMany(events: (S, C) => IterableOnce[A])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.setEmitter((state, command) =>
      events(state, command).iterator.map(event => CommandEmission(None, event)).toList,
    )

  /** Emit one event with explicit additional/query tags. Every durable event scope must still be present. */
  final protected def emitTagged(event: C => (Set[Tag], A))(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    emitTagged((_: S, command: C) => event(command))

  /** Emit one explicitly tagged event using the state and command. */
  final protected def emitTagged(event: (S, C) => (Set[Tag], A))(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.setEmitter((state, command) =>
      val (tags, emitted) = event(state, command)
      CommandEmission(Some(tags), emitted) :: Nil,
    )

  /** Emit several independently tagged events. */
  final protected def emitManyTagged(events: C => IterableOnce[(Set[Tag], A)])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    emitManyTagged((_: S, command: C) => events(command))

  /** Emit several independently tagged events using the state and command. */
  final protected def emitManyTagged(events: (S, C) => IterableOnce[(Set[Tag], A)])(using
    collector: CommandBehaviorCollector[C, S, A, R],
  ): Unit =
    collector.setEmitter((state, command) =>
      events(state, command).iterator.map((tags, event) => CommandEmission(Some(tags), event)).toList,
    )

  final def eventTypes: Set[EventTypeName] = behavior.eventTypes

  final def initial: S = behavior.initial

  final def scopes(command: C): Set[ScopeId] = behavior.selection(command).scopes.toSet

  final def tags(command: C): Set[Tag] = behavior.selection(command).tags

  final def evolve(command: C, state: S, event: A): S = behavior.evolve(command, state, event)

  final def validate(state: S, command: C): Either[R, Unit] = behavior.validate(state, command)

  final def decide(state: S, command: C): List[(Set[Tag], A)] =
    behavior.decide(state, command, behavior.selection(command))

  /** Execute a command. Expected domain failures are `Left`; infrastructure failures remain failed effects. */
  final def run[F[_]: Concurrent](command: C)(using
    runtime: CommandRuntime[F, A],
  ): F[Either[R, List[EventEnvelope[A]]]] =
    suspend(behavior.selection(command)).flatMap(selection => runWithRetry(command, selection, maxRetries, None))

  /** [[run]] plus the messages an accepted command causes, appended and enqueued in one transaction, so an event and
    * the message it causes become visible together or not at all.
    *
    * `messages` is consulted only when the command is accepted: a message that announces a change must not leave when
    * the change did not happen, so a rejection enqueues nothing and comes back as a `Left`, exactly as with [[run]]. It
    * receives the events about to be appended, which is an empty list when the command decided nothing changes — the
    * case of a redelivered request that was already honoured. To answer a saga, including when refusing, use
    * [[runAnswering]].
    *
    * Returning `Left` from `messages` aborts everything: no events are appended and no messages are enqueued, and the
    * error is raised. It is there because messages have to be serialized, and a pure function has no other way to
    * report that it could not.
    *
    * Reads, snapshots and the schema check use `runtime` exactly as [[run]] does; only the append goes through `store`,
    * because the instrumented store an application usually provides as its runtime cannot enqueue messages.
    *
    * @param command
    *   requested change
    * @param messages
    *   the messages to enqueue, from the state the command was decided on and the events it decided
    * @return
    *   the rejection, or the appended events
    */
  final def runWithMessages[F[_]: Concurrent](command: C)(
    messages: (S, C, List[A]) => Either[Throwable, List[OutgoingMessage]],
  )(using
    runtime: CommandRuntime[F, A],
    store: TransactionalMessages[F, A],
  ): F[Either[R, List[EventEnvelope[A]]]] =
    runEnqueuing(command)((state, command, outcome) =>
      outcome.fold(_ => Right(Nil), events => messages(state, command, events)),
    )

  /** Runs a command that arrived as a saga request and answers it in the transaction that appends its events.
    *
    * Unlike [[runWithMessages]], `reply` is consulted on a rejection too, and its answer is committed on its own, with
    * no events: a refusal the asking saga never hears about costs it its whole deadline to discover, and leaves it
    * unable to tell a refusal from a partner that has died. The reply is addressed from `request`, so the handler never
    * touches [[SagaHeaders]]. Nothing is sent when `reply` returns `None`, or when the request nominated nowhere to
    * answer — a command sent by something that is not a saga, which [[SagaParticipant]] has already warned about.
    *
    * @param request
    *   the request being answered, as [[SagaParticipant]] hands it to the route
    * @param command
    *   the command decoded from the request
    * @param reply
    *   what to answer, from the state the command was decided on and its outcome
    * @return
    *   the rejection, already answered, or the appended events
    */
  final def runAnswering[F[_]: Concurrent](request: RequestContext, command: C)(
    reply: (S, C, Either[R, List[A]]) => Option[PendingReply],
  )(using
    runtime: CommandRuntime[F, A],
    store: TransactionalMessages[F, A],
  ): F[Either[R, List[EventEnvelope[A]]]] =
    runEnqueuing(command)((state, command, outcome) => SagaHeaders.answer(request, reply(state, command, outcome)))

  /** Runs a command and waits for its saved events to reach the configured projection.
    *
    * @param command
    *   requested change
    * @return
    *   the rejection or saved events, after the projection catches up
    */
  final def runSync[F[_]: Concurrent](command: C)(using
    runtime: SyncCommandRuntime[F, A],
  ): F[Either[R, List[EventEnvelope[A]]]] =
    runtime.execute(this, command)

  /** Execute a command and translate only its typed domain rejection into an application error. Existing failed effects
    * (storage, decoding and concurrency failures) pass through unchanged.
    */
  final def runOrRaise[F[_]: Concurrent](command: C)(mapRejection: R => Throwable)(using
    runtime: CommandRuntime[F, A],
  ): F[List[EventEnvelope[A]]] =
    run(command).flatMap(_.leftMap(mapRejection).liftTo[F])

  final private case class Replay(state: S, check: ConsistencyCheck, eventCount: Long):

    def globalPosition: Long = check.revisions.valuesIterator.max

  /** Where [[runWithMessages]] and [[runAnswering]] append, and what they enqueue for each outcome. */
  final private case class Messaging[F[_]](
    store: TransactionalMessages[F, A],
    outgoing: (S, C, Either[R, List[A]]) => Either[Throwable, List[OutgoingMessage]],
  )

  private def runEnqueuing[F[_]: Concurrent](command: C)(
    outgoing: (S, C, Either[R, List[A]]) => Either[Throwable, List[OutgoingMessage]],
  )(using runtime: CommandRuntime[F, A], store: TransactionalMessages[F, A]): F[Either[R, List[EventEnvelope[A]]]] =
    suspend(behavior.selection(command)).flatMap(selection =>
      runWithRetry(command, selection, maxRetries, Some(Messaging(store, outgoing))),
    )

  private def runWithRetry[F[_]: Concurrent](
    command: C,
    selection: ResolvedCommandSelection,
    retriesLeft: Int,
    messaging: Option[Messaging[F]],
  )(using runtime: CommandRuntime[F, A]): F[Either[R, List[EventEnvelope[A]]]] =
    attempt(command, selection, messaging).handleErrorWith {
      case RetryableCommandAppendConflict(_) if retriesLeft > 0 =>
        runWithRetry(command, selection, retriesLeft - 1, messaging)
      case RetryableCommandAppendConflict(conflict) =>
        Concurrent[F].raiseError(conflict)
      case error => Concurrent[F].raiseError(error)
    }

  private def attempt[F[_]: Concurrent](
    command: C,
    selection: ResolvedCommandSelection,
    messaging: Option[Messaging[F]],
  )(using runtime: CommandRuntime[F, A]): F[Either[R, List[EventEnvelope[A]]]] =
    val readEventTypes =
      if selection.scopeBased || readAllEventTypes then Set.empty[EventTypeName]
      else behavior.eventTypes
    val filter = EventFilter(readEventTypes, selection.tags)
    val fingerprint = filterFingerprint(behavior.eventSchemas, filter)

    for
      empty    <- suspend(ConsistencyCheck.empty(filter))
      start    <- loadSnapshot(command, selection, empty, fingerprint)
      replayed <- runtime.eventStore.readFrom(start.globalPosition, filter).compile.fold(start) { (replay, event) =>
                    Replay(
                      behavior.evolve(command, replay.state, event),
                      replay.check.observe(event.metadata),
                      replay.eventCount + 1L,
                    )
                  }
      state       = replayed.state
      check       = replayed.check
      _          <- saveSnapshotIfDue(command, selection, fingerprint, start.eventCount, replayed)
      validation <- suspend(behavior.validate(state, command))
      result     <- validation match
                  case Left(rejection) =>
                    messaging match
                      case None            => Concurrent[F].pure(Left(rejection))
                      case Some(messaging) =>
                        // Only a saga's answer to the refusal can be here. No events, so there is no local invariant
                        // to protect: the store enqueues it on its own, without a conflict check.
                        for
                          answer <- suspend(messaging.outgoing(state, command, Left(rejection))).rethrow
                          _      <- Concurrent[F].whenA(answer.nonEmpty)(
                                 messaging.store.appendWithMessages(check, answer),
                               )
                        yield Left(rejection)
                  case Right(_) =>
                    for
                      decided <- suspend(behavior.decide(state, command, selection))
                      events  <- suspend(
                                  decided.map { (tags, event) =>
                                    val description = behavior.describe(event)
                                    val declared = EventStorageSchema(description.eventType, description.version)
                                    runtime.eventStore.storageSchema(event).foreach { storage =>
                                      if storage != declared then
                                        throw EventSchemaMismatch(declared, storage, event.getClass.getName)
                                    }
                                    PendingEvent(payload = event, tags = tags, eventType = description.eventType,
                                      isExternal = false, id = None, headers = Map.empty)
                                  },
                                )
                      append = messaging match
                                 case None            => runtime.eventStore.append(check, events)
                                 case Some(messaging) =>
                                   suspend(messaging.outgoing(state, command, Right(decided.map(_._2)))).rethrow
                                     .flatMap(outgoing => messaging.store.appendWithMessages(check, outgoing, events))
                      appended <- append.adaptError { case conflict: IndexConflictException =>
                                    RetryableCommandAppendConflict(conflict)
                                  }
                    yield Right(appended)
    yield result

  private def loadSnapshot[F[_]: Concurrent](
    command: C,
    selection: ResolvedCommandSelection,
    empty: ConsistencyCheck,
    fingerprint: String,
  )(using runtime: CommandRuntime[F, A]): F[Replay] =
    val cold = Replay(behavior.initial, empty, 0L)
    val filter = empty.filter

    (behavior.snapshot, runtime.snapshots) match
      case (Some(definition), Some(store)) =>
        val load =
          suspend(definition.key(command, selection)).flatMap { key =>
            store.load(definition.id, key, definition.version).flatMap {
              case Some(snapshot) =>
                val revisions = snapshot.scopeRevisions.filter { positions =>
                  snapshot.filterFingerprint == fingerprint && snapshot.eventCount > 0L &&
                  positions.keySet == filter.tags.map(_.value) && positions.values.forall(_ >= 0L) &&
                  positions.valuesIterator.max == snapshot.globalPosition && snapshot.globalPosition > 0L
                }
                def discard = store.delete(definition.id, key, definition.version).as(cold)
                revisions match
                  case None            => discard
                  case Some(positions) =>
                    runtime.eventStore.currentRevision(filter).flatMap { latest =>
                      if snapshot.globalPosition > latest then discard
                      else
                        definition.codec.decode(snapshot.payload) match
                          case Left(_)      => discard
                          case Right(state) =>
                            val check =
                              empty.copy(revisions = filter.tags.iterator.map(t => t -> positions(t.value)).toMap)
                            Concurrent[F].pure(Replay(state, check, snapshot.eventCount))
                    }
              case None => Concurrent[F].pure(cold)
            }
          }

        definition.failureMode match
          case SnapshotFailureMode.BestEffort => load.handleError(_ => cold)
          case SnapshotFailureMode.Strict     => load
      case _ => Concurrent[F].pure(cold)

  private def saveSnapshotIfDue[F[_]: Concurrent](
    command: C,
    selection: ResolvedCommandSelection,
    fingerprint: String,
    previousCount: Long,
    replay: Replay,
  )(using runtime: CommandRuntime[F, A]): F[Unit] =
    (behavior.snapshot, runtime.snapshots) match
      case (Some(definition), Some(store))
          if replay.eventCount > 0 && replay.eventCount / definition.every > previousCount / definition.every =>
        // Validate before caching even on rejection or no-op. After the locks are released, any future
        // matching write will have a higher position. A stale replay is never a safe snapshot prefix.
        val save = runtime.eventStore.isCurrent(replay.check).flatMap {
          case false => Concurrent[F].unit
          case true  =>
            val positions = replay.check.revisions.map { case (tag, position) => tag.value -> position }
            for
              payload <- suspend(definition.codec.encode(replay.state))
              key     <- suspend(definition.key(command, selection))
              _       <-
                store.save(
                  definition.id,
                  key,
                  definition.version,
                  StoredCommandSnapshot(replay.globalPosition, replay.eventCount, fingerprint, payload, Some(positions)),
                )
            yield ()
        }

        definition.failureMode match
          case SnapshotFailureMode.BestEffort => save.handleError(_ => ())
          case SnapshotFailureMode.Strict     => save
      case _ => Concurrent[F].unit

  private def filterFingerprint(eventSchemas: Set[EventStorageSchema], filter: EventFilter): String =
    val eventTypes = canonical(eventSchemas.map(schema => s"${schema.eventType.value}@${schema.version}"))
    val tags = canonical(filter.tags.map(_.value))
    val selected = canonical(filter.eventTypes.map(_.value))
    s"v2;events=$eventTypes;scopes=$tags;types=$selected"

  private def suspend[F[_]: Concurrent, B](value: => B): F[B] =
    try Concurrent[F].pure(value)
    catch case NonFatal(error) => Concurrent[F].raiseError(error)

  private def canonical(values: Iterable[String]): String =
    EventSourcedCommandHandler.canonical(values)

object EventSourcedCommandHandler:

  private[persistent4s] def canonical(values: Iterable[String]): String =
    values.toList.sorted.map(value => s"${value.length}:$value").mkString("|")
