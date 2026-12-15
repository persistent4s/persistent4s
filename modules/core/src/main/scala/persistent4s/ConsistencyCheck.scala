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

/** Positions observed while replaying a command. Each selected tag has its own last matching position, including zero
  * for a tag with no history. Use [[ConsistencyCheck.empty]] and [[observe]] on the same events as the reducer.
  */
final case class ConsistencyCheck(
  revisions: Map[Tag, Long],
  eventTypes: Set[EventTypeName] = Set.empty,
):

  require(revisions.nonEmpty, "Optimistic concurrency requires at least one tag")

  def filter: EventFilter = EventFilter(eventTypes, revisions.keySet)

  /** A single event can advance several selected tags, even when the reducer ignores its payload. */
  def observe(metadata: EventMetadata): ConsistencyCheck =
    if eventTypes.nonEmpty && !eventTypes.contains(metadata.eventType) then this
    else
      val updated = metadata.tags.foldLeft(revisions) { (positions, tag) =>
        positions.get(tag) match
          case Some(previous) if metadata.globalPosition > previous => positions.updated(tag, metadata.globalPosition)
          case _                                                    => positions
      }
      copy(revisions = updated)

  /** Compare every selected tag against a consistent view of the store, stopping on the first difference. */
  def conflict(position: Tag => Long): Option[IndexConflictException] =
    revisions.iterator.map { case (tag, expected) => (expected, position(tag)) }.collectFirst {
      case (expected, actual) if expected != actual => IndexConflictException(expected, actual)
    }

object ConsistencyCheck:

  def empty(filter: EventFilter): ConsistencyCheck =
    ConsistencyCheck(filter.tags.iterator.map(_ -> 0L).toMap, filter.eventTypes)
