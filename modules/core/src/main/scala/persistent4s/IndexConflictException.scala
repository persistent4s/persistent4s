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

/** The first tag whose last matching position differs from the position observed by the command.
  *
  * @param expectedIndex
  *   the position observed during replay, or zero for an empty history
  * @param actualIndex
  *   the position found under the append locks
  */
final case class IndexConflictException(
  expectedIndex: Long,
  actualIndex: Long,
) extends RuntimeException(
      s"Index conflict: expected $expectedIndex, actual $actualIndex",
    )
    with Persistent4sFailure
