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

import cats.effect.Async
import cats.syntax.all.*

import io.circe.syntax.*
import persistent4s.{CommandSnapshotStore, SnapshotId, StoredCommandSnapshot}

import skunk.*
import skunk.codec.all.*
import skunk.circe.codec.all.jsonb
import skunk.implicits.*

/** PostgreSQL-backed command snapshot cache. Older concurrent saves cannot overwrite a newer snapshot position. */
final class PostgresCommandSnapshotStore[F[_]: Async] private[postgres] (
  sessions: PostgresSessions[F],
) extends CommandSnapshotStore[F]:

  private val statements = PostgresCommandSnapshotStore.Statements(sessions.schema)

  import statements.*

  override def load(snapshotId: SnapshotId, key: String, version: Int): F[Option[StoredCommandSnapshot]] =
    sessions.use(_.option(loadQuery)(snapshotId.value *: key *: version *: EmptyTuple))

  override def save(
    snapshotId: SnapshotId,
    key: String,
    version: Int,
    snapshot: StoredCommandSnapshot,
  ): F[Unit] =
    sessions
      .use(
        _.execute(saveCommand)(
          snapshotId.value *:
            key *:
            version *:
            snapshot.globalPosition *:
            snapshot.eventCount *:
            snapshot.filterFingerprint *:
            snapshot.payload *:
            snapshot.scopeRevisions *:
            EmptyTuple,
        ),
      )
      .void

  override def delete(snapshotId: SnapshotId, key: String, version: Int): F[Unit] =
    sessions.use(_.execute(deleteCommand)(snapshotId.value *: key *: version *: EmptyTuple)).void

object PostgresCommandSnapshotStore:

  final private[postgres] class Statements(schema: PostgresSchema):

    private val revisions = jsonb
      .eimap[Map[String, Long]](
        _.as[Map[String, Long]].left.map(_.getMessage),
      )(_.asJson)
      .opt

    val loadQuery: Query[String *: String *: Int *: EmptyTuple, StoredCommandSnapshot] =
      sql"""
        SELECT global_position, event_count, filter_fingerprint, payload, scope_revisions
        FROM #${schema.commandSnapshots}
        WHERE snapshot_id = $text
          AND snapshot_key = $text
          AND snapshot_version = $int4
      """.query(int8 *: int8 *: text *: text *: revisions).to[StoredCommandSnapshot]

    val saveCommand: Command[
      String *: String *: Int *: Long *: Long *: String *: String *: Option[Map[String, Long]] *: EmptyTuple,
    ] =
      sql"""
        INSERT INTO #${schema.commandSnapshots} (
          snapshot_id,
          snapshot_key,
          snapshot_version,
          global_position,
          event_count,
          filter_fingerprint,
          payload,
          scope_revisions
        )
        VALUES ($text, $text, $int4, $int8, $int8, $text, $text, $revisions)
        ON CONFLICT (snapshot_id, snapshot_key, snapshot_version) DO UPDATE SET
          global_position = EXCLUDED.global_position,
          event_count = EXCLUDED.event_count,
          filter_fingerprint = EXCLUDED.filter_fingerprint,
          payload = EXCLUDED.payload,
          scope_revisions = EXCLUDED.scope_revisions,
          updated_at = now()
        WHERE command_snapshots.global_position <= EXCLUDED.global_position
      """.command

    val deleteCommand: Command[String *: String *: Int *: EmptyTuple] =
      sql"""
        DELETE FROM #${schema.commandSnapshots}
        WHERE snapshot_id = $text
          AND snapshot_key = $text
          AND snapshot_version = $int4
      """.command

    val createTableCommand: Command[Void] =
      sql"""
        CREATE TABLE IF NOT EXISTS #${schema.commandSnapshots} (
          snapshot_id        TEXT        NOT NULL,
          snapshot_key       TEXT        NOT NULL,
          snapshot_version   INTEGER     NOT NULL,
          global_position    BIGINT      NOT NULL CHECK (global_position >= 0),
          event_count        BIGINT      NOT NULL CHECK (event_count >= 0),
          filter_fingerprint TEXT        NOT NULL,
          payload            TEXT        NOT NULL,
          scope_revisions    JSONB,
          updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
          PRIMARY KEY (snapshot_id, snapshot_key, snapshot_version)
        )
      """.command

    val addScopeRevisionsCommand: Command[Void] =
      sql"""
        ALTER TABLE #${schema.commandSnapshots} ADD COLUMN IF NOT EXISTS scope_revisions JSONB
      """.command

  def make[F[_]: Async](sessions: PostgresSessions[F]): PostgresCommandSnapshotStore[F] =
    new PostgresCommandSnapshotStore(sessions)
