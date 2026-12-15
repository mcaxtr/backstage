/*
 * Copyright 2026 The Backstage Authors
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

import { Knex } from 'knex';
import chunk from 'lodash/chunk';
import { markForStitching } from '../stitcher/markForStitching';
import { whereInArray } from '../../util';

/**
 * A processor may emit a relation between two other entities. Deleting the
 * emitter cascades to its relations, so capture their sources while holding
 * the emitter row locks, before the delete. Keep each emitter ID so orphan
 * cleanup can exclude candidates that survive the deletion-time recheck.
 */
export async function findEmittedRelationSources(
  knex: Knex | Knex.Transaction,
  originIds: string[],
): Promise<{ entityId: string; sourceRef: string }[]> {
  return knex('relations')
    .where(whereInArray('relations.originating_entity_id', originIds))
    .distinct({
      entityId: 'relations.originating_entity_id',
      sourceRef: 'relations.source_entity_ref',
    })
    .modify(readCurrentRows);
}

// Deleted sources already have a stitch request from the deletion trigger.
// A relation can also refer to a source that was never registered.
export async function markSurvivingRelationSources(
  knex: Knex | Knex.Transaction,
  sourceRefs: Set<string>,
): Promise<void> {
  for (const refs of chunk([...sourceRefs].sort(), 1000)) {
    const existing = await knex('refresh_state')
      .whereIn('entity_ref', refs)
      .modify(readCurrentRows)
      .pluck('entity_ref');
    await markForStitching({ knex, entityRefs: existing });
  }
}

// On MySQL a plain SELECT can still see the repeatable-read snapshot taken
// before the emitter locks were acquired.
function readCurrentRows(query: Knex.QueryBuilder) {
  if (String(query.client.config.client).includes('mysql')) {
    query.forShare();
  }
}
