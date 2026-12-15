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

import {
  mockCredentials,
  mockServices,
  TestDatabases,
} from '@backstage/backend-test-utils';
import { Knex } from 'knex';
import waitForExpect from 'wait-for-expect';
import { applyDatabaseMigrations } from '../../migrations';
import { DefaultEntitiesCatalog } from '../../../service/DefaultEntitiesCatalog';
import { entitiesResponseToObjects } from '../../../service/response';
import { deleteWithEagerPruningOfChildren } from '../provider/deleteWithEagerPruningOfChildren';
import { getDeferredStitchableEntities } from '../stitcher/getDeferredStitchableEntities';
import { markForStitching } from '../stitcher/markForStitching';
import { performStitching } from '../stitcher/performStitching';
import { deleteOrphanedEntities } from '../util/deleteOrphanedEntities';

jest.setTimeout(60_000);

const databases = TestDatabases.create();
const logger = mockServices.logger.mock();
const modes = ['provider', 'orphan'] as const;
type Mode = (typeof modes)[number];
const source = 'component:default/checkout';
const target = 'component:default/payments';
const origin = 'component:default/mapping';
const shared = 'component:default/ledger';
const entityRefs = [source, target, origin, shared];
const dependency = {
  originating_entity_id: 'mapping',
  source_entity_ref: source,
  target_entity_ref: target,
  type: 'dependsOn',
};

async function stitch(knex: Knex) {
  const claims = await getDeferredStitchableEntities({
    knex,
    batchSize: 10,
    stitchTimeout: { minutes: 1 },
  });
  for (const claim of claims) {
    await performStitching({ knex, logger, ...claim });
  }
  expect(await knex('stitch_queue').select()).toEqual([]);
}

async function seed(knex: Knex, mode: Mode) {
  await applyDatabaseMigrations(knex);
  for (const ref of entityRefs) {
    const name = ref.split('/')[1];
    const entity = JSON.stringify({
      apiVersion: 'backstage.io/v1alpha1',
      kind: 'Component',
      metadata: { name },
    });
    await knex('refresh_state').insert({
      entity_id: name,
      entity_ref: ref,
      unprocessed_entity: entity,
      processed_entity: entity,
      errors: '[]',
      next_update_at: knex.fn.now(),
      last_discovery_at: knex.fn.now(),
    });
    if (ref !== origin || mode === 'provider') {
      await knex('refresh_state_references').insert({
        source_key: 'inventory',
        target_entity_ref: ref,
      });
    }
  }
}

function removeMapping(knex: Knex, mode: Mode) {
  return mode === 'provider'
    ? deleteWithEagerPruningOfChildren({
        knex,
        entityRefs: [origin],
        sourceKey: 'inventory',
      })
    : deleteOrphanedEntities({ knex });
}

describe.each(databases.eachSupportedId())(
  'relation deletion on %s',
  databaseId => {
    it.each(modes)(
      'removes only dependencies that lose their last publisher on %s cleanup',
      async mode => {
        const knex = await databases.init(databaseId);
        await seed(knex, mode);
        const catalog = new DefaultEntitiesCatalog({ database: knex, logger });
        // Mapping reports two dependencies between other entities. Checkout
        // independently reports one of them, so that dependency must survive.
        const sharedDependency = { ...dependency, target_entity_ref: shared };
        await knex('relations').insert([
          dependency,
          sharedDependency,
          { ...sharedDependency, originating_entity_id: 'checkout' },
        ]);
        await markForStitching({ knex, entityRefs });
        await stitch(knex);

        async function dependencies() {
          const { entities } = await catalog.entities();
          const checkout = entitiesResponseToObjects(entities).find(
            e => e?.metadata.name === 'checkout',
          );
          const matches = await catalog.queryEntities({
            credentials: mockCredentials.none(),
            filter: { 'relations.dependsOn': target },
          });
          return {
            relations: checkout?.relations,
            matches: matches.totalItems,
          };
        }
        const retained = { type: 'dependsOn', targetRef: shared };
        expect(await dependencies()).toEqual({
          relations: [retained, { type: 'dependsOn', targetRef: target }],
          matches: 1,
        });
        expect(await removeMapping(knex, mode)).toBe(1);
        expect(await knex('relations').pluck('originating_entity_id')).toEqual([
          'checkout',
        ]);
        await stitch(knex);
        expect(await dependencies()).toEqual({
          relations: [retained],
          matches: 0,
        });
      },
    );

    if (databaseId.startsWith('POSTGRES')) {
      it.each(modes)(
        'captures relations committed while %s cleanup waits for the publisher',
        async mode => {
          const knex = await databases.init(databaseId);
          await seed(knex, mode);
          const processor = await knex.transaction();
          let cleanup: Promise<number> | undefined;
          try {
            // Processing serializes on the publisher before it writes relations.
            await processor('refresh_state')
              .where('entity_ref', origin)
              .update({ result_hash: 'updated' });
            await processor('relations').insert(dependency);
            const { rows } = await processor.raw(
              'select pg_backend_pid() as pid',
            );
            cleanup = removeMapping(knex, mode);
            await waitForExpect(async () => {
              const blocked = await knex.raw(
                'select 1 from pg_stat_activity where datname = current_database() and ?::integer = any(pg_blocking_pids(pid))',
                [rows[0].pid],
              );
              expect(blocked.rows).toHaveLength(1);
            });
            await processor.commit();
            await expect(cleanup).resolves.toBe(1);
            expect(await knex('stitch_queue').pluck('entity_ref')).toContain(
              source,
            );
          } finally {
            if (!processor.isCompleted()) await processor.rollback();
            await cleanup;
          }
        },
      );
    }

    if (databaseId.startsWith('MYSQL')) {
      it.each(modes)(
        'sees a relation added after %s cleanup took its snapshot',
        async mode => {
          const knex = await databases.init(databaseId);
          await seed(knex, mode);
          await knex.transaction(async tx => {
            // A non-locking read establishes the repeatable-read snapshot.
            expect(await tx('relations')).toHaveLength(0);
            await knex('relations').insert(dependency);
            expect(await removeMapping(tx, mode)).toBe(1);
          });
          expect(await knex('stitch_queue').pluck('entity_ref')).toContain(
            source,
          );
        },
      );
    }
  },
);
