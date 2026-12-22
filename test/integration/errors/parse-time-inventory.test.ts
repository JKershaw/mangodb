/**
 * MAN-47 parse-time inventory: nothing that takes an argument is left unclassified.
 *
 * Every expression operator, `matchesOperators` case, top-level filter key and stage must
 * have a row in the oracle table or a `probed: none` entry in the allow-list
 * (`parse-time-allow-list.ts`). Adding an operator fails this test
 * until it is classified. MangoDB-only: it reads the code, not a server.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert';
import { operators, parsers } from '../../../src/aggregation/operators/index.ts';
import { inventoryNames, readInventory } from './parse-time-inventory.ts';
import { ORACLE_ROWS } from './parse-time-oracle-rows.ts';
import { VALID_ROWS } from './parse-time-valid-rows.ts';
import { PROBED_NONE } from './parse-time-allow-list.ts';

const inventory = readInventory();
const names = new Set(inventoryNames(inventory));
const covered = new Set(ORACLE_ROWS.flatMap((row) => row.covers));

describe('Parse-time inventory', () => {
  it('finds what it is meant to find (the readers have not drifted from the code)', () => {
    // Anchors: names that exist as long as the feature does, and floors well under today's counts.
    assert.ok(inventory.operators.includes('$arrayElemAt'));
    assert.ok(inventory.matchers.includes('$elemMatch') && inventory.matchers.includes('$in'));
    assert.ok(inventory.topLevel.includes('$expr') && inventory.topLevel.includes('$where'));
    assert.ok(inventory.stages.includes('$lookup') && inventory.stages.includes('$merge'));
    assert.ok(inventory.operators.length >= 120, `operators: ${inventory.operators.length}`);
    assert.ok(inventory.matchers.length >= 25, `matchers: ${inventory.matchers.length}`);
    assert.ok(inventory.topLevel.length >= 10, `top-level keys: ${inventory.topLevel.length}`);
    assert.ok(inventory.stages.length >= 25, `stages: ${inventory.stages.length}`);
  });

  it('classifies every name: an oracle row, or an allow-list entry', () => {
    const unclassified = [...names].filter((name) => !covered.has(name) && !(name in PROBED_NONE));
    assert.deepStrictEqual(
      unclassified,
      [],
      'add an oracle row (parse-time-oracle-rows.ts) or an allow-list entry (parse-time-allow-list.ts)'
    );
  });

  it('has a parse function for every expression operator (MAN-47 is finished)', () => {
    const without = Object.keys(operators).filter((name) => !(name in parsers));
    assert.deepStrictEqual(
      without,
      [],
      'write parseX and list it in `parsers` (operators/index.ts)'
    );
  });

  it('lists nothing that has a row, and nothing twice', () => {
    for (const name of Object.keys(PROBED_NONE)) {
      assert.ok(!covered.has(name), `${name} has an oracle row: delete its allow-list entry`);
    }
  });

  it('lists only names that exist', () => {
    for (const name of Object.keys(PROBED_NONE)) {
      assert.ok(
        names.has(name),
        `${name} is in the allow-list but not in the code: delete the entry`
      );
    }
  });

  it('gives every probed: none entry what was probed', () => {
    for (const [name, probed] of Object.entries(PROBED_NONE)) {
      assert.ok(probed.trim().length > 0, `${name}: say what was probed, on which server`);
    }
  });

  it('keeps the table itself well-formed', () => {
    const ids = [...ORACLE_ROWS, ...VALID_ROWS].map((row) => row.id);
    assert.deepStrictEqual(
      ids.filter((id, i) => ids.indexOf(id) !== i),
      [],
      'duplicate row ids'
    );
    for (const row of ORACLE_ROWS) {
      assert.ok(row.covers.length > 0, `${row.id} covers nothing`);
      const text = JSON.stringify(row.operand);
      for (const cover of row.covers) {
        assert.ok(names.has(cover), `${row.id} covers ${cover}, which is not in the code`);
        const bare = cover.slice(cover.indexOf(':') + 1);
        assert.ok(
          text.includes(`"${bare}"`),
          `${row.id} claims ${cover} but its operand never uses ${bare}`
        );
      }
    }
  });

  it('has valid-input rows for every binder inside every nested-pipeline stage', () => {
    const ids = new Set(VALID_ROWS.map((row) => row.id));
    for (const binder of ['let', 'map', 'filter', 'reduce', 'lookup-let']) {
      for (const stage of ['lookup', 'facet', 'unionWith']) {
        assert.ok(ids.has(`binder/${binder}/in-${stage}`), `missing binder/${binder}/in-${stage}`);
      }
    }
    for (const binder of ['let', 'map', 'filter', 'reduce']) {
      assert.ok(ids.has(`binder/${binder}/in-merge`), `missing binder/${binder}/in-merge`);
    }
  });
});
