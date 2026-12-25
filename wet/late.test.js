import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { days, FULL, growth, guess, longest, looksUp, record, seen, waiting, wasUp, weeks } from './late.js';

const data = JSON.parse(readFileSync(new URL('reports.json', import.meta.url))), known = weeks(data.added);
const near = (a, b, by) => assert.ok(Math.abs(a - b) < by, `${a} is not ${b}`);

test('a week adds up seven days, each as old as it was on that day', () => {
  const day = 200, late = 3; let sum = 0;
  for (let j = 0; j < 7; j++) sum += data.added[day - j].slice(0, late + j + 1).reduce((a, b) => a + b, 0);
  assert.equal(known[day][late], sum);
  assert.equal(seen(known, day + late, late), sum);
});

test('nothing is known before it could have been', () => {
  const end = data.added.length;
  known.forEach((row, day) => assert.ok(row.length <= end - day));
  assert.ok(data.added.every((row, day) => row.length <= end - day));
});

test('the guess on a day never changes when later reports are scrambled', () => {
  const today = 300, cut = weeks(data.added.slice(0, today + 1).map((row, day) => row.slice(0, today - day + 1)));
  near(guess(cut, today, 0), guess(known, today, 0), 1e-9);
  near(growth(cut, today, 7), growth(known, today, 7), 1e-12);
});

test('steady growth is guessed exactly', () => {
  // Every day ends up twice what it first showed, half of the rest arriving the next day.
  const made = Array.from({ length: 200 }, (_, day) => Array.from({ length: Math.min(63, 200 - day) }, (_, late) => [500, 250, 250][late] ?? 0));
  near(guess(weeks(made), 130, 0), 7000, 1e-6);
});

test('the headline numbers', () => {
  const r = record(known), run = longest(known);
  assert.deepEqual([r.days, r.rising, r.fooled, r.fooledGuess], [1179, 608, 492, 37]);
  assert.equal(Math.round(r.off * 100), 34); assert.equal(Math.round(r.offGuess * 100), 6);
  assert.equal(run.length, 52);
  assert.equal(new Date(Date.parse(data.first) + run[0] * 864e5).toISOString().slice(0, 10), '2021-10-10');
  assert.ok(run.every((d) => wasUp(known, d) && !looksUp(known, d)));
});

test('waiting longer always gets more in, and nearly always a better answer', () => {
  const w = Array.from({ length: 29 }, (_, late) => waiting(known, late));
  for (let i = 1; i < w.length; i++) assert.ok(w[i].share > w[i - 1].share);
  assert.equal(Math.round(w[3].right * 100), 78); assert.ok(w[28].right > 0.98 && w[0].right < 0.6);
  assert.ok(days(known).every((d) => known[d].length > FULL));
});
