// What was known on each day, and how to guess the part that hasn't arrived. No page code in here.

export const FULL = 56; // after eight weeks, call it finished
export const BACK = 21; // how many recent days the guess learns from

// known[day][late] is the week ending that day, as it stood that many days later.
export function weeks(added) {
  const sums = added.map((row) => { let t = 0; return row.map((v) => (t += v)); });
  return sums.map((_, day) => {
    const out = [];
    for (let late = 0; late <= FULL && day >= 6 && day + late < sums.length; late++) {
      let t = 0; for (let j = 0; j < 7; j++) t += sums[day - j][late + j];
      out.push(t);
    }
    return out;
  });
}

// How it looked on `today`: the count for a day `ago` days back.
export const seen = (known, today, ago) => known[today - ago][Math.min(ago, FULL)];

// How much a week that is `late` days old still tends to grow, using only what was known today.
export function growth(known, today, late) {
  let times = 1;
  for (let d = late; d < FULL; d++) {
    let before = 0, after = 0;
    for (let day = Math.max(6, today - d - BACK); day < today - d; day++) { before += known[day][d]; after += known[day][d + 1]; }
    if (before > 0) times *= after / before;
  }
  return times;
}
export const guess = (known, today, ago) => (ago >= FULL ? known[today - ago][FULL] : known[today - ago][ago] * growth(known, today, ago));

// Is the week that ended `ago` days back higher than the one before it?
export const looksUp = (known, today, ago = 0) => seen(known, today, ago) > seen(known, today, ago + 7);
export const guessUp = (known, today) => guess(known, today, 0) > guess(known, today, 7);
export const wasUp = (known, day) => known[day][FULL] > known[day - 7][FULL];

// Days with enough history behind them to guess from, and enough after to know the answer.
export function days(known) { const out = []; for (let d = 120; known[d]?.length > FULL; d++) out.push(d); return out; }

export function record(known) {
  const all = days(known), rising = all.filter((d) => wasUp(known, d));
  const off = (f) => all.reduce((t, d) => t + Math.abs(f(d) / known[d][FULL] - 1), 0) / all.length;
  return {
    days: all.length, rising: rising.length,
    fooled: rising.filter((d) => !looksUp(known, d)).length, fooledGuess: rising.filter((d) => !guessUp(known, d)).length,
    off: off((d) => known[d][0]), offGuess: off((d) => guess(known, d, 0)),
  };
}

// Wait before looking: how much is in, and how often up and down come out right.
export function waiting(known, late) {
  const all = days(known).filter((d) => d + 14 < known.length);
  const sum = (k) => all.reduce((t, d) => t + known[d][k], 0);
  return { share: sum(late) / sum(FULL), right: all.filter((d) => known[d][late] > known[d - 7][Math.min(FULL, late + 7)] === wasUp(known, d)).length / all.length };
}

// The longest unbroken run of days when the chart said falling and cases were rising.
export function longest(known) {
  let best = [], run = [];
  for (const d of days(known)) { run = wasUp(known, d) && !looksUp(known, d) ? [...run, d] : []; if (run.length > best.length) best = run; }
  return best;
}
