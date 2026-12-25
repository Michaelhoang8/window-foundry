const $ = (id) => document.getElementById(id);
const data = JSON.parse($('data').textContent), known = weeks(data.added), all = days(known), first = all[0], last = all.at(-1);
const still = matchMedia('(prefers-reduced-motion: reduce)').matches, SHOW = 56;
const dated = (day, how) => new Date(Date.parse(data.first) + day * 864e5).toLocaleDateString('en-CA', { timeZone: 'UTC', ...how });
const long = { day: 'numeric', month: 'long', year: 'numeric' }, count = (x) => Math.round(x).toLocaleString('en-CA');
let today = 225, guessing = false, frame = 0;

// A steady wobble, so brush marks don't jump about as time moves.
const wobble = (n) => { const x = Math.sin(n * 91.7) * 43758.5; return x - Math.floor(x); };

function wall() {
  const el = $('wall'), c = el.getContext('2d'); if (el.width !== (el.clientWidth < 600 ? 920 : 1840)) el.width = el.clientWidth < 600 ? 920 : 1840;
  const W = el.width, H = el.height, base = H - 92, left = 96, wide = (W - left - 14) / SHOW;
  c.clearRect(0, 0, W, H);
  let top = 0;
  for (let ago = 0; ago < SHOW; ago++) top = Math.max(top, known[today - ago][FULL] ?? seen(known, today, ago), guessing && ago < 28 ? guess(known, today, ago) : 0);
  const step = [2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000].find((s) => top / s < 6), y = (v) => base - (v / (top * 1.08)) * (base - 30);
  c.font = '500 25px Rubik'; c.textAlign = 'right';
  for (let v = step; v < top * 1.07; v += step) { c.fillStyle = '#4c5f7d'; c.fillText(count(v), left - 14, y(v) + 9); c.fillStyle = '#a9c2d8'; c.fillRect(left, y(v) - 1, W, 2); }
  for (let ago = SHOW - 1; ago >= 0; ago--) {
    const day = today - ago, x = left + (SHOW - 1 - ago) * wide, now = y(seen(known, today, ago)), damp = Math.max(0, 1 - ago / 21), ink = `rgb(${242 + 13 * damp},${84 + 70 * damp},${27 + 75 * damp})`;
    c.fillStyle = ink; c.beginPath(); c.moveTo(x + 1, base); c.lineTo(x + 1, now + 3 + wobble(day) * 4);
    c.quadraticCurveTo(x + wide / 2, now - 3 - wobble(day + 0.5) * 4, x + wide - 1, now + 3 + wobble(day + 0.3) * 4); c.lineTo(x + wide - 1, base); c.fill();
    if (damp > 0) {
      c.fillStyle = `rgba(255,255,255,${0.55 * damp})`; c.beginPath(); c.roundRect(x + wide * 0.2, now + 16, wide * 0.17, Math.max(0, (base - now) * 0.5), wide * 0.08); c.fill();
      // The wetter it is, the further it runs.
      c.fillStyle = ink; c.beginPath(); c.roundRect(x + wide * 0.3, base - 6, wide * 0.36, 10 + damp * (8 + wobble(day * 3.3) * 34), wide * 0.18); c.fill();
    }
  }
  const mark = (value, ink, thick, dash) => {
    c.strokeStyle = ink; c.lineWidth = thick; c.setLineDash(dash); c.beginPath();
    for (let ago = SHOW - 1; ago >= 0; ago--) { const x = left + (SHOW - 1 - ago) * wide, v = value(ago); if (v !== undefined) { c.moveTo(x + 1, y(v)); c.lineTo(x + wide - 1, y(v)); } }
    c.stroke(); c.setLineDash([]);
  };
  mark((ago) => known[today - ago][FULL], '#1d2a44', 4, [9, 6]);
  if (guessing) mark((ago) => (ago < 28 ? guess(known, today, ago) : undefined), '#2473c9', 12, []);
  c.textAlign = 'center'; c.fillStyle = '#1d2a44'; c.font = '600 25px Rubik';
  for (let ago = 0; ago < SHOW; ago += 14) { const x = left + (SHOW - 0.5 - ago) * wide; c.fillText(ago ? dated(today - ago, { day: 'numeric', month: 'short' }) : 'Today', Math.min(x, W - 40), H - 10); }
  el.setAttribute('aria-label', `Weekly hospital totals as known on ${dated(today, long)}. The newest was ${count(known[today][0])} and ended up ${count(known[today][FULL])}.`);
}
function sign() {
  const says = guessing ? guessUp(known, today) : looksUp(known, today), was = wasUp(known, today), word = (up) => (up ? 'Going up' : 'Going down');
  const mine = guessing ? guess(known, today, 0) : known[today][0];
  $('sign').innerHTML = `<span>${dated(today, long)}</span><span>${guessing ? 'The guess says' : 'The chart says'}</span><b>${word(says)}</b><span>Really</span><b class="${says === was ? 'yes' : 'no'}">${word(was)}</b><span>${guessing ? `It guesses ${count(mine)} this week` : `${count(mine)} this week so far`}. It ended up ${count(known[today][FULL])}.</span>`;
}
function draw() { wall(); sign(); $('day').value = today; $('guess').setAttribute('aria-pressed', guessing); }
function play() {
  if (frame) { cancelAnimationFrame(frame); frame = 0; $('play').textContent = 'Let it dry'; return; }
  if (today >= last) today = first;
  $('play').textContent = 'Stop';
  let before = performance.now();
  const tick = (t) => {
    if (t - before > (still ? 700 : 85)) { before = t; today = Math.min(last, today + (still ? 7 : 1)); draw(); if (today >= last) { play(); return; } }
    frame = requestAnimationFrame(tick);
  };
  frame = requestAnimationFrame(tick);
}

const totals = record(known), rising = all.filter((d) => wasUp(known, d)), percent = (x) => `${Math.round(x * 100)}%`;
const worst = longest(known);
function dots() {
  const on = $('fix').getAttribute('aria-pressed') === 'true', wrong = (d) => (on ? !guessUp(known, d) : !looksUp(known, d)), n = on ? totals.fooledGuess : totals.fooled;
  $('dots').innerHTML = rising.map((d) => `<i class="${wrong(d) ? 'f' : on ? 'g' : ''}"></i>`).join('');
  $('dots').setAttribute('aria-label', `${n} of ${rising.length} rising days read as falling`);
  $('n1').textContent = `${n} of ${rising.length}`;
  $('t1').textContent = on ? 'That’s how many days the guess said falling while cases were rising.' : 'That’s how many days the chart said cases were falling while they were really rising.';
  $('t2').textContent = on ? 'Same reports, same days. All that changed is allowing for the ones still on their way.'
    : `The worst run was ${worst.length} days straight, from ${dated(worst[0], long)}. In that time the weekly total really went from ${count(known[worst[0]][FULL])} to ${count(known[worst.at(-1)][FULL])}.`;
}
function wait() {
  const late = +$('days').value, w = waiting(known, late), name = `${late} day${late > 1 ? 's' : ''}`;
  $('waited').textContent = late ? `Wait ${name}` : 'Don’t wait'; $('fill').style.height = percent(w.share); $('share').textContent = `${percent(w.share)} of the paint is on the wall`;
  $('right').innerHTML = `Then the chart gets up or down right <b>${percent(w.right)}</b> of the time${late ? `, and you’re ${name} behind.` : '. A coin would get about 50%.'}`;
}
$('day').min = first; $('day').max = last;
$('day').oninput = () => { if (frame) play(); today = +$('day').value; draw(); };
$('play').onclick = play; $('guess').onclick = () => { guessing = !guessing; draw(); };
$('fix').onclick = () => { $('fix').setAttribute('aria-pressed', $('fix').getAttribute('aria-pressed') !== 'true'); dots(); };
$('days').oninput = wait; $('off').textContent = percent(totals.off); $('offg').textContent = percent(totals.offGuess);
document.fonts.load('500 25px Rubik').then(draw); draw(); dots(); wait();
window.wet = { at: (d, g = false) => { today = d; guessing = g; draw(); }, fix: (on) => { $('fix').setAttribute('aria-pressed', on); dots(); } };
