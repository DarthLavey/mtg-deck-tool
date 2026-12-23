// Nightly data update for Deck Brewer's Bench.
// Collects two things the web page can't practically load by itself:
//   data/roles.json   which cards are ramp, draw, removal and so on (Scryfall community tags)
//   data/combos.json  every two-card combo (Commander Spellbook)
// If a source is down or looks wrong, the previous file is kept and the run is marked failed.
import { mkdir, writeFile } from 'node:fs/promises';
import { createGunzip, gunzipSync } from 'node:zlib';
import { Readable } from 'node:stream';
import { pathToFileURL } from 'node:url';

const HEADERS = { 'User-Agent': 'DeckBrewersBench/8 (+https://github.com/' + (process.env.GITHUB_REPOSITORY || 'darthlavey/mtg-deck-tool') + ')', Accept: 'application/json;q=0.9,*/*;q=0.8' };
const OUT = new URL('./data/', import.meta.url);

async function get(url) {
  for (let i = 0; ; i++) {
    try {
      const r = await fetch(url, { headers: HEADERS });
      if (r.ok) return r;
      throw new Error(url + ' returned ' + r.status);
    } catch (e) {
      if (i >= 3) throw e;
      await new Promise(done => setTimeout(done, 15000 * (i + 1)));
    }
  }
}
const isGzip = b => b.length > 1 && b[0] === 0x1f && b[1] === 0x8b;
const oneLineEach = lines => '{\n' + lines.join(',\n') + '\n}\n';

// ---------- Card roles ----------
export const BIT = { ramp: 1, draw: 2, removal: 4, wipe: 8, turns: 32, landDenial: 64 };
export function rolesFromTags(tags) {
  const byId = new Map(tags.map(t => [t.id, t])), bySlug = new Map(tags.map(t => [t.slug, t]));
  const tree = slug => {                       // a tag plus everything filed under it
    const root = bySlug.get(slug), cards = new Set(), seen = new Set();
    if (!root) throw new Error('Scryfall no longer has a tag named ' + slug);
    const walk = t => { if (!t || seen.has(t.id)) return; seen.add(t.id); t.taggings.forEach(x => cards.add(x.oracle_id)); t.child_ids.forEach(id => walk(byId.get(id))); };
    walk(root); return cards;
  };
  const cantrip = tree('cantrip'), wipe = tree('sweeper'), spot = tree('spot-removal'), sets = {
    ramp: tree('ramp'),
    // Cantrips only replace themselves, so they don't count as card draw.
    draw: new Set([...tree('draw'), ...tree('impulsive-draw'), ...tree('impulse'), ...bySlug.get('card-advantage').taggings.map(x => x.oracle_id)].filter(id => !cantrip.has(id))),
    removal: new Set([...[...tree('removal')].filter(id => !wipe.has(id) || spot.has(id)), ...tree('counterspell')]),
    wipe, turns: tree('extra-turn'), landDenial: tree('mass-land-denial'),
  };
  const least = { ramp: 1500, draw: 2500, removal: 4000, wipe: 500, turns: 40, landDenial: 60 }, mask = new Map();
  for (const k in sets) {
    if (sets[k].size < least[k]) throw new Error('Only ' + sets[k].size + ' ' + k + ' cards found, which looks wrong');
    sets[k].forEach(id => mask.set(id, (mask.get(id) || 0) | BIT[k]));
  }
  return { mask, sizes: Object.fromEntries(Object.entries(sets).map(([k, v]) => [k, v.size])) };
}
async function updateRoles() {
  const info = await (await get('https://api.scryfall.com/bulk-data/oracle-tags')).json();
  let buf = Buffer.from(await (await get(info.jsonl_download_uri || info.download_uri)).arrayBuffer());
  if (isGzip(buf)) buf = gunzipSync(buf);
  const text = buf.toString('utf8').trim(), tags = text[0] === '[' ? JSON.parse(text) : text.split('\n').map(l => JSON.parse(l));
  const { mask, sizes } = rolesFromTags(tags);
  await writeFile(new URL('roles.json', OUT), oneLineEach([...mask].map(([id, m]) => '"' + id.slice(0, 13) + '":' + m).sort()));
  return { cards: mask.size, ...sizes };
}

// ---------- Two-card combos ----------
// The combo file is over 800 MB unpacked, so read it as a stream and look at one combo at a time.
export async function* objectsAtDepth3(stream) {
  let depth = 0, str = false, esc = false, open = false, parts = [];
  for await (const b of stream) {
    let start = 0;
    for (let i = 0; i < b.length; i++) {
      const c = b[i];
      if (str) { if (esc) esc = false; else if (c === 92) esc = true; else if (c === 34) str = false; continue; }
      if (c === 34) str = true;
      else if (c === 123 || c === 91) { depth++; if (depth === 3 && c === 123) { open = true; start = i; parts = []; } }
      else if (c === 125 || c === 93) {
        if (depth === 3 && open) { open = false; parts.push(b.subarray(start, i + 1)); yield JSON.parse(Buffer.concat(parts).toString('utf8')); }
        depth--;
      }
    }
    if (open) parts.push(b.subarray(start));
  }
}
export function comboRow(v) {
  if (!v.uses || v.status !== 'OK' || v.uses.length !== 2 || v.requires.length || !v.legalities.commander || v.uses.some(u => u.quantity > 1)) return null;
  const all = v.produces.map(p => p.feature), main = all.filter(f => f.status === 'S'), front = u => u.card.name.split(' // ')[0];
  return [front(v.uses[0]), front(v.uses[1]), v.bracketTag, (main.length ? main : all).slice(0, 2).map(f => f.name).join(', '), v.id, v.uses.map(u => u.mustBeCommander ? 1 : 0).join('')];
}
async function updateCombos() {
  const reader = Readable.fromWeb((await get('https://json.commanderspellbook.com/variants.json.gz')).body)[Symbol.asyncIterator]();
  const first = Buffer.from((await reader.next()).value);
  const raw = Readable.from((async function* () { yield first; for (;;) { const x = await reader.next(); if (x.done) return; yield Buffer.from(x.value); } })());
  const rows = [];
  for await (const v of objectsAtDepth3(isGzip(first) ? raw.pipe(createGunzip()) : raw)) { const r = comboRow(v); if (r) rows.push(r); }
  if (rows.length < 2500) throw new Error('Only ' + rows.length + ' two-card combos found, which looks wrong');
  await writeFile(new URL('combos.json', OUT), '[\n' + rows.map(r => JSON.stringify(r)).sort().join(',\n') + '\n]\n');
  return { combos: rows.length };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await mkdir(OUT, { recursive: true });
  let failed = 0;
  for (const [name, job] of [['Card roles', updateRoles], ['Combos', updateCombos]]) {
    try { console.log(name + ' updated:', await job()); }
    catch (e) { failed++; console.error('::error::' + name + ' not updated, keeping the previous file. ' + e.message); }
  }
  if (failed < 2) await writeFile(new URL('meta.json', OUT), JSON.stringify({ updated: new Date().toISOString().slice(0, 10) }) + '\n');
  process.exitCode = failed ? 1 : 0;
}
