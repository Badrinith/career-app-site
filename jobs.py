"""Builds the free daily list of open roles that the career app reads without a key. .github/workflows/jobs.yml runs it once a day
and puts the files in this repository's "jobs" release.

It is made from the Stapply jobs dataset (CC0 1.0, https://www.stapply.ai/terms). Only a role's title, employer, place, date, kind
and link are kept. No advert text is copied. A role that leaves the dataset leaves the list the next day.

By hand:  pip install -r requirements.txt && python3 jobs.py OUT_FOLDER

Each country is one file, made of parts that are zipped on their own. A role is in the part of every telling word of its title, so a
phone reads only the bytes of one small part for each title. index.json says where each part starts. The app finds the part in the same
way (src/core/joblist.ts), so change both together.
"""
import collections, datetime, gzip, json, os, re, sys, unicodedata, zlib
from concurrent.futures import ThreadPoolExecutor
import fsspec, pyarrow.parquet as pq

URL = 'https://storage.stapply.ai/jobs/v1/all.parquet'
COLUMNS = ['title', 'company', 'url', 'ats_type', 'country_iso', 'location', 'is_stale', 'is_remote', 'posted_at', 'employment_type']
# Public services with their own rules on credit or their own apps. The rest are employers' own pages.
LEAVE_OUT = {'eures', 'bundesagentur', 'taiwanjobs', 'teaching_vacancies'}
DAYS = 120
ROWS_IN_PART = 4000
# Words too common to find a role by. Compared on their first four letters, like every word.
COMMON = set('mana engi seni lead asso spec assi offi dire head juni staf team exec prin the and for with of to in at by an on or jr sr ii iii iv'.split())
KIND = {'FULL_TIME': 'f', 'PART_TIME': 'p', 'CONTRACT': 'c', 'TEMPORARY': 'c', 'INTERN': 'i'}
fs = fsspec.filesystem('http', client_kwargs={'trust_env': True})
clean = lambda v, most: re.sub(r'\s+', ' ', str(v or '')).strip()[:most]

def keys(title):
    plain = ''.join(c for c in unicodedata.normalize('NFD', title) if not '\u0300' <= c <= '\u036f').lower()
    found = {w[:4] for w in re.findall(r'[a-z0-9]+', plain) if len(w) > 1}
    if 'fde' in found: found.add('forw')
    return found - COMMON or found

def read(part):
    meta, start, step, oldest = part
    file, out = pq.ParquetFile(fs.open(URL, block_size=1 << 20), metadata=meta, pre_buffer=True), collections.defaultdict(list)
    for g in range(start, meta.num_row_groups, step):
        for again in range(4):
            try: rows = file.read_row_group(g, columns=COLUMNS); break
            except Exception:
                if again == 3: raise
        for r in rows.to_pylist():
            day = str(r['posted_at'] or '')[:10]
            if r['is_stale'] or r['ats_type'] in LEAVE_OUT or not r['country_iso'] or (day and day < oldest): continue
            title, url = clean(r['title'], 140), clean(r['url'], 600)
            if not title or not r['company'] or not url.startswith('http'): continue
            out[r['country_iso']].append('\t'.join([title, clean(r['company'], 80), clean(r['location'], 120), url, day, KIND.get(r['employment_type'], '') + ('r' if r['is_remote'] else '')]))
    return out

if __name__ == '__main__':
    folder, today = sys.argv[1], datetime.date.today()
    meta = pq.ParquetFile(fs.open(URL, block_size=1 << 20)).metadata
    lands, step = collections.defaultdict(set), 12
    with ThreadPoolExecutor(step) as pool:
        for got in pool.map(read, [(meta, i, step, str(today - datetime.timedelta(DAYS))) for i in range(step)]):
            for c, rows in got.items(): lands[c].update(rows)
    index, total, stamp = {}, 0, datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%d%H%M')
    os.makedirs(folder, exist_ok=True)
    for c, rows in sorted(lands.items()):
        if not re.fullmatch('[A-Z]{2}', c): continue
        found = [(r, keys(r.split('\t', 1)[0])) for r in sorted(rows, key=lambda r: r.split('\t')[1])]
        n = max(1, sum(len(k) for _, k in found) // ROWS_IN_PART)
        parts = [[] for _ in range(n)]
        for r, k in found:
            for i in {zlib.crc32(x.encode()) % n for x in k}: parts[i].append(r)
        name, at = f"{c}-{stamp}.bin", [0]
        with open(f'{folder}/{name}', 'wb') as w:
            for p in parts: at.append(at[-1] + w.write(gzip.compress('\n'.join(p).encode(), 9, mtime=0)))
        index[c] = {'file': name, 'roles': len(rows), 'at': at}; total += at[-1]
    if sum(x['roles'] for x in index.values()) < 500_000: sys.exit('Far fewer roles than usual, so nothing is published today.')
    with open(f'{folder}/index.json', 'w') as w: json.dump({'made': datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds'), 'from': 'Stapply jobs dataset, CC0 1.0, https://data.stapply.ai', 'lands': index}, w, separators=(',', ':'))
    print({c: (index[c]['roles'], len(index[c]['at']) - 1) for c in ('IE', 'AE', 'SA', 'IN', 'DE', 'GB', 'US') if c in index}, len(index), 'countries', total >> 20, 'MB')
