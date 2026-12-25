"""
Photographs used in each geotagged English Wikipedia article, in article order,
with the caption the article gives them.

Source: the pages-articles-multistream dump (~27 GB of bzip2), the wikitext of
every article. It is a chain of independent bzip2 streams of 100 pages each, so
the file is read once, cut at the stream headers and decoded on every core;
nothing but the extract touches the disk.

An image is recorded when the article itself names it: a [[File:]] link, a
<gallery> line, or an infobox parameter. Pictures a template brings along
(flags, portal icons) are not in the article's own text and never appear, and
logos, seals and thumbnails drawn at icon size are passed over.
Files English Wikipedia keeps for itself are left out: they are mostly
non-free, and Commons does not hold them.

    article_images.py --extract                     this month's extract
    article_images.py --extract --max-streams 200   a sample, never published
    article_images.py --check-dump                  exit 0 when this month's dump is
                                                    finished, 3 while it is not
    article_images.py --report PATH                 coverage of an extract
    article_images.py --compare                     warn when this month's extract holds
                                                    far less than the one before it
"""

import argparse
import bz2
import gzip
import html
import json
import multiprocessing as mp
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import date

sys.stdout.reconfigure(line_buffering=True)

DUMPS = "https://dumps.wikimedia.org/enwiki"
# The dump jobs an extract reads; a month's dump can take a week to finish them.
DUMP_JOBS = ("articlesmultistreamdumprecombine", "imagetable")
NOT_FINISHED = 3
CACHE_DIR = "data/article_images/en"
R2_PUBLIC = "https://pub-016504dd3a4d419a9c17a8939840935e.r2.dev"
CACHE_URL_BASE = f"{R2_PUBLIC}/article_images/en"
# Which pages to keep: the articles the last build published.
GEO_PAGES_URL = f"{R2_PUBLIC}/v2/wikipedia_geotagged.parquet"
USER_AGENT = "wiki-geoparquet/1.0 (github.com/Shane98c/wiki-geoparquet)"

MAX_PER_PAGE = 40
MAX_CAPTION = 400
MAX_AGE_MONTHS = 6
# An extract from a full read holds well over a million rows; fewer means the
# dump's layout changed under the parser.
MIN_ROWS = 1_000_000
# Lead photos in the monthly releases grow by under 1% a month, so a drop this
# large points at the dump or the parser.
MAX_DROP = 0.05

_STREAM_MAGIC = b"BZh91AY&SY"
_CHUNK = 1 << 20
_READ_ATTEMPTS = 20

_PAGE_RE = re.compile(rb"<page>.*?</page>", re.S)
_ID_RE = re.compile(rb"<id>(\d+)</id>")
_TEXT_RE = re.compile(rb"<text[^>]*>(.*?)</text>", re.S)
_COMMENT_RE = re.compile(r"<!--.*?-->", re.S)
_FILE_RE = re.compile(
    r"(?:(?:File|Image)\s*:\s*)?"
    r"([^\[\]{}|<>\n#=:/][^\[\]{}|<>\n#=:/]*\.(?:jpe?g|tiff?|webp))(?![A-Za-z0-9])",
    re.I,
)
# A picture drawn this small is a flag or a badge in a table.
_ICON_WIDTH = 60
_WIDTH_RE = re.compile(r"^\s*(\d+)\s*(?:x\s*\d+\s*)?px\s*$", re.I)
_EMBLEM_PARAM_RE = re.compile(
    r"logo|seal|flag|shield|coat|blazon|emblem|crest|signature|icon|symbol", re.I)
_LINK_OPEN_RE = re.compile(r"\[\[\s*$")
_WIDE_IMAGE_RE = re.compile(r"\{\{\s*wide[ _]image\s*\|\s*(?:(?:File|Image)\s*:\s*)?$", re.I)
_NAMED_ARG_RE = re.compile(r"^\s*[A-Za-z0-9_ -]+\s*=")
_GALLERY_RE = re.compile(r"<gallery[^>]*>(.*?)</gallery>", re.S | re.I)
_LAYOUT_OPTION_RE = re.compile(
    r"^(?:thumb|thumbnail|frame|framed|frameless|border|left|right|center|centre|none|"
    r"baseline|middle|top|bottom|text-top|text-bottom|sub|super|upright(?:\s*=.*)?|"
    r"\d*(?:x\d+)?\s*px|(?:alt|link|class|lang|page|thumb|thumbnail)\s*=.*)$",
    re.I | re.S,
)
_PARAM_RE = re.compile(r"\|\s*([A-Za-z0-9_ ]+?)\s*=\s*(?:\[\[\s*)?(?:(?:File|Image)\s*:\s*)?$", re.I)


# ── wikitext → plain caption ──────────────────────────────────

_REF_RE = re.compile(r"<ref[^>/]*/>|<ref[^>]*>.*?</ref>", re.S | re.I)
_TAG_RE = re.compile(r"<[^>]*>")
_INNER_TEMPLATE_RE = re.compile(r"\{\{([^{}]*)\}\}")
_WIKILINK_RE = re.compile(r"\[\[(?:[^\[\]|]*\|)?([^\[\]|]*)\]\]")
_INLINE_FILE_RE = re.compile(r"\[\[\s*(?:File|Image)\s*:[^\[\]]*\]\]", re.I)
_SIZE_RE = re.compile(r"\b(?:\d+(?:x\d+)?px)+\b")
_FILE_NAME_CAPTION_RE = re.compile(r".+\.(?:jpe?g|png|svg|gif|tiff?|webp)", re.I)
_SETTING_RE = re.compile(r"[a-z_]+\s*=")
_EXTLINK_RE = re.compile(r"\[(?:https?:)?//[^\s\]]+\s*([^\]]*)\]")
# Templates whose text is their first or last argument.
_TEXT_TEMPLATES = {
    "lang": -1, "langx": -1, "nowrap": 0, "nobr": 0, "small": 0, "smaller": 0,
    "circa": 0, "c.": 0, "ship": 1, "uss": 0, "hms": 0, "ss": 0, "sclass": 0, "ill": 0, "interlanguage link": 0,
    "abbr": 0, "em": 0, "strong": 0, "big": 0, "center": 0, "sic": 0,
}
_PREFIXED = {"circa": "c. ", "c.": "c. ", "uss": "USS ", "hms": "HMS ", "ss": "SS "}


def _template_text(match):
    """The words a template contributes to a caption, or a marker for one it
    cannot read: a caption with a hole in it is worse than none."""
    parts = [p.strip() for p in match.group(1).split("|")]
    name, args = parts[0].lower(), [p for p in parts[1:] if "=" not in p]
    if name in ("convert", "cvt") and len(args) >= 2:
        return f"{args[0]} {args[1]}"
    if name in ("spaced ndash", "snd", "spnd", "ndash", "en dash", "endash"):
        return " – "
    if name in ("mdash", "em dash", "spaced mdash"):
        return " — "
    if name in ("'s", "'", "' \""):
        return name
    if name in ("circa", "c.") and not args:
        return "c."
    if name in ("nbsp", "space", "thinsp", "sp"):
        return " "
    if name in ("cn", "citation needed", "clear", "-", "sfn", "efn", "refn", "cite web",
                "cite news", "cite book", "cite journal", "better source needed", "when",
                "dubious", "where", "who", "by whom", "sfnp", "r", "rp", "native name"):
        return ""
    if name in _TEXT_TEMPLATES and args:
        index = _TEXT_TEMPLATES[name]
        if index < len(args):
            return _PREFIXED.get(name, "") + args[index]
    return "\x00"


def plain_caption(markup):
    """The caption as a reader sees it, or None when nothing readable is left."""
    text = _REF_RE.sub("", markup)
    text = re.sub(r"<br\s*/?>", " ", text, flags=re.I)
    for _ in range(6):
        replaced = _INNER_TEMPLATE_RE.sub(_template_text, text)
        if replaced == text:
            break
        text = replaced
    text = _TAG_RE.sub("", text)
    for _ in range(3):
        text = _WIKILINK_RE.sub(r"\1", _INLINE_FILE_RE.sub("", text))
    text = _SIZE_RE.sub("", _EXTLINK_RE.sub(r"\1", text))
    text = html.unescape(re.sub(r"'{2,}", "", text)).replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r"\s+([,.;:)])", r"\1", text).replace("()", "")
    text = re.sub(r"\s+", " ", re.sub(r",(?:\s*,)+", ",", text)).strip(" |,;")
    if "\x00" in text or re.search(r"\{\{|\}\}|\[\[|\]\]", text):
        return None
    if _FILE_NAME_CAPTION_RE.fullmatch(text) or _SETTING_RE.match(text):
        return None
    if not re.search(r"[^\W\d_]{2}", text) or len(text) > MAX_CAPTION:
        return None
    return text


# ── one article ───────────────────────────────────────────────

def _until_close(text, start):
    """Arguments of the link open at `start`, split at its own pipes."""
    depth, parts, piece, i, limit = 1, [], start, start, min(len(text), start + 4000)
    while i < limit:
        two = text[i:i + 2]
        if two in ("[[", "{{"):
            depth, i = depth + 1, i + 2
        elif two in ("]]", "}}"):
            depth -= 1
            if depth == 0:
                parts.append(text[piece:i])
                return parts
            i += 2
        else:
            if text[i] == "|" and depth == 1:
                parts.append(text[piece:i])
                piece = i + 1
            i += 1
    return []


def _param_value(text, start):
    """A template parameter's value, up to the next pipe at its own depth."""
    depth, i, limit = 0, start, min(len(text), start + 3000)
    while i < limit:
        two = text[i:i + 2]
        if two in ("[[", "{{"):
            depth, i = depth + 1, i + 2
        elif two in ("]]", "}}"):
            if depth == 0:
                return text[start:i]
            depth, i = depth - 1, i + 2
        elif text[i] == "|" and depth == 0:
            return text[start:i]
        else:
            i += 1
    return ""


def _infobox_caption(text, start, param):
    """The caption parameter that belongs to image parameter `param`: names run
    image/caption, image_name/image_caption, photo/photo_caption, image2/caption2."""
    base = param.strip().lower().replace(" ", "_")
    number = re.search(r"\d+$", base)
    number = number.group(0) if number else ""
    stem = re.sub(r"_?(?:name|file|image|photo)?\d*$", "", base) or base
    kind = re.sub(r"^(?:image|photo)_", "", base)
    names = {f"caption{number}", f"image_caption{number}", f"image{number}_caption",
             f"photo_caption{number}", f"{base}_caption", f"{stem}_caption{number}",
             f"caption_{base}", f"caption_{kind}", f"imagecaption{number}"}
    if base.startswith("map"):
        names = {f"{base}_caption", f"{stem}_caption{number}"}
    window = text[start:start + 2500]
    for match in re.finditer(r"\|\s*([A-Za-z0-9_ ]+?)\s*=", window):
        if match.group(1).lower().replace(" ", "_") in names:
            return _param_value(text, start + match.end())
    return ""


def _file_name(raw):
    """A file name the way the dumps and Commons key it."""
    name = re.sub(r"[ _‎‏]+", " ", urllib.parse.unquote(html.unescape(raw))).strip()
    return (name[:1].upper() + name[1:]).replace(" ", "_") if name else ""


def article_images(wikitext):
    """(file, caption) pairs in the order the article shows them."""
    text = _COMMENT_RE.sub("", wikitext)
    galleries = [m.span(1) for m in _GALLERY_RE.finditer(text)]
    found, seen = [], {}
    for match in _FILE_RE.finditer(text):
        # A path segment is the end of a web address, not a file on the wiki.
        if text[max(0, match.start() - 1):match.start()] == "/":
            continue
        name = _file_name(match.group(1))
        if not name or "/" in name or len(name.encode()) > 255:
            continue
        before = text[max(0, match.start() - 80):match.start()]
        caption = ""
        if _LINK_OPEN_RE.search(before):
            options = [p.strip() for p in _until_close(text, match.end())]
            if any((w := _WIDTH_RE.match(p)) and int(w.group(1)) <= _ICON_WIDTH for p in options):
                continue
            words = [p for p in options if p and not _LAYOUT_OPTION_RE.match(p)]
            caption = words[-1] if words else ""
        elif _WIDE_IMAGE_RE.search(before):
            # {{wide image|file|width|caption}}, with named arguments anywhere
            positional = [p for p in _until_close(text, match.end())[1:] if not _NAMED_ARG_RE.match(p)]
            caption = positional[1] if len(positional) > 1 else ""
        elif any(a <= match.start() < b for a, b in galleries):
            line = text[match.end():].split("\n", 1)[0].split("</gallery", 1)[0].lstrip()
            if line.startswith("|"):
                parts = [p for p in _split_top(line[1:]) if not _LAYOUT_OPTION_RE.match(p.strip())]
                caption = "|".join(parts)
        param = _PARAM_RE.search(before)
        if param and _EMBLEM_PARAM_RE.search(param.group(1)):
            continue
        if param and not caption:
            caption = _infobox_caption(text, match.end(), param.group(1))
        plain = plain_caption(caption) if caption else None
        if name in seen:
            # A file shown twice keeps its first place and whichever caption it has.
            index = seen[name]
            if plain and not found[index][1]:
                found[index] = (name, plain)
            continue
        if len(found) >= MAX_PER_PAGE:
            continue
        seen[name] = len(found)
        found.append((name, plain))
    return found


def _split_top(text):
    parts, depth, piece, i = [], 0, 0, 0
    while i < len(text):
        two = text[i:i + 2]
        if two in ("[[", "{{"):
            depth, i = depth + 1, i + 2
        elif two in ("]]", "}}"):
            depth, i = depth - 1, i + 2
        else:
            if text[i] == "|" and depth == 0:
                parts.append(text[piece:i])
                piece = i + 1
            i += 1
    return parts + [text[piece:]]


# ── the dump ──────────────────────────────────────────────────

_wanted = frozenset()


def _start_worker(wanted):
    global _wanted
    _wanted = wanted


def _read_stream(raw):
    """Rows of one bzip2 stream, the articles seen, and whether the dump ends here."""
    xml = bz2.decompress(raw)
    rows, articles = [], 0
    for page in _PAGE_RE.findall(xml):
        if b"<ns>0</ns>" not in page or b"<redirect " in page[:2000]:
            continue
        articles += 1
        page_id = int(_ID_RE.search(page).group(1))
        if page_id not in _wanted:
            continue
        body = _TEXT_RE.search(page)
        if not body:
            continue
        wikitext = html.unescape(body.group(1).decode("utf-8", "replace"))
        for position, (name, caption) in enumerate(article_images(wikitext)):
            rows.append((page_id, position, name, caption))
    return rows, articles, b"</mediawiki>" in xml[-200:]


def _request(url, offset=0):
    headers = {"User-Agent": USER_AGENT}
    if offset:
        headers["Range"] = f"bytes={offset}-"
    return urllib.request.Request(url, headers=headers)


def _chunks(url):
    """The file's bytes in order, reopening where a dropped connection left off."""
    offset, size, version, failures = 0, None, None, 0
    while size is None or offset < size:
        try:
            with urllib.request.urlopen(_request(url, offset), timeout=120) as response:
                if offset and response.status != 206:
                    raise RuntimeError(f"{url} was not resumed at byte {offset:,}")
                stamp = response.headers.get("Last-Modified")
                if version is None:
                    version, size = stamp, int(response.headers["Content-Length"])
                    print(f"  {url} ({size / 2**30:.1f} GiB, {stamp})")
                elif stamp != version:
                    raise RuntimeError(f"{url} was replaced while it was being read")
                while chunk := response.read(_CHUNK):
                    offset += len(chunk)
                    failures = 0
                    yield chunk
            if offset < size:
                raise OSError("the connection closed early")
        except (OSError, urllib.error.URLError) as error:
            failures += 1
            if failures > _READ_ATTEMPTS:
                raise
            wait = min(300, 5 * 2**min(failures, 6))
            print(f"  {error} at byte {offset:,}; resuming in {wait}s")
            time.sleep(wait)


def split_streams(chunks):
    """Whole bzip2 streams out of a run of bytes. The first (the site header)
    and every later one begins with the same ten bytes."""
    buffer = bytearray()
    searched = 1
    for chunk in chunks:
        buffer += chunk
        while (cut := buffer.find(_STREAM_MAGIC, searched)) >= 0:
            yield bytes(buffer[:cut])
            del buffer[:cut]
            searched = 1
        searched = max(1, len(buffer) - len(_STREAM_MAGIC) + 1)
    if buffer:
        yield bytes(buffer)


def dump_date(month):
    """The run of the dump started on the 1st: 2026-12 → 20261201."""
    return month.replace("-", "") + "01"


def dump_url(month, name):
    day = dump_date(month)
    return f"{DUMPS}/{day}/enwiki-{day}-{name}"


def dump_finished(month):
    """Whether the month's dump has finished every job an extract reads."""
    url = f"{DUMPS}/{dump_date(month)}/dumpstatus.json"
    try:
        with urllib.request.urlopen(_request(url), timeout=60) as response:
            jobs = json.load(response)["jobs"]
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise
    return all(jobs.get(job, {}).get("status") == "done" for job in DUMP_JOBS)


def _local_files(month):
    """Names of the files English Wikipedia hosts itself."""
    row = re.compile(rb"^\('((?:[^'\\]|\\.)*)',", re.M)
    names = set()
    with urllib.request.urlopen(_request(dump_url(month, "image.sql.gz")), timeout=120) as response:
        for line in gzip.GzipFile(fileobj=response):
            match = row.match(line)
            if match:
                name = re.sub(rb"\\(.)", rb"\1", match.group(1))
                names.add(name.decode("utf-8", "replace"))
    if len(names) < 100_000:
        raise RuntimeError(f"only {len(names):,} local file names read; the dump layout changed")
    return names


def extract(month, cache_dir=CACHE_DIR, max_streams=None, geo_pages=GEO_PAGES_URL):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not dump_finished(month):
        raise RuntimeError(f"the {dump_date(month)} dump has not finished")
    articles_url = dump_url(month, "pages-articles-multistream.xml.bz2")
    start = time.time()
    wanted = frozenset(
        r[0] for r in duckdb.sql(f"SELECT page_id FROM read_parquet('{geo_pages}')").fetchall())
    print(f"  {len(wanted):,} geotagged articles to read")
    local = _local_files(month)
    print(f"  {len(local):,} files hosted on English Wikipedia itself")

    page_ids, positions, names, captions = [], [], [], []
    articles = streams = received = 0
    finished = False

    def take(result):
        nonlocal articles, finished
        rows, seen, last = result
        articles += seen
        finished = finished or last
        for page_id, position, name, caption in rows:
            if name not in local:
                page_ids.append(page_id)
                positions.append(position)
                names.append(name)
                captions.append(caption)

    workers = os.cpu_count() or 2
    with mp.Pool(workers, _start_worker, (wanted,)) as pool:
        pending = deque()
        for raw in split_streams(_chunks(articles_url)):
            received += len(raw)
            pending.append(pool.apply_async(_read_stream, (raw,)))
            streams += 1
            while len(pending) > workers * 4:
                take(pending.popleft().get())
            if streams % 5000 == 0:
                print(f"  ...{received / 2**30:.1f} GiB, {articles:,} articles, "
                      f"{len(names):,} images ({(time.time() - start) / 60:.0f}m)")
            if max_streams and streams >= max_streams:
                break
        while pending:
            take(pending.popleft().get())

    if not max_streams:
        if not finished:
            raise RuntimeError("the dump's closing tag was never read; refusing a partial extract")
        if len(names) < MIN_ROWS:
            raise RuntimeError(f"only {len(names):,} images found; expected {MIN_ROWS:,}")

    table = pa.table({
        "page_id": pa.array(page_ids, pa.int32()),
        "position": pa.array(positions, pa.int16()),
        "file": pa.array(names, pa.string()),
        "caption": pa.array(captions, pa.string()),
    }).replace_schema_metadata({
        "source": articles_url, "dump": dump_date(month), "complete": "false" if max_streams else "true",
        "extracted_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    })
    os.makedirs(cache_dir, exist_ok=True)
    out = os.path.join(cache_dir, f"{'sample-' if max_streams else ''}{month}.parquet")
    pq.write_table(table.sort_by([("page_id", "ascending"), ("position", "ascending")]),
                   out + ".tmp", compression="zstd")
    os.replace(out + ".tmp", out)
    print(f"  {articles:,} articles in {(time.time() - start) / 60:.0f}m → {out}: "
          f"{len(names):,} images, {os.path.getsize(out) / 2**20:.1f} MiB")
    return out


# ── the build's side ──────────────────────────────────────────

def _recent_months(n):
    year, month = date.today().year, date.today().month
    for _ in range(n):
        yield f"{year:04d}-{month:02d}"
        year, month = (year, month - 1) if month > 1 else (year - 1, 12)


def ensure_extract(cache_dir=CACHE_DIR, url_base=CACHE_URL_BASE):
    """The newest extract within MAX_AGE_MONTHS, fetched if it is not local."""
    for month in _recent_months(MAX_AGE_MONTHS):
        path = os.path.join(cache_dir, f"{month}.parquet")
        if os.path.exists(path):
            return path
        if not url_base:
            continue
        os.makedirs(cache_dir, exist_ok=True)
        try:
            with urllib.request.urlopen(_request(f"{url_base}/{month}.parquet"), timeout=120) as r, \
                    open(path + ".tmp", "wb") as out:
                shutil.copyfileobj(r, out)
        except (urllib.error.URLError, OSError) as error:
            print(f"  {url_base}/{month}.parquet: {getattr(error, 'code', error)}")
            continue
        os.replace(path + ".tmp", path)
        print(f"  fetched {month}.parquet")
        return path
    return None


def images_by_page_sql(extract_file):
    """(page_id, article_images) for every page, in article order."""
    return f"""
        SELECT page_id, list({{'file': file, 'caption': caption}} ORDER BY position) AS article_images
        FROM read_parquet('{extract_file}')
        GROUP BY page_id"""


def report(path):
    import duckdb
    duckdb.sql(f"""
        SELECT count(*) AS images, count(DISTINCT page_id) AS pages,
               count(DISTINCT file) AS files,
               round(100.0 * count(caption) / count(*), 1) AS captioned_pct,
               max(position) + 1 AS longest
        FROM read_parquet('{path}')""").show()
    duckdb.sql(f"""
        SELECT page_id, position, file, caption FROM read_parquet('{path}')
        ORDER BY hash(page_id, position) LIMIT 25""").show(max_width=200, max_rows=30)


_COVERAGE = {
    "photos": ("file", "count(*)"),
    "places with a photo": ("page_id", "count(DISTINCT page_id)"),
    "% of photos with a caption": ("caption", "round(100 * count(caption) / count(*), 1)"),
}


def _coverage(path):
    """Each measure whose column the extract has."""
    import duckdb
    # A failed read aborts its connection, so each file gets its own.
    with duckdb.connect() as db:
        extract_file = db.read_parquet(path)
        measures = {name: sql for name, (column, sql) in _COVERAGE.items()
                    if column in extract_file.columns}
        return dict(zip(measures, extract_file.aggregate(", ".join(measures.values())).fetchone()))


def compare(month, cache_dir=CACHE_DIR, url_base=CACHE_URL_BASE):
    """Warn on GitHub about each measure well below the last published month's."""
    import duckdb
    now = _coverage(os.path.join(cache_dir, f"{month}.parquet"))
    for earlier in (m for m in _recent_months(MAX_AGE_MONTHS + 1) if m < month):
        try:
            before = _coverage(f"{url_base}/{earlier}.parquet")
        except duckdb.Error as error:
            print(f"  {earlier} not compared: {str(error).splitlines()[0]}")
            continue
        for name in (n for n in now if n in before):
            line = f"{name}: {now[name]:,} in {month}, {before[name]:,} in {earlier}"
            dropped = now[name] < before[name] * (1 - MAX_DROP)
            print(f"::warning title=Article images dropped::{line}" if dropped else f"  {line}")
        return
    print("  no earlier extract to compare with")


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--extract", action="store_true")
    parser.add_argument("--check-dump", action="store_true")
    parser.add_argument("--month", default=date.today().strftime("%Y-%m"))
    parser.add_argument("--cache-dir", default=CACHE_DIR)
    parser.add_argument("--geo-pages", default=GEO_PAGES_URL)
    parser.add_argument("--max-streams", type=int)
    parser.add_argument("--report", metavar="PARQUET")
    parser.add_argument("--compare", action="store_true")
    args = parser.parse_args()
    if args.check_dump:
        finished = dump_finished(args.month)
        print(f"{dump_date(args.month)} dump {'finished' if finished else 'not finished'}")
        sys.exit(0 if finished else NOT_FINISHED)
    elif args.extract:
        report(extract(args.month, args.cache_dir, args.max_streams, args.geo_pages))
    elif args.report:
        report(args.report)
    elif args.compare:
        compare(args.month, args.cache_dir)
    else:
        parser.error("nothing to do: pass --extract, --report or --compare")


if __name__ == "__main__":
    main()
