"""
Data quality checks for wiki-geoparquet outputs.

Validates the GeoParquet file for:
  - Row count within expected range
  - No null geometries, valid coordinate ranges
  - Inlink and page_len distribution sanity
  - Wikidata enrichment coverage (instance_of, country, population)
  - gt_type coverage
  - Spot checks for well-known articles
  - GeoParquet metadata present
  - pageviews_month: nullable integer, month range recorded, known pages in range
  - extent_km / area_km2 / osm_source: nullable, consistent, known feature in range
"""

import json
import os
import sys

import duckdb

sys.stdout.reconfigure(line_buffering=True)

PARQUET_FILE = "data/wikipedia_geotagged.parquet"

# Well-known articles that must exist
SPOT_CHECKS = [
    "Eiffel Tower",
    "Statue of Liberty",
    "Great Wall of China",
    "Machu Picchu",
    "Taj Mahal",
    "Colosseum",
    "Sydney Opera House",
]

EXPECTED_ROW_RANGE = (400_000, 3_000_000)


def main():
    print("=" * 60)
    print("wiki-geoparquet — Validate")
    print("=" * 60)

    if not os.path.exists(PARQUET_FILE):
        print(f"FAIL: {PARQUET_FILE} not found")
        sys.exit(1)

    db = duckdb.connect()
    db.execute("INSTALL spatial; LOAD spatial;")

    n = db.execute(f"SELECT count(*) FROM '{PARQUET_FILE}'").fetchone()[0]
    passed = 0
    failed = 0

    def check(name, condition, detail=""):
        nonlocal passed, failed
        if condition:
            passed += 1
            print(f"  PASS: {name}")
        else:
            failed += 1
            print(f"  FAIL: {name} — {detail}")

    # Row count
    print(f"\n→ Row count: {n:,}")
    check("Row count in range",
          EXPECTED_ROW_RANGE[0] <= n <= EXPECTED_ROW_RANGE[1],
          f"expected {EXPECTED_ROW_RANGE[0]:,}-{EXPECTED_ROW_RANGE[1]:,}")

    # Geometry validation
    null_geom = db.execute(f"""
        SELECT count(*) FROM '{PARQUET_FILE}' WHERE geometry IS NULL
    """).fetchone()[0]
    check("No null geometries", null_geom == 0, f"{null_geom} nulls")

    bad_coords = db.execute(f"""
        SELECT count(*) FROM '{PARQUET_FILE}'
        WHERE ST_X(geometry) < -180 OR ST_X(geometry) > 180
           OR ST_Y(geometry) < -90  OR ST_Y(geometry) > 90
    """).fetchone()[0]
    check("All coordinates valid", bad_coords == 0, f"{bad_coords} out of range")

    # GeoParquet metadata
    geo_meta_row = db.execute(f"""
        SELECT value FROM parquet_kv_metadata('{PARQUET_FILE}') WHERE key = 'geo'
    """).fetchone()
    geo_meta = geo_meta_row[0] if geo_meta_row else None
    geo = json.loads(geo_meta) if geo_meta else {}
    geom_col = geo.get("columns", {}).get("geometry", {})

    check("GeoParquet 'geo' metadata present", geo_meta is not None)
    if geo_meta:
        check("Primary column is 'geometry'",
              geo.get("primary_column") == "geometry")
        check("Geometry encoding is WKB",
              geom_col.get("encoding") == "WKB")

    has_bbox = "covering" in geom_col
    check("Has covering bbox metadata", has_bbox,
          "missing — spatial predicate pushdown will not work")

    if has_bbox:
        bbox_col = db.execute(f"""
            SELECT count(*) FROM parquet_schema('{PARQUET_FILE}') WHERE name = 'bbox'
        """).fetchone()[0]
        check("bbox struct column exists", bbox_col > 0, "covering declared but bbox column missing")

    # instance_of_qid is optional — older parquet files predate it. Skip the
    # related checks rather than blowing up with a DuckDB binder error.
    schema_cols = {row[0] for row in db.execute(
        f"SELECT name FROM parquet_schema('{PARQUET_FILE}')"
    ).fetchall()}
    has_qid_col = "instance_of_qid" in schema_cols

    # Wikidata enrichment coverage
    enrichment = db.execute(f"""
        SELECT
            count(*) FILTER (WHERE instance_of != ''),
            count(*) FILTER (WHERE country != ''),
            count(*) FILTER (WHERE population IS NOT NULL),
            count(*) FILTER (WHERE geonames_id != '')
        FROM '{PARQUET_FILE}'
    """).fetchone()
    with_instance, with_country, with_pop, with_geonames = enrichment

    check("instance_of populated for >30%",
          with_instance > n * 0.3,
          f"only {with_instance:,} ({100 * with_instance / n:.0f}%)")
    check("country populated for >30%",
          with_country > n * 0.3,
          f"only {with_country:,} ({100 * with_country / n:.0f}%)")

    # Reject unresolved raw Q-IDs — label resolution must succeed for every value.
    raw_qids = db.execute(f"""
        SELECT
            count(*) FILTER (WHERE instance_of ~ '^Q[0-9]+$'),
            count(*) FILTER (WHERE country ~ '^Q[0-9]+$')
        FROM '{PARQUET_FILE}'
    """).fetchone()
    raw_instance_qids, raw_country_qids = raw_qids
    check("instance_of has no raw Q-IDs",
          raw_instance_qids == 0,
          f"{raw_instance_qids:,} rows contain unresolved Q-IDs")
    check("country has no raw Q-IDs",
          raw_country_qids == 0,
          f"{raw_country_qids:,} rows contain unresolved Q-IDs")

    with_instance_qid = None
    if has_qid_col:
        qid_stats = db.execute(f"""
            SELECT
                count(*) FILTER (WHERE instance_of_qid != ''),
                count(*) FILTER (WHERE instance_of_qid != '' AND instance_of_qid !~ '^Q[0-9]+$'),
                count(*) FILTER (WHERE instance_of != '' AND instance_of_qid = '')
            FROM '{PARQUET_FILE}'
        """).fetchone()
        with_instance_qid, malformed_qid_col, orphan_label = qid_stats

        check("instance_of_qid populated for >30%",
              with_instance_qid > n * 0.3,
              f"only {with_instance_qid:,} ({100 * with_instance_qid / n:.0f}%)")
        check("instance_of_qid values are Q-IDs",
              malformed_qid_col == 0,
              f"{malformed_qid_col:,} rows have non-QID values in instance_of_qid")
        # One-way invariant only: every resolved label came from a QID, so a
        # populated instance_of must have a populated instance_of_qid. The
        # reverse is allowed — _resolve_qid_labels() intentionally clears
        # instance_of when no English label exists, and the raw QID survives
        # in instance_of_qid on purpose.
        check("instance_of entries all have QIDs",
              orphan_label == 0,
              f"{orphan_label:,} rows have a label but no instance_of_qid")

    print(f"\n  Wikidata enrichment:")
    print(f"    instance_of:     {with_instance:>8,} ({100 * with_instance / n:.0f}%)")
    if with_instance_qid is not None:
        print(f"    instance_of_qid: {with_instance_qid:>8,} ({100 * with_instance_qid / n:.0f}%)")
    else:
        print(f"    instance_of_qid:  (column not present in this parquet)")
    print(f"    country:         {with_country:>8,} ({100 * with_country / n:.0f}%)")
    print(f"    population:      {with_pop:>8,} ({100 * with_pop / n:.0f}%)")
    print(f"    geonames_id:     {with_geonames:>8,} ({100 * with_geonames / n:.0f}%)")

    # instance_of breakdown
    instance_rows = db.execute(f"""
        SELECT instance_of, count(*) AS cnt FROM '{PARQUET_FILE}'
        WHERE instance_of != ''
        GROUP BY instance_of ORDER BY cnt DESC
    """).fetchall()
    print(f"\n  instance_of breakdown (top 15):")
    for inst, cnt in instance_rows[:15]:
        print(f"    {inst:<30} {cnt:>8,} ({100 * cnt / n:.1f}%)")

    # gt_type coverage (supplementary from geo_tags)
    gt_rows = db.execute(f"""
        SELECT gt_type, count(*) AS cnt FROM '{PARQUET_FILE}'
        GROUP BY gt_type ORDER BY cnt DESC
    """).fetchall()
    with_gt = sum(cnt for gt, cnt in gt_rows if gt)

    print(f"\n  gt_type (supplementary, from geo_tags):")
    print(f"    populated: {with_gt:,} ({100 * with_gt / n:.0f}%)")
    for gt, cnt in gt_rows[:10]:
        print(f"    {gt or '(empty)':<20} {cnt:>8,} ({100 * cnt / n:.1f}%)")

    # Inlink distribution
    inlink_stats = db.execute(f"""
        SELECT
            max(inlink_count),
            count(*) FILTER (WHERE inlink_count > 0),
            count(*) FILTER (WHERE inlink_count >= 50),
            count(*) FILTER (WHERE inlink_count >= 500),
            count(*) FILTER (WHERE inlink_count >= 2000),
            count(*) FILTER (WHERE inlink_count >= 5000)
        FROM '{PARQUET_FILE}'
    """).fetchone()
    max_inlink, with_inlinks, above_50, above_500, above_2000, above_5000 = inlink_stats

    check("Top article has >10K inlinks", max_inlink > 10_000,
          f"max is {max_inlink:,}")
    check(">50% articles have inlinks", with_inlinks > n * 0.5,
          f"only {with_inlinks:,} ({100 * with_inlinks / n:.0f}%)")

    print(f"\n  Inlink distribution (PMTiles zoom tier thresholds):")
    print(f"    >= 5000 (zoom 0-1):   {above_5000:>8,}")
    print(f"    >= 2000 (zoom 2-3):   {above_2000:>8,}")
    print(f"    >= 500  (zoom 4-6):   {above_500:>8,}")
    print(f"    >= 50   (zoom 7-10):  {above_50:>8,}")
    print(f"    all     (zoom 11-14): {n:>8,}")

    # Elevation checks
    elev_stats = db.execute(f"""
        SELECT
            min(elevation), max(elevation), avg(elevation),
            count(*) FILTER (WHERE elevation IS NOT NULL)
        FROM '{PARQUET_FILE}'
    """).fetchone()
    elev_min, elev_max, elev_avg, elev_count = elev_stats
    check("Elevation column populated",
          elev_count == n,
          f"only {elev_count:,} of {n:,} have elevation")
    check("Elevation range plausible (min > -12000)",
          elev_min is not None and elev_min > -12000,
          f"min elevation is {elev_min}")
    check("Elevation range plausible (max < 9000)",
          elev_max is not None and elev_max < 9000,
          f"max elevation is {elev_max}")
    print(f"\n  Elevation: min {elev_min:,}m, max {elev_max:,}m, avg {elev_avg:,.0f}m")

    machu_elev = db.execute(f"""
        SELECT elevation FROM '{PARQUET_FILE}' WHERE label = 'Machu Picchu'
    """).fetchone()
    if machu_elev:
        check("Machu Picchu elevation ~2400m",
              1800 < machu_elev[0] < 3000,
              f"got {machu_elev[0]}m")

    # Page length distribution
    page_stats = db.execute(f"""
        SELECT avg(page_len), max(page_len) FROM '{PARQUET_FILE}'
    """).fetchone()
    print(f"\n  Page length: avg {page_stats[0]:,.0f} bytes, "
          f"max {page_stats[1]:,} bytes")

    # Image coverage
    coverage = db.execute(f"""
        SELECT
            count(*) FILTER (WHERE qid != ''),
            count(*) FILTER (WHERE image_url != ''),
            count(*) FILTER (WHERE len(related_images) > 0)
        FROM '{PARQUET_FILE}'
    """).fetchone()
    with_qid, with_image, with_related = coverage
    print(f"\n  Coverage:")
    print(f"    With QID:           {with_qid:>8,} ({100 * with_qid / n:.0f}%)")
    print(f"    With image:         {with_image:>8,} ({100 * with_image / n:.0f}%)")
    print(f"    With related_images:{with_related:>8,} ({100 * with_related / n:.0f}%)")
    print(f"    With inlinks:       {with_inlinks:>8,} ({100 * with_inlinks / n:.0f}%)")
    if "article_images" in schema_cols:
        with_photos, photos, captioned = db.execute(f"""
            SELECT count(*) FILTER (WHERE len(article_images) > 0), sum(len(article_images)),
                   sum(len(list_filter(article_images, i -> i.caption IS NOT NULL)))
            FROM '{PARQUET_FILE}'
        """).fetchone()
        print(f"    With article_images:{with_photos:>8,} ({100 * with_photos / n:.0f}%), "
              f"{photos or 0:,} images, {captioned or 0:,} captioned")

    # Pageviews
    print(f"\n→ Pageviews:")
    col_types = {row[0]: row[1] for row in db.execute(
        f"SELECT name, type FROM parquet_schema('{PARQUET_FILE}')"
    ).fetchall()}
    check("pageviews_month column exists", "pageviews_month" in col_types)
    if "pageviews_month" in col_types:
        check("pageviews_month is INT32", col_types["pageviews_month"] == "INT32",
              f"got {col_types['pageviews_month']}")
        months_row = db.execute(f"""
            SELECT value FROM parquet_kv_metadata('{PARQUET_FILE}')
            WHERE key = 'pageviews_months'
        """).fetchone()
        months = [m for m in (months_row[0].decode() if months_row else "").split(",") if m]
        check("pageviews month range recorded", months_row is not None)
        with_views, null_views = db.execute(f"""
            SELECT count(pageviews_month), count(*) - count(pageviews_month)
            FROM '{PARQUET_FILE}'
        """).fetchone()
        print(f"    months: {months[0] + '..' + months[-1] if months else '(none)'} "
              f"({len(months)}); populated {with_views:,} ({100 * with_views / n:.0f}%), "
              f"null {null_views:,}")
        if months:
            check("pageviews_month populated for >50%", with_views > n * 0.5,
                  f"only {with_views:,} ({100 * with_views / n:.0f}%)")
            check("pageviews_month is nullable (some rows null)", null_views > 0,
                  "every row has a value; pages the dump never saw should be null")
            for name, lo, hi in (("Mount Rushmore", 10_000, 1_000_000),
                                 ("Coon Rapids Dam", 50, 5_000)):
                row = db.execute(f"""
                    SELECT pageviews_month FROM '{PARQUET_FILE}' WHERE label = ?
                """, [name]).fetchone()
                check(f"'{name}' pageviews_month in {lo:,}..{hi:,}",
                      row is not None and row[0] is not None and lo <= row[0] <= hi,
                      f"got {row[0] if row else 'no row'}")
        else:
            print("    WARNING: no pageview months were joined; value checks skipped")

    # OSM extent
    print(f"\n→ OSM extent:")
    for col, typ in (("extent_km", "FLOAT"), ("area_km2", "FLOAT"), ("osm_source", "BYTE_ARRAY")):
        check(f"{col} column is {typ}", col_types.get(col) == typ,
              f"got {col_types.get(col, 'missing')}")
    if {"extent_km", "area_km2", "osm_source"} <= set(col_types):
        with_extent, with_area, inconsistent, bad = db.execute(f"""
            SELECT
                count(extent_km),
                count(area_km2),
                count(*) FILTER (WHERE (extent_km IS NULL) != (osm_source IS NULL)
                                    OR (area_km2 IS NOT NULL AND extent_km IS NULL)),
                count(*) FILTER (WHERE extent_km <= 0 OR extent_km > 20000 OR area_km2 <= 0)
            FROM '{PARQUET_FILE}'
        """).fetchone()
        print(f"    extent_km {with_extent:,} ({100 * with_extent / n:.1f}%), "
              f"area_km2 {with_area:,} ({100 * with_area / n:.1f}%)")
        check("extent_km, area_km2 and osm_source agree", inconsistent == 0,
              f"{inconsistent:,} rows have one without the other")
        check("extent_km and area_km2 are positive and plausible", bad == 0,
              f"{bad:,} rows out of range")
        row = db.execute(f"""
            SELECT extent_km, area_km2 FROM '{PARQUET_FILE}' WHERE label = 'Lake Superior'
        """).fetchone()
        if row and row[0] is not None:
            check("Lake Superior extent_km ~560 km", 500 <= row[0] <= 700, f"got {row[0]}")
        else:
            print("    Lake Superior has no extent yet (cache not filled); skipped")

    # Spot checks
    print(f"\n→ Spot checks:")
    for name in SPOT_CHECKS:
        found = db.execute(f"""
            SELECT count(*) FROM '{PARQUET_FILE}' WHERE label = ?
        """, [name]).fetchone()[0]
        check(f"'{name}' exists", found > 0, "not found")

    db.close()

    # Summary
    print(f"\n{'=' * 60}")
    print(f"Results: {passed} passed, {failed} failed")
    if failed:
        sys.exit(1)
    print("All checks passed!")


if __name__ == "__main__":
    main()
