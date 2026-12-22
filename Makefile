.PHONY: download extract tiles search validate build release upload clean \
	pageviews pageviews-check osm osm-report upload-pageviews upload-osm \
	article-images upload-article-images

DUMP_BASE   := https://dumps.wikimedia.org/enwiki/latest
DUMP_DIR    := data/dumps
# Wikipedia SQL dumps (Wikidata truthy NT dump is streamed in-pipeline)
DUMPS       := geo_tags page page_props linktarget pagelinks
PARQUET     := data/wikipedia_geotagged.parquet
PMTILES     := data/wikipedia_geotagged.pmtiles
SEARCH      := data/wikipedia_search.parquet
TIPPECANOE  ?= tippecanoe
# Caches the build joins; each is filled by its own workflow (see README).
PV_MONTH    ?= $(shell date -v-1m +%Y-%m 2>/dev/null || date -d "last month" +%Y-%m)
PV_CACHE    := data/pageviews/en
OSM_MONTH   ?= $(shell date +%Y-%m)
OSM_SOURCE  ?= $(PARQUET)
OSM_TOP     ?= 2000
IMAGES_MONTH ?= $(shell date +%Y-%m)
IMAGES_CACHE := data/article_images/en

download:
	mkdir -p $(DUMP_DIR)
	@for f in $(DUMPS); do \
		echo "Downloading enwiki-latest-$$f.sql.gz..."; \
		curl -f#L --retry 5 --retry-delay 10 -C - -o $(DUMP_DIR)/enwiki-latest-$$f.sql.gz \
			$(DUMP_BASE)/enwiki-latest-$$f.sql.gz || exit 1; \
	done
	@echo "All downloads complete."

extract: $(PARQUET)
$(PARQUET): scripts/extract.py
	uv run python scripts/extract.py

tiles: $(PARQUET)
	duckdb -c " \
		LOAD spatial; \
		COPY ( \
			SELECT \
				'Feature' AS type, \
				ST_AsGeoJSON(geometry)::JSON AS geometry, \
				json_object( \
					'page_id', page_id, \
					'label', label, \
					'inlink_count', inlink_count, \
					'instance_of_qid', instance_of_qid \
				) AS properties \
			FROM '$(PARQUET)' \
		) TO STDOUT (FORMAT json, ARRAY false); \
	" | $(TIPPECANOE) \
		-o $(PMTILES) -f -l wikipedia \
		--name="Wikipedia Geotagged Articles" \
		--attribution="Wikipedia/Wikidata, CC BY-SA 4.0" \
		--minimum-zoom=0 -zg \
		--drop-by-attribute-as-needed=inlink_count \
		--extend-zooms-if-still-dropping \
		--maximum-tile-features=500000 \
		-r1

validate: $(PARQUET)
	uv run python scripts/validate.py

search: $(PARQUET)
	duckdb -c " \
		COPY ( \
			SELECT \
				lower(label) AS label, \
				bbox.xmin AS lon, \
				bbox.ymin AS lat, \
				inlink_count \
			FROM '$(PARQUET)' \
			ORDER BY label \
		) TO '$(SEARCH)' (FORMAT PARQUET, COMPRESSION ZSTD); \
	"

pageviews:
	uv run python scripts/pageviews.py --month $(PV_MONTH)

pageviews-check: $(PARQUET)
	uv run python scripts/pageviews.py --check $(PARQUET)

osm:
	uv run python scripts/osm_extent.py --extract --month $(OSM_MONTH)

osm-report:
	uv run python scripts/osm_extent.py --report --source $(OSM_SOURCE) --top $(OSM_TOP)

article-images:
	uv run python scripts/article_images.py --extract --month $(IMAGES_MONTH)

build: extract tiles search validate
	@echo "Build complete."

release:
	@TAG=$$(date +v%Y-%m-%d); \
	echo "Creating release $$TAG..."; \
	gh release view $$TAG >/dev/null 2>&1 || \
		gh release create $$TAG \
			--target $$(git rev-parse HEAD) \
			--title "Wikipedia Geo $$TAG" \
			--notes "Monthly rebuild from Wikipedia dumps."; \
	gh release upload $$TAG \
		$(PARQUET) \
		$(PMTILES) \
		$(SEARCH) \
		--clobber

upload-pageviews:
	wrangler r2 object put wiki-geoparquet/pageviews/en/$(PV_MONTH).parquet \
		--file $(PV_CACHE)/$(PV_MONTH).parquet --content-type application/vnd.apache.parquet --remote

upload-osm:
	wrangler r2 object put wiki-geoparquet/osm/extent-$(OSM_MONTH).parquet \
		--file data/osm/extent-$(OSM_MONTH).parquet --content-type application/vnd.apache.parquet --remote

upload-article-images:
	wrangler r2 object put wiki-geoparquet/article_images/en/$(IMAGES_MONTH).parquet \
		--file $(IMAGES_CACHE)/$(IMAGES_MONTH).parquet --content-type application/vnd.apache.parquet --remote

upload:
	wrangler r2 object put wiki-geoparquet/v2/wikipedia_geotagged.parquet \
		--file $(PARQUET) --content-type application/vnd.apache.parquet --remote
	wrangler r2 object put wiki-geoparquet/v2/wikipedia_geotagged.pmtiles \
		--file $(PMTILES) --content-type application/vnd.pmtiles --remote
	wrangler r2 object put wiki-geoparquet/v2/wikipedia_search.parquet \
		--file $(SEARCH) --content-type application/vnd.apache.parquet --remote

clean:
	rm -f data/*.parquet data/*.pmtiles
