import bz2
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import article_images as ai


class Captions(unittest.TestCase):
    def test_markup_becomes_plain_text(self):
        self.assertEqual(
            ai.plain_caption("The ''[[Sprague River|river]]'' in {{convert|10|km}} view<ref>x</ref>"),
            "The river in 10 km view")

    def test_unreadable_template_drops_the_caption(self):
        self.assertIsNone(ai.plain_caption("Built in {{some odd template|a|b}}"))

    def test_pictures_inside_a_caption_leave_no_size_behind(self):
        self.assertEqual(
            ai.plain_caption("Peter Pellegrini, [[File:Flag of Slovakia.svg|20x20px]] President since 2024"),
            "Peter Pellegrini, President since 2024")
        self.assertEqual(ai.plain_caption("Line 7 platform 300px Line 8 platform"), "Line 7 platform Line 8 platform")
        self.assertEqual(ai.plain_caption("Logo with Klingon /r/ character (19x19px) at upper right"),
                         "Logo with Klingon /r/ character at upper right")

    def test_file_names_and_settings_are_not_captions(self):
        self.assertIsNone(ai.plain_caption("El Coto (Somiedo, Asturias).jpg"))
        self.assertIsNone(ai.plain_caption("image_alt=An aerial view of a castle"))
        self.assertIsNone(ai.plain_caption("name=Pine Creek Park Bridge"))

    def test_doubled_commas_close_up(self):
        self.assertEqual(ai.plain_caption("Ashbury water reservoir,, in October 2008"),
                         "Ashbury water reservoir, in October 2008")

    def test_no_words_is_no_caption(self):
        self.assertIsNone(ai.plain_caption("2004"))


class Images(unittest.TestCase):
    def test_link_caption_is_the_last_word_argument(self):
        self.assertEqual(
            ai.article_images("[[File:a_b.jpg|thumb|250px|alt=An alt|The [[Lake|lake]] at dusk]]"),
            [("A_b.jpg", "The lake at dusk")])

    def test_link_without_words_has_no_caption(self):
        self.assertEqual(ai.article_images("[[Image:A.JPG|thumb|right]] next"), [("A.JPG", None)])

    def test_gallery_lines(self):
        self.assertEqual(
            ai.article_images("<gallery mode=packed>\nFile:One.jpg|First [[a|b]]\nTwo.jpg\n</gallery>"),
            [("One.jpg", "First b"), ("Two.jpg", None)])

    def test_infobox_images_take_their_own_captions(self):
        text = ("{{Infobox river\n| image = Up.jpg\n| image_caption = Upstream\n"
                "| map = Basin.jpg\n| map_caption = The basin\n}}")
        self.assertEqual(ai.article_images(text), [("Up.jpg", "Upstream"), ("Basin.jpg", "The basin")])

    def test_numbered_parameters(self):
        text = "{{multiple image\n| image1 = A.jpg\n| caption1 = One\n| image2 = B.jpg\n| caption2 = Two\n}}"
        self.assertEqual(ai.article_images(text), [("A.jpg", "One"), ("B.jpg", "Two")])

    def test_captions_named_for_the_kind_of_image(self):
        text = "{{Infobox lake\n| image_bathymetry = Lake from space.jpg\n| caption_bathymetry = From space\n}}"
        self.assertEqual(ai.article_images(text), [("Lake_from_space.jpg", "From space")])

    def test_wide_image_caption(self):
        text = "{{Wide image|Pan 1915.jpg|1000px|alt=A view|The [[Mississippi River|Mississippi]] riverfront}}"
        self.assertEqual(ai.article_images(text), [("Pan_1915.jpg", "The Mississippi riverfront")])
        text = "{{wide image|Pan.jpg|1000px|align-cap=center}}"
        self.assertEqual(ai.article_images(text), [("Pan.jpg", None)])

    def test_percent_encoded_names_are_decoded(self):
        text = "[[File:Revoluci%C3%B3_de_1881_d%27Andorra.jpg|thumb|A revolt]]"
        self.assertEqual(ai.article_images(text), [("Revolució_de_1881_d'Andorra.jpg", "A revolt")])
        self.assertEqual(ai.article_images("{{cite web|url=x?id=%2Fdata%2FPTIFF%2F00000052.tif}}"), [])

    def test_map_without_caption_does_not_borrow_the_photos(self):
        text = "{{Infobox\n| map = M.jpg\n| image = P.jpg\n| caption = A photo\n}}"
        self.assertEqual(ai.article_images(text), [("M.jpg", None), ("P.jpg", "A photo")])

    def test_order_and_repeats(self):
        text = "[[File:A.jpg]] [[File:B.jpg|thumb|Bee]] [[File:A.jpg|thumb|Ay]]"
        self.assertEqual(ai.article_images(text), [("A.jpg", "Ay"), ("B.jpg", "Bee")])

    def test_comments_and_web_addresses_are_not_images(self):
        text = "<!-- [[File:Old.jpg]] --> [https://example.org/pic/photo.jpg a page]"
        self.assertEqual(ai.article_images(text), [])

    def test_icons_and_emblems_are_passed_over(self):
        text = "[[File:Arms.jpg|16px]] {{Infobox\n| image_seal = Seal.jpg\n| image = P.jpg\n| caption =\n}}"
        self.assertEqual(ai.article_images(text), [("P.jpg", None)])

    def test_loosely_spaced_markup(self):
        self.assertEqual(
            ai.article_images("<gallery>\nImage:A_b.jpg | Amphitheatre\n</gallery>"),
            [("A_b.jpg", "Amphitheatre")])
        text = ("{{Infobox noble\n|name=W\n|image =W Charter.JPG\n"
                "|caption=W gives his charter to [[Tewkesbury Abbey]]. ''Book'', [[Bodleian Library]]\n}}")
        self.assertEqual(
            ai.article_images(text),
            [("W_Charter.JPG", "W gives his charter to Tewkesbury Abbey. Book, Bodleian Library")])

    def test_small_text_templates(self):
        self.assertEqual(ai.plain_caption("Perry {{circa}} 1954, [[X]]{{'s}} view"), "Perry c. 1954, X's view")


class Streams(unittest.TestCase):
    def test_streams_split_across_chunk_edges(self):
        parts = [bz2.compress(bytes([65 + i]) * 5000) for i in range(4)]
        blob = b"".join(parts)
        for size in (1, 7, 64, len(blob)):
            chunks = [blob[i:i + size] for i in range(0, len(blob), size)]
            self.assertEqual(list(ai.split_streams(chunks)), parts)


class Dump(unittest.TestCase):
    def _status(self, **jobs):
        body = json.dumps({"jobs": {k: {"status": v} for k, v in jobs.items()}}).encode()
        return mock.patch.object(ai.urllib.request, "urlopen", return_value=io.BytesIO(body))

    def test_a_month_reads_the_dump_started_on_its_first(self):
        self.assertEqual(
            ai.dump_url("2026-12", "image.sql.gz"),
            "https://dumps.wikimedia.org/enwiki/20261201/enwiki-20261201-image.sql.gz")

    def test_finished_when_every_job_read_is_done(self):
        with self._status(articlesmultistreamdumprecombine="done", imagetable="done"):
            self.assertTrue(ai.dump_finished("2026-12"))

    def test_not_finished_while_a_job_runs(self):
        with self._status(articlesmultistreamdumprecombine="in-progress", imagetable="done"):
            self.assertFalse(ai.dump_finished("2026-12"))

    def test_not_finished_before_the_run_exists(self):
        missing = urllib.error.HTTPError("u", 404, "Not Found", {}, None)
        with mock.patch.object(ai.urllib.request, "urlopen", side_effect=missing):
            self.assertFalse(ai.dump_finished("2027-01"))


class Compare(unittest.TestCase):
    MONTHS = ["2027-01", "2026-12", "2026-11"]

    def _compare(self, now, **published):
        """What a comparison prints, given each month's (page_id, caption) rows."""
        with tempfile.TemporaryDirectory() as local, tempfile.TemporaryDirectory() as remote:
            self._write(f"{local}/2027-01.parquet", now)
            for month, rows in published.items():
                self._write(f"{remote}/{month[1:].replace('_', '-')}.parquet", rows)
            with mock.patch.object(ai, "_recent_months", return_value=self.MONTHS), \
                    contextlib.redirect_stdout(io.StringIO()) as out:
                ai.compare("2027-01", local, remote)
        return out.getvalue()

    def _write(self, path, rows):
        columns = {"page_id": [r[0] for r in rows], "file": ["A.jpg"] * len(rows)}
        if any(len(r) > 1 for r in rows):
            columns["caption"] = pa.array([r[1] for r in rows], pa.string())
        pq.write_table(pa.table(columns), path)

    def test_a_large_drop_warns_for_each_measure(self):
        before = [(i, "Words") for i in range(100)]
        out = self._compare([(i, None if i < 10 else "Words") for i in range(90)], m2026_12=before)
        self.assertEqual(out.count("::warning"), 3)
        self.assertIn("::photos: 90 in 2027-01, 100 in 2026-12", out)

    def test_a_small_drop_does_not_warn(self):
        before = [(i, "Words") for i in range(100)]
        out = self._compare(before[:96], m2026_12=before)
        self.assertNotIn("::warning", out)
        self.assertIn("photos: 96 in 2027-01, 100 in 2026-12", out)

    def test_a_skipped_month_compares_with_the_one_before_it(self):
        rows = [(i, "Words") for i in range(100)]
        self.assertIn("100 in 2026-11", self._compare(rows[:50], m2026_11=rows))

    def test_nothing_published_before(self):
        self.assertIn("no earlier extract", self._compare([(1, "Words")]))

    def test_an_earlier_month_without_captions_or_rows(self):
        now = [(i, "Words") for i in range(50)]
        out = self._compare(now, m2026_12=[(i,) for i in range(100)])
        self.assertEqual(out.count("::warning"), 2)
        self.assertNotIn("caption", out)
        self.assertNotIn("::warning", self._compare(now, m2026_12=[]))


if __name__ == "__main__":
    unittest.main()
