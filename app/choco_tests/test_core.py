import asyncio
import unittest
from unittest import mock

from fastapi.testclient import TestClient

from app.choco import invidious
from app.choco.cache import TTLCache
from app.choco.innertube import apply_enrichment, extract_videos
from app.choco.invidious import _normalize_instances, proxy_parallel
from app.choco.main import app
from app.choco.piped import _normalize_search_item, piped_to_invidious
from app.choco.routers.videos import _clean_title_query, _related_from_search


class TTLCacheTests(unittest.IsolatedAsyncioTestCase):
    def test_expiry_lru_and_copy(self):
        now = [100.0]
        cache = TTLCache(default_ttl=10, max_entries=2, copy_values=True, clock=lambda: now[0])
        cache.set("a", {"items": [1]})
        cache.get("a")["items"].append(2)  # mutating a copy must not leak back
        self.assertEqual(cache.get("a"), {"items": [1]})

        cache.set("b", 2)
        cache.get("a")  # a becomes most recent
        cache.set("c", 3)  # evicts b
        self.assertIsNone(cache.get("b"))

        now[0] += 11
        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.peek_stale("c"), 3)

    async def test_get_or_load_single_flight(self):
        cache = TTLCache(default_ttl=60)
        calls = 0

        async def loader():
            nonlocal calls
            calls += 1
            await asyncio.sleep(0.01)
            return {"ok": True}

        results = await asyncio.gather(*[cache.get_or_load("k", loader) for _ in range(5)])
        self.assertEqual(calls, 1)
        self.assertTrue(all(r == {"ok": True} for r in results))


class InvidiousHelpersTests(unittest.IsolatedAsyncioTestCase):
    def test_normalize_instances_dedupes_and_filters(self):
        out = _normalize_instances(
            ["https://a.example/", "https://a.example", "ftp://x", 3, "http://b.example"]
        )
        self.assertEqual(out, ["https://a.example", "http://b.example"])

    async def test_race_prefers_usable_videos_over_faster_empty_answer(self):
        async def fake_try(base, path):
            if base == "https://fast.example":
                return {"data": {"videos": []}, "used_instance": base}
            await asyncio.sleep(0.01)
            return {"data": [{"videoId": "abc", "title": "t"}], "used_instance": base}

        with mock.patch.object(invidious, "get_instances", return_value=["https://fast.example", "https://slow.example"]), \
             mock.patch.object(invidious, "_try_instance", side_effect=fake_try):
            result = await proxy_parallel("search", "/api/v1/search?q=x", prefer="videos", no_cache=True)
        self.assertEqual(result["used_instance"], "https://slow.example")

    async def test_race_survives_one_failing_instance(self):
        async def fake_try(base, path):
            if base == "https://bad.example":
                raise RuntimeError("boom")
            return {"data": {"ok": 1}, "used_instance": base}

        with mock.patch.object(invidious, "get_instances", return_value=["https://bad.example", "https://good.example"]), \
             mock.patch.object(invidious, "_try_instance", side_effect=fake_try):
            result = await proxy_parallel("video", "/api/v1/videos/x", no_cache=True)
        self.assertEqual(result["data"], {"ok": 1})


class PipedTests(unittest.TestCase):
    def test_search_item_normalization(self):
        video = _normalize_search_item({
            "type": "stream",
            "url": "/watch?v=abc123",
            "title": "T",
            "uploaderName": "U",
            "uploaderUrl": "/channel/UCxyz",
            "duration": 60,
            "views": 5,
        })
        self.assertEqual(video["videoId"], "abc123")
        self.assertEqual(video["authorId"], "UCxyz")
        self.assertIsNone(_normalize_search_item({"type": "stream", "url": "/nope"}))

        playlist = _normalize_search_item({"type": "playlist", "url": "/playlist?list=PL1&x=1", "name": "P", "videos": 3})
        self.assertEqual(playlist["playlistId"], "PL1")
        self.assertEqual(playlist["videoCount"], 3)

    def test_piped_streams_to_invidious_shape(self):
        out = piped_to_invidious({
            "title": "Hello",
            "uploader": "Chan",
            "uploaderUrl": "/channel/UC1",
            "uploaderSubscriberCount": 12000,
            "relatedStreams": [
                {"type": "stream", "url": "/watch?v=rel1", "title": "R", "uploaderUrl": "/channel/UC2"},
                {"type": "channel", "url": "/channel/UC9"},
            ],
        })
        self.assertEqual(out["authorId"], "UC1")
        self.assertEqual(out["subCountText"], "12K")
        self.assertEqual([r["videoId"] for r in out["recommendedVideos"]], ["rel1"])


class InnertubeTests(unittest.TestCase):
    def test_extract_and_enrich_missing_ids_by_title(self):
        payload = {
            "current_tab": {"content": {"contents": [
                {"content": {"content_type": "VIDEO", "content_id": "vid_1",
                             "metadata": {"title": {"text": "同じタイトルの動画です長め"}}}},
                {"type": "ContinuationItem", "endpoint": {"payload": {"token": "TOK"}}},
            ]}},
        }
        items, token = extract_videos(payload)
        self.assertEqual(items[0]["videoId"], "vid_1")
        self.assertEqual(token, "TOK")

        inv = {"videos": [{"title": "同じタイトルの動画です長め", "videoId": ""}], "continuation": None}
        enriched = apply_enrichment(inv, items, "UC1")
        self.assertEqual(enriched["videos"][0]["videoId"], "vid_1")
        self.assertEqual(inv["videos"][0]["videoId"], "")  # input not mutated


class VideoHelpersTests(unittest.TestCase):
    def test_clean_title_query_strips_decorations(self):
        self.assertEqual(_clean_title_query("【歌ってみた】 曲名 | 作者"), "曲名 作者")

    def test_related_filters_self_and_non_video(self):
        data = [
            {"type": "channel", "videoId": "c"},
            {"type": "video", "videoId": "self", "title": "x"},
            {"type": "video", "videoId": "ok", "title": "y"},
        ]
        self.assertEqual([r["videoId"] for r in _related_from_search(data, "self")], ["ok"])


class RouterTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_healthz(self):
        self.assertEqual(self.client.get("/healthz").json()["ok"], True)

    def test_playlist_forwards_path_and_query(self):
        mocked = mock.AsyncMock(return_value={"data": {"title": "P", "videos": []}})
        with mock.patch("app.choco.routers.playlists.proxy_parallel", mocked):
            resp = self.client.get("/api/playlists/PL123?page=2")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(mocked.await_args.args, ("playlist", "/api/v1/playlists/PL123?page=2"))

    def test_search_forwards_all_params(self):
        mocked = mock.AsyncMock(return_value={"data": []})
        with mock.patch("app.choco.routers.search.proxy_parallel", mocked):
            self.client.get("/api/search?q=a%20b&type=video&region=JP")
        path = mocked.await_args.args[1]
        self.assertTrue(path.startswith("/api/v1/search?"))
        self.assertIn("q=a+b", path)
        self.assertIn("region=JP", path)

    def test_upstream_failure_returns_safe_error(self):
        mocked = mock.AsyncMock(side_effect=RuntimeError("secret internal detail"))
        with mock.patch("app.choco.routers.videos.proxy_parallel", mocked):
            resp = self.client.get("/api/videos/abc")
        self.assertEqual(resp.status_code, 502)
        self.assertNotIn("secret", resp.text)


if __name__ == "__main__":
    unittest.main()
