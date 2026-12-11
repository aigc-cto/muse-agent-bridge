"""Offline tests for QQ inbound image receiving (v1.0.5).

No network or credentials are used. Attachment parsing, download
(through a fake downloader), ingest recording and payload shaping are
driven through the real adapter functions; the real HTTP download is
tested with a mocked urlopen.
"""
import io
import os
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

from bridge_core import queue as queue_core
from bridge_core import qq as qq_adapter

GROUP_OPENID = "GROUP_OPENID_TEST"
USER_OPENID = "USER_OPENID_OWNER"
BOT_USER_ID = "BOT_USER_ID_TEST"


def _fresh_state():
    state = {}
    queue_core.ensure_state(state)
    return state


def _attachment(filename="pic.jpg", url="multimedia.nt.qq.com.cn/abc123",
                content_type="image/jpeg", size=1234, width=800,
                height=600):
    return {
        "content_type": content_type,
        "filename": filename,
        "url": url,
        "size": size,
        "width": width,
        "height": height,
    }


def _group_at_data(message_id="IMG1", content="see this",
                   attachments=None, sender="MEMBER1"):
    data = {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T01:58:00+08:00",
        "group_openid": GROUP_OPENID,
        "author": {"member_openid": sender, "username": "someone",
                   "bot": False},
        "mentions": [],
    }
    if attachments is not None:
        data["attachments"] = attachments
    return data


def _group_msg_data(message_id="IMG2", content="<@!BOT> look",
                    attachments=None):
    data = _group_at_data(message_id=message_id, content=content,
                          attachments=attachments)
    data["mentions"] = [{"id": "MEMBER_BOT", "username": "小平安",
                         "bot": True, "is_you": True}]
    return data


def _c2c_data(message_id="CIMG1", content="a photo", attachments=None,
              sender=USER_OPENID):
    data = {
        "id": message_id,
        "content": content,
        "timestamp": "2026-12-11T01:58:00+08:00",
        "author": {"user_openid": sender, "username": "owner",
                   "bot": False},
    }
    if attachments is not None:
        data["attachments"] = attachments
    return data


class FakeDownloader:
    """Stands in for AttachmentDownloader: writes fixed bytes."""

    def __init__(self, fail_urls=()):
        self.calls = []
        self.fail_urls = set(fail_urls)

    def download(self, url, dest_path):
        self.calls.append((url, dest_path))
        if url in self.fail_urls:
            raise qq_adapter.QQError("boom")
        data = b"fake-image-bytes"
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        with open(dest_path, "wb") as handle:
            handle.write(data)
        return {"size": len(data)}


class TestCollectInboundImages(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.image_dir = str(Path(self.tmp.name) / "images")

    def tearDown(self):
        self.tmp.cleanup()

    def _collect(self, data, downloader=None):
        return qq_adapter.collect_inbound_images(
            data, downloader=downloader, image_dir=self.image_dir,
            date_str="2026-12-11")

    def test_image_downloaded_and_recorded(self):
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=[_attachment()]),
            downloader=downloader)
        self.assertEqual(len(images), 1)
        entry = images[0]
        self.assertEqual(entry["filename"], "pic.jpg")
        self.assertEqual(entry["content_type"], "image/jpeg")
        self.assertEqual(entry["width"], 800)
        self.assertEqual(entry["height"], 600)
        self.assertEqual(entry["status"], "downloaded")
        self.assertTrue(entry["local_path"].startswith(self.image_dir))
        self.assertTrue(os.path.isfile(entry["local_path"]))
        self.assertEqual(entry["size"], len(b"fake-image-bytes"))
        # The bare host+path URL gets an https:// scheme.
        self.assertEqual(entry["url"],
                         "https://multimedia.nt.qq.com.cn/abc123")
        self.assertEqual(len(downloader.calls), 1)

    def test_full_https_url_kept_as_is(self):
        images = self._collect(
            _group_at_data(
                attachments=[_attachment(
                    url="https://multimedia.nt.qq.com.cn/xyz")]),
            downloader=FakeDownloader())
        self.assertEqual(images[0]["url"],
                         "https://multimedia.nt.qq.com.cn/xyz")

    def test_no_attachments_returns_empty(self):
        self.assertEqual(self._collect(_group_at_data()), [])
        self.assertEqual(
            self._collect(_group_at_data(attachments=[])), [])

    def test_non_dict_attachments_ignored(self):
        images = self._collect(
            _group_at_data(attachments=["not-a-dict", _attachment()]),
            downloader=FakeDownloader())
        self.assertEqual(len(images), 1)
        self.assertEqual(images[0]["filename"], "pic.jpg")

    def test_no_downloader_records_only(self):
        images = self._collect(
            _group_at_data(attachments=[_attachment()]))
        self.assertEqual(images[0]["status"], "skipped")
        self.assertEqual(images[0]["error"], "no_downloader")
        self.assertIsNone(images[0]["local_path"])
        self.assertEqual(images[0]["url"],
                         "https://multimedia.nt.qq.com.cn/abc123")

    def test_download_failure_recorded_not_raised(self):
        downloader = FakeDownloader(
            fail_urls={"https://multimedia.nt.qq.com.cn/abc123"})
        images = self._collect(
            _group_at_data(attachments=[_attachment()]),
            downloader=downloader)
        self.assertEqual(images[0]["status"], "failed")
        self.assertIn("boom", images[0]["error"])
        self.assertIsNone(images[0]["local_path"])

    def test_non_image_attachment_not_downloaded(self):
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=[_attachment(
                filename="doc.pdf", content_type="application/pdf",
                url="multimedia.nt.qq.com.cn/doc")]),
            downloader=downloader)
        self.assertEqual(images[0]["status"], "skipped")
        self.assertEqual(images[0]["error"], "not_image")
        self.assertEqual(downloader.calls, [])

    def test_oversize_attachment_skipped(self):
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=[_attachment(
                size=qq_adapter.MAX_IMAGE_BYTES + 1)]),
            downloader=downloader)
        self.assertEqual(images[0]["status"], "skipped")
        self.assertEqual(images[0]["error"], "too_large")
        self.assertEqual(downloader.calls, [])

    def test_disallowed_host_refused_without_download(self):
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=[_attachment(
                url="evil.example.com/pic.jpg")]),
            downloader=downloader)
        self.assertEqual(images[0]["status"], "failed")
        self.assertEqual(downloader.calls, [])

    def test_missing_url_recorded_as_failed(self):
        images = self._collect(
            _group_at_data(attachments=[_attachment(url=None)]),
            downloader=FakeDownloader())
        self.assertEqual(images[0]["status"], "failed")
        self.assertEqual(images[0]["error"], "no_url")

    def test_too_many_images_capped(self):
        attachments = [_attachment(filename=f"pic{i}.jpg",
                                   url=f"multimedia.nt.qq.com.cn/{i}")
                       for i in range(7)]
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=attachments),
            downloader=downloader)
        self.assertEqual(len(images), 7)
        downloaded = [e for e in images if e["status"] == "downloaded"]
        self.assertEqual(len(downloaded), qq_adapter.MAX_IMAGES_PER_MESSAGE)
        self.assertEqual(images[5]["status"], "skipped")
        self.assertEqual(images[5]["error"], "too_many_images")
        self.assertEqual(len(downloader.calls),
                         qq_adapter.MAX_IMAGES_PER_MESSAGE)

    def test_filename_sanitization_no_escape(self):
        downloader = FakeDownloader()
        images = self._collect(
            _group_at_data(attachments=[_attachment(
                filename="../../evil.png")]),
            downloader=downloader)
        dest = images[0]["local_path"]
        self.assertTrue(os.path.isfile(dest))
        # The file stays inside the image dir (no traversal).
        self.assertEqual(
            os.path.commonpath([dest, self.image_dir]), self.image_dir)
        self.assertNotIn("..", images[0]["filename"])

    def test_image_by_extension_without_content_type(self):
        images = self._collect(
            _group_at_data(attachments=[_attachment(
                content_type="", filename="shot.PNG")]),
            downloader=FakeDownloader())
        self.assertEqual(images[0]["status"], "downloaded")


class TestIngestWithImages(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.image_dir = str(Path(self.tmp.name) / "images")

    def tearDown(self):
        self.tmp.cleanup()

    def _collect(self, data, downloader=None):
        return qq_adapter.collect_inbound_images(
            data, downloader=downloader, image_dir=self.image_dir,
            date_str="2026-12-11")

    def test_group_at_image_enqueues_with_images(self):
        state = _fresh_state()
        data = _group_at_data(attachments=[_attachment()])
        images = self._collect(data, downloader=FakeDownloader())
        item = qq_adapter.ingest_group_at(state, data, images=images)
        self.assertIsNotNone(item)
        self.assertEqual(item["text"], "see this")
        self.assertEqual(len(item["images"]), 1)
        self.assertEqual(item["images"][0]["status"], "downloaded")

    def test_image_only_message_gets_marker_text(self):
        state = _fresh_state()
        data = _group_at_data(content="", attachments=[_attachment()])
        images = self._collect(data, downloader=FakeDownloader())
        item = qq_adapter.ingest_group_at(state, data, images=images)
        self.assertIsNotNone(item)
        self.assertEqual(item["text"], "[图片：pic.jpg]")
        self.assertEqual(item["item_class"], queue_core.CLASS_REQUEST)

    def test_image_only_message_failed_download_marked(self):
        state = _fresh_state()
        data = _group_at_data(content="",
                              attachments=[_attachment()])
        images = self._collect(
            data, downloader=FakeDownloader(
                fail_urls={"https://multimedia.nt.qq.com.cn/abc123"}))
        item = qq_adapter.ingest_group_at(state, data, images=images)
        self.assertEqual(item["text"], "[图片：pic.jpg（未下载）]")

    def test_group_message_image_only_with_mention_enqueues(self):
        state = _fresh_state()
        data = _group_msg_data(content="<@!MEMBER_BOT> ",
                               attachments=[_attachment()])
        images = self._collect(data, downloader=FakeDownloader())
        item = qq_adapter.ingest_group_message(
            state, data, BOT_USER_ID, images=images)
        self.assertIsNotNone(item)
        # The bot's own @ marker is kept (v1.0.3 addressing evidence)
        # and the image marker is appended to it.
        self.assertEqual(item["text"], "<@!MEMBER_BOT> [图片：pic.jpg]")
        self.assertEqual(len(item["images"]), 1)

    def test_group_message_without_mention_keeps_image_as_context(self):
        # v1.0.6 full enqueue: a picture message with no @ is no
        # longer dropped — it is enqueued as context-only (done at
        # ingest), image and all, so the picture is on record when
        # the bot is @'d about it later. It is never claimed/woken.
        state = _fresh_state()
        data = _group_msg_data(attachments=[_attachment()])
        data["mentions"] = []
        images = self._collect(data, downloader=FakeDownloader())
        item = qq_adapter.ingest_group_message(
            state, data, BOT_USER_ID, images=images)
        self.assertIsNotNone(item)
        self.assertEqual(item["status"], "done")
        self.assertEqual(item["done_reason"], "context-only")
        self.assertEqual(len(item["images"]), 1)

    def test_c2c_image_enqueues_for_owner(self):
        state = _fresh_state()
        state["owner_id"] = USER_OPENID
        data = _c2c_data(attachments=[_attachment()])
        images = self._collect(data, downloader=FakeDownloader())
        item = qq_adapter.ingest_c2c(state, data, images=images)
        self.assertIsNotNone(item)
        self.assertEqual(item["chat_type"], "private")
        self.assertEqual(len(item["images"]), 1)

    def test_no_images_leaves_text_untouched(self):
        state = _fresh_state()
        item = qq_adapter.ingest_group_at(state, _group_at_data())
        self.assertEqual(item["text"], "see this")
        self.assertNotIn("images", item)


class TestPayloadWithImages(unittest.TestCase):
    def test_payload_item_includes_images(self):
        state = _fresh_state()
        item = {"external_id": "M1", "platform": "qq",
                "images": [{"filename": "pic.jpg", "status": "downloaded",
                            "local_path": "/x/pic.jpg"}]}
        view = qq_adapter._payload_item(state, item, set())
        self.assertEqual(view["images"][0]["filename"], "pic.jpg")

    def test_payload_item_defaults_images_empty(self):
        state = _fresh_state()
        view = qq_adapter._payload_item(
            state, {"external_id": "M1", "platform": "qq"}, set())
        self.assertEqual(view["images"], [])

    def test_build_payload_carries_images(self):
        with tempfile.TemporaryDirectory() as tmp:
            image_dir = str(Path(tmp) / "images")
            state = _fresh_state()
            data = _group_at_data(attachments=[_attachment()])
            images = qq_adapter.collect_inbound_images(
                data, downloader=FakeDownloader(), image_dir=image_dir,
                date_str="2026-12-11")
            qq_adapter.ingest_group_at(state, data, images=images)
            batch = queue_core.claim_batch(state, platform="qq")
            payload = qq_adapter.build_payload(state, batch)
            self.assertEqual(len(payload["items"][0]["images"]), 1)
            self.assertEqual(
                payload["items"][0]["images"][0]["status"], "downloaded")
            # Compatibility: first item's fields at top level.
            self.assertEqual(len(payload["images"]), 1)


class _FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


class _FakeOpener:
    def __init__(self, payload=b"12345", fail_first_with=None):
        self.payload = payload
        self.fail_first_with = fail_first_with
        self.requests = []

    def open(self, req, timeout=None):
        self.requests.append(req)
        if self.fail_first_with is not None:
            exc = self.fail_first_with
            self.fail_first_with = None
            raise exc
        return _FakeResponse(self.payload)


class TestDownloadAttachment(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def _dest(self, name="pic.jpg"):
        return str(Path(self.tmp.name) / name)

    def test_rejects_disallowed_host_without_network(self):
        opener = _FakeOpener()
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            with self.assertRaises(qq_adapter.QQError):
                qq_adapter.download_attachment(
                    "https://evil.example.com/pic.jpg", self._dest())
        self.assertEqual(opener.requests, [])

    def test_rejects_http_scheme(self):
        with self.assertRaises(qq_adapter.QQError):
            qq_adapter.download_attachment(
                "http://multimedia.nt.qq.com.cn/x.jpg", self._dest())

    def test_download_writes_file_and_returns_size(self):
        opener = _FakeOpener(payload=b"abcde")
        dest = self._dest()
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            result = qq_adapter.download_attachment(
                "https://multimedia.nt.qq.com.cn/x.jpg", dest,
                access_token="TOKEN")
        self.assertEqual(result, {"size": 5})
        self.assertEqual(Path(dest).read_bytes(), b"abcde")
        # The token goes out as an Authorization header, never to disk.
        self.assertEqual(
            opener.requests[0].get_header("Authorization"), "QQBot TOKEN")

    def test_auth_401_retries_without_auth_header(self):
        http_error = urllib.error.HTTPError(
            "https://multimedia.nt.qq.com.cn/x.jpg", 401,
            "Unauthorized", {}, None)
        opener = _FakeOpener(payload=b"ok", fail_first_with=http_error)
        dest = self._dest()
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            result = qq_adapter.download_attachment(
                "https://multimedia.nt.qq.com.cn/x.jpg", dest,
                access_token="TOKEN")
        self.assertEqual(result, {"size": 2})
        self.assertEqual(len(opener.requests), 2)
        self.assertIsNone(opener.requests[1].get_header("Authorization"))

    def test_multimedia_candidates_mirrors_first(self):
        # 2026-12-11 real image: bare host blackholes overseas
        # egress, hk./gz. mirrors serve the same signed path.
        candidates = qq_adapter._attachment_url_candidates(
            "https://multimedia.nt.qq.com.cn/download?fileid=x&rkey=y")
        self.assertEqual(candidates, [
            "https://hk.multimedia.nt.qq.com.cn/download?fileid=x&rkey=y",
            "https://gz.multimedia.nt.qq.com.cn/download?fileid=x&rkey=y",
            "https://multimedia.nt.qq.com.cn/download?fileid=x&rkey=y",
        ])
        self.assertEqual(
            qq_adapter._attachment_url_candidates(
                "https://qpic.cn/pic.jpg"),
            ["https://qpic.cn/pic.jpg"])

    def test_multimedia_falls_back_to_next_mirror_on_timeout(self):
        opener = _FakeOpener(
            payload=b"img",
            fail_first_with=urllib.error.URLError("timed out"))
        dest = self._dest()
        with mock.patch("urllib.request.build_opener",
                        return_value=opener):
            result = qq_adapter.download_attachment(
                "https://multimedia.nt.qq.com.cn/download?fileid=x",
                dest)
        self.assertEqual(result, {"size": 3})
        self.assertEqual(
            [req.full_url for req in opener.requests],
            ["https://hk.multimedia.nt.qq.com.cn/download?fileid=x",
             "https://gz.multimedia.nt.qq.com.cn/download?fileid=x"])

    def test_size_cap_aborts_and_leaves_no_file(self):
        opener = _FakeOpener(payload=b"0123456789X")
        dest = self._dest()
        with mock.patch("urllib.request.build_opener",
                        return_value=opener), \
                mock.patch.object(qq_adapter, "MAX_IMAGE_BYTES", 10):
            with self.assertRaises(qq_adapter.QQError):
                qq_adapter.download_attachment(
                    "https://multimedia.nt.qq.com.cn/x.jpg", dest)
        self.assertFalse(os.path.exists(dest))


if __name__ == "__main__":
    unittest.main()
