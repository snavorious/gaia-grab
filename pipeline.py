# encoding=utf8
import collections
import collections.abc
import datetime
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import socket
import sys
import tempfile
import time

for _name in (
    "MutableMapping",
    "Mapping",
    "MutableSequence",
    "Sequence",
    "Callable",
    "Iterable",
    "Container",
):
    if not hasattr(collections, _name):
        setattr(collections, _name, getattr(collections.abc, _name))

from urllib.parse import unquote

import requests
import seesaw
from seesaw.config import ConfigValue, NumberConfigValue, realize
from seesaw.externalprocess import WgetDownload
from seesaw.item import ItemInterpolation, ItemValue
from seesaw.pipeline import Pipeline
from seesaw.project import Project
from seesaw.task import LimitConcurrent, SimpleTask
from seesaw.tracker import (
    GetItemFromTracker,
    PrepareStatsForTracker,
    SendDoneToTracker,
    UploadWithTracker,
)
from seesaw.util import find_executable

try:
    import zstandard
except ImportError:
    zstandard = None


def _version_tuple(text):
    return tuple(int(p) for p in re.findall(r"\d+", text)[:3])


if _version_tuple(seesaw.__version__) < (0, 8, 5):
    raise Exception("This pipeline needs seesaw version 0.8.5 or higher.")


class HigherVersion(object):
    def __init__(self, expression, min_version):
        self._expression = re.compile(expression)
        self._min_version = min_version

    def search(self, text):
        for result in self._expression.findall(text):
            if result >= self._min_version:
                print("Found version {}.".format(result))
                return True
        return False


WGET_AT = os.environ.get("WGET_AT_OVERRIDE") or find_executable(
    "Wget+AT",
    HigherVersion(
        r"(GNU Wget 1\.[0-9]{2}\.[0-9]{1}-at\.[0-9]{8}\.[0-9]{2})[^0-9a-zA-Z\.-_]",
        "GNU Wget 1.21.3-at.20241119.01",
    ),
    [
        "./wget-at",
        "/home/warrior/data/wget-at-nss",
        "/home/warrior/data/wget-at",
        "/usr/local/bin/wget-lua",
        "/usr/local/bin/wget-at",
        "/usr/bin/wget-at",
    ],
)

if not WGET_AT:
    raise Exception("No usable Wget+At found.")


VERSION = "20261204.01"
TRACKER_ID = 'gaiaonline'
TRACKER_HOST = "legacy-api.arpa.li"
MULTI_ITEM_SIZE = 10
LUA_SCRIPT = 'gaia.lua'
USER_AGENT = 'Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)'
USE_IMPERSONATE = False
WAIT_SECONDS = 1.5
EXTRA_WGET_ARGS = []


class CheckIP(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "CheckIP")
        self._counter = 0

    def process(self, item):
        if self._counter <= 0:
            item.log_output("Checking IP address.")
            ip_set = set()
            ip_set.add(socket.gethostbyname("twitter.com"))
            ip_set.add(socket.gethostbyname("youtube.com"))
            ip_set.add(socket.gethostbyname("microsoft.com"))
            ip_set.add(socket.gethostbyname("icanhas.cheezburger.com"))
            ip_set.add(socket.gethostbyname("archiveteam.org"))

            if len(ip_set) != 5:
                item.log_output("Got IP addresses: {0}".format(ip_set))
                item.log_output("Are you behind a firewall/proxy? That is a big no-no!")
                raise Exception("Are you behind a firewall/proxy? That is a big no-no!")

        if self._counter <= 0:
            self._counter = 10
        else:
            self._counter -= 1


class ZstdDict(object):
    created = 0
    data = None
    _cache_dir = None

    @classmethod
    def _get_cache_dir(cls):
        if cls._cache_dir:
            return cls._cache_dir
        for cand_base in (
            os.environ.get("DATA_DIR"),
            os.path.expanduser("~/.cache/archiveteam"),
            tempfile.gettempdir(),
        ):
            if not cand_base:
                continue
            cand = os.path.join(cand_base, "zstdict")
            try:
                os.makedirs(cand, exist_ok=True)
                cls._cache_dir = cand
                return cand
            except OSError:
                continue
        return None

    @classmethod
    def get_dict(cls):
        now = time.time()
        if cls.created and (now - cls.created) < 1800:
            return cls.data
        cls.created = now
        if zstandard is None:
            cls.data = None
            return None
        try:
            response = requests.get(
                "https://legacy-api.arpa.li/dictionary",
                params={"project": TRACKER_ID},
                timeout=15,
            )
            if response.status_code != 200:
                cls.data = None
                return None
            meta = response.json()
            if not meta.get("id") or not meta.get("url"):
                cls.data = None
                return None
            if cls.data is not None and meta["id"] == cls.data["id"]:
                return cls.data
            response_dict = requests.get(meta["url"], timeout=30)
            response_dict.raise_for_status()
            raw_data = response_dict.content
            if meta.get("sha256") and hashlib.sha256(raw_data).hexdigest() != meta["sha256"]:
                raise ValueError("Hash of downloaded dictionary does not match.")
            if raw_data[:4] == b"\x28\xB5\x2F\xFD":
                raw_data = zstandard.ZstdDecompressor().decompress(raw_data)
            cache_dir = cls._get_cache_dir()
            dict_path = None
            if cache_dir:
                dict_path = os.path.join(cache_dir, "zstdict-{}-{}.zst".format(TRACKER_ID, meta["id"]))
                with open(dict_path, "wb") as fh:
                    fh.write(raw_data)
            cls.data = {"id": meta["id"], "dict": raw_data, "path": dict_path}
            return cls.data
        except Exception:
            cls.data = None
            return None


def build_seed_specs(item_name):
    m = re.match(r"^(thread|forum|profile|aquarium|journal|guild|guild_forum|guild_topic):(.+)$", item_name)
    if not m:
        raise ValueError("Invalid gaia item: %r" % (item_name,))
    itype, val = m.group(1), m.group(2).strip("/")
    if itype == "thread":
        if val.startswith("forum/"):
            return [("https://www.gaiaonline.com/" + val + "/", [])]
        if val.startswith("t."):
            return [("https://www.gaiaonline.com/forum/" + val + "/", [])]
        return [("https://www.gaiaonline.com/forum/t.%s/" % val, [])]
    if itype == "forum":
        if val.startswith("forum/"):
            return [("https://www.gaiaonline.com/%s/?sequence=1" % val, [])]
        if val.startswith("f."):
            return [("https://www.gaiaonline.com/forum/x/%s/?sequence=1" % val, [])]
        return [("https://www.gaiaonline.com/forum/x/f.%s/?sequence=1" % val, [])]
    if itype == "profile":
        if val.startswith("profiles/"):
            return [("https://www.gaiaonline.com/%s/" % val, [])]
        if "/" in val:
            return [("https://www.gaiaonline.com/profiles/%s/" % val, [])]
        return [("https://www.gaiaonline.com/profiles/x/%s/" % val, [])]
    if itype == "aquarium":
        return [("https://www.gaiaonline.com/tank/%s/" % val, [])]
    if itype == "journal":
        return [("https://www.gaiaonline.com/journal/?mode=archive&u=%s" % val, [])]
    if itype == "guild":
        return [("https://www.gaiaonline.com/guilds/id.%s/" % val, [])]
    if itype == "guild_forum":
        return [("https://www.gaiaonline.com/guilds/viewforum.php?f=%s&start=0" % val, [])]
    return [("https://www.gaiaonline.com/guilds/viewtopic.php?t=%s&page=1" % val, [])]


class PrepareDirectories(SimpleTask):
    def __init__(self, warc_prefix):
        SimpleTask.__init__(self, "PrepareDirectories")
        self.warc_prefix = warc_prefix

    def process(self, item):
        item_name = item["item_name"]
        item_name_hash = hashlib.sha1(item_name.encode("utf8")).hexdigest()
        dirname = "/".join((item["data_dir"], item_name_hash))

        if os.path.isdir(dirname):
            shutil.rmtree(dirname)
        os.makedirs(dirname)

        item["item_dir"] = dirname
        item["warc_file_base"] = "-".join([
            self.warc_prefix,
            item_name_hash,
            time.strftime("%Y%m%d-%H%M%S"),
        ])

        zdict = ZstdDict.get_dict()
        if zdict and zdict.get("path"):
            item["warc_ext"] = "zst"
            item["dict_project"] = TRACKER_ID
            item["dict_id"] = zdict["id"]
            item["zstd_dict_path"] = zdict["path"]
            item["warc_upload_name"] = "%(warc_file_base)s.%(dict_project)s.%(dict_id)s.warc.zst" % item
        else:
            item["warc_ext"] = "gz"
            item["dict_project"] = TRACKER_ID
            item["dict_id"] = ""
            item["zstd_dict_path"] = ""
            item["warc_upload_name"] = "%(warc_file_base)s.warc.gz" % item

        seed_map = {}
        for sub_name in item_name.split("\0"):
            if not sub_name.strip():
                continue
            for seed_url, _hdrs in build_seed_specs(sub_name):
                seed_map[seed_url] = sub_name
        item["item_map"] = json.dumps(seed_map, separators=(",", ":"))

        open("%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item, "w").close()
        open("%(item_dir)s/%(warc_file_base)s_data.txt" % item, "w").close()


def _iter_warc_stream(item):
    path = "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item
    if item.get("warc_ext") == "zst":
        if zstandard is None:
            raise Exception("zstandard is required to verify .warc.zst")
        dict_bytes = None
        if item.get("zstd_dict_path") and os.path.exists(item["zstd_dict_path"]):
            with open(item["zstd_dict_path"], "rb") as dfh:
                dict_bytes = dfh.read()
        else:
            zdict = ZstdDict.get_dict()
            if zdict and zdict.get("dict"):
                dict_bytes = zdict["dict"]
        dctx = (
            zstandard.ZstdDecompressor(dict_data=zstandard.ZstdCompressionDict(dict_bytes))
            if dict_bytes
            else zstandard.ZstdDecompressor()
        )
        raw_f = open(path, "rb")
        stream = dctx.stream_reader(raw_f)
        return raw_f, io.BufferedReader(stream)
    raw_f = gzip.open(path, "rb")
    return raw_f, raw_f


class CheckIntegrity(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "CheckIntegrity")

    def process(self, item):
        path = "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item
        if os.path.getsize(path) == 0:
            bad_path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
            if os.path.exists(bad_path) and os.path.getsize(bad_path) > 0:
                return
            raise Exception("Empty WARC file with no aborted items.")

        seen_digests = set()
        chunksize = 1024 ** 2
        raw_f, f = _iter_warc_stream(item)
        try:
            d = f.readline()
            if not d:
                return
            while True:
                while b"\r\n\r\n" not in d:
                    chunk = f.readline()
                    if not chunk:
                        raise Exception("Incomplete WARC headers.")
                    d += chunk
                warc_headers_raw = d.split(b"\r\n\r\n", 1)[0]
                warc_headers = {}
                for header in warc_headers_raw.split(b"\r\n"):
                    if b": " not in header:
                        continue
                    k, v = header.split(b": ", 1)
                    warc_headers[str(k, "utf8")] = v
                item.log_output(
                    "Checking {} {}.".format(
                        str(warc_headers["WARC-Type"], "utf8"),
                        str(warc_headers["WARC-Record-ID"], "utf8"),
                    )
                )
                d = b""
                block_digest = hashlib.sha1()
                has_payload = (
                    "WARC-Payload-Digest" in warc_headers
                    and warc_headers["WARC-Type"] != b"revisit"
                    and warc_headers["WARC-Payload-Digest"] != warc_headers["WARC-Block-Digest"]
                )
                if warc_headers["WARC-Type"] == b"revisit":
                    assert warc_headers["WARC-Payload-Digest"] in seen_digests
                payload_digest = None
                data = b""
                chunked = False
                length = None
                content_length = int(warc_headers["Content-Length"])
                for i in range(0, content_length, chunksize):
                    d = f.read(min(chunksize, content_length - i))
                    if len(d) != min(chunksize, content_length - i):
                        raise Exception("Incomplete WARC record.")
                    if has_payload:
                        if payload_digest is None:
                            data += d
                            if b"\r\n\r\n" in data:
                                http_headers_raw, data = data.split(b"\r\n\r\n", 1)
                                payload_digest = hashlib.sha1()
                                if b"transfer-encoding: " in http_headers_raw.lower():
                                    chunked = b"transfer-encoding: chunked" in http_headers_raw.lower()
                                    has_payload = chunked
                                if not chunked:
                                    payload_digest.update(data)
                                    data = b""
                        elif chunked:
                            data += d
                        else:
                            payload_digest.update(d)
                        if chunked:
                            while length != -1:
                                if length is None:
                                    if b"\r\n" not in data:
                                        break
                                    line, data = data.split(b"\r\n", 1)
                                    length = int(line.split(b";", 1)[0], 16)
                                    if length < 0:
                                        raise Exception("Invalid chunked payload.")
                                    if length == 0:
                                        length = -1
                                        break
                                if length > 0:
                                    chunk = data[:length]
                                    payload_digest.update(chunk)
                                    length -= len(chunk)
                                    data = data[len(chunk):]
                                    if length > 0:
                                        break
                                if len(data) < 2:
                                    break
                                if data[:2] != b"\r\n":
                                    raise Exception("Invalid chunked payload.")
                                data = data[2:]
                                length = None
                            if length == -1:
                                data = b""
                    block_digest.update(d)
                block_digest = b"sha1:" + base64_b32(block_digest.digest())
                if block_digest != warc_headers["WARC-Block-Digest"]:
                    raise Exception(
                        "Block digests do not match. Got {}, expected {}.".format(
                            block_digest, warc_headers["WARC-Block-Digest"]
                        )
                    )
                if chunked and length != -1:
                    raise Exception("Incomplete chunked payload.")
                if has_payload:
                    payload_digest = b"sha1:" + base64_b32(payload_digest.digest())
                    if payload_digest != warc_headers["WARC-Payload-Digest"]:
                        raise Exception(
                            "Payload digests do not match. Got {}, expected {}.".format(
                                payload_digest, warc_headers["WARC-Payload-Digest"]
                            )
                        )
                    seen_digests.add(payload_digest)
                if f.read(4) != b"\r\n\r\n":
                    raise Exception("Invalid WARC separator.")
                d = f.readline()
                if not d:
                    break
        finally:
            if f is not raw_f:
                f.close()
            raw_f.close()


def base64_b32(raw):
    import base64
    return base64.b32encode(raw)


def normalize_string(s):
    while True:
        temp = unquote(s).strip().lower()
        if temp == s:
            break
        s = temp
    return s


class SetBadUrls(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "SetBadUrls")

    def process(self, item):
        item["item_name_original"] = item["item_name"]
        items = [s for s in item["item_name"].split("\0") if s]
        items_lower = [normalize_string(s) for s in items]
        bad_path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
        if os.path.exists(bad_path):
            with open(bad_path, "r") as f:
                for raw in {normalize_string(line) for line in f if line.strip()}:
                    if raw in items_lower:
                        index = items_lower.index(raw)
                        item.log_output("Item {} is aborted.".format(raw))
                        items.pop(index)
                        items_lower.pop(index)
        item["item_name"] = "\0".join(items)


class MoveFiles(SimpleTask):
    def __init__(self):
        SimpleTask.__init__(self, "MoveFiles")

    def process(self, item):
        warc_src = "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item
        if len(item["item_name"]) > 0 and os.path.exists(warc_src):
            os.rename(warc_src, "%(data_dir)s/%(warc_upload_name)s" % item)
            data_src = "%(item_dir)s/%(warc_file_base)s_data.txt" % item
            if os.path.exists(data_src):
                os.rename(data_src, "%(data_dir)s/%(warc_file_base)s_data.txt" % item)
        shutil.rmtree("%(item_dir)s" % item)


class MaybePrepareStatsForTracker(PrepareStatsForTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            return self.complete_item(item)
        return super(MaybePrepareStatsForTracker, self).enqueue(item)


class MaybeUploadWithTracker(UploadWithTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            item.log_output("Skipping UploadWithTracker.")
            return self.complete_item(item)
        return super(MaybeUploadWithTracker, self).enqueue(item)


class MaybeSendDoneToTracker(SendDoneToTracker):
    def enqueue(self, item):
        if len(item["item_name"]) == 0:
            return self.complete_item(item)
        return super(MaybeSendDoneToTracker, self).enqueue(item)


def get_hash(filename):
    with open(filename, "rb") as in_file:
        return hashlib.sha1(in_file.read()).hexdigest()


CWD = os.getcwd()
PIPELINE_SHA1 = get_hash(os.path.join(CWD, "pipeline.py"))
LUA_SHA1 = get_hash(os.path.join(CWD, LUA_SCRIPT))


def stats_id_function(item):
    return {
        "pipeline_hash": PIPELINE_SHA1,
        "lua_hash": LUA_SHA1,
        "python_version": sys.version,
    }


def _wget_env():
    env = dict(os.environ)
    env["item_dir"] = ItemValue("item_dir")
    env["warc_file_base"] = ItemValue("warc_file_base")
    env["item_map"] = ItemValue("item_map")
    env["PYTHONIOENCODING"] = "utf-8"
    return env


class WgetArgs(object):
    def realize(self, item):
        wget_args = [
            WGET_AT,
            "-nv",
            "--no-hsts",
            "--host-lookups", "dns",
            "--hosts-file", "/dev/null",
            "--resolvconf-file", "/dev/null",
            "--dns-servers", "1.1.1.1,1.0.0.1,2606:4700:4700::1111,2606:4700:4700::1001",
            "--reject-reserved-subnets",
            "--content-on-error",
            "--lua-script", LUA_SCRIPT,
            "-o", ItemInterpolation("%(item_dir)s/wget.log"),
            "--output-document", ItemInterpolation("%(item_dir)s/wget.tmp"),
            "--truncate-output",
            "-e", "robots=off",
            "--recursive", "--level=inf",
            "--no-parent",
            "--page-requisites",
            "--timeout", "60",
            "--connect-timeout", "10",
            "--tries", "inf",
            "--span-hosts",
            "--waitretry", "30",
            "--warc-file", ItemInterpolation("%(item_dir)s/%(warc_file_base)s"),
            "--warc-header", "operator: Archive Team",
            "--warc-header", "x-wget-at-project-version: " + VERSION,
            "--warc-header", "x-wget-at-project-name: " + TRACKER_ID,
            "--warc-dedup-url-agnostic",
            "--header", "Accept-Encoding: identity",
        ]
        if USE_IMPERSONATE:
            wget_args.extend(["--impersonate", "firefox148-h1"])
        if USER_AGENT:
            wget_args.extend(["-U", USER_AGENT])
        if WAIT_SECONDS:
            wget_args.extend(["--wait", str(WAIT_SECONDS), "--random-wait"])
        if EXTRA_WGET_ARGS:
            wget_args.extend(EXTRA_WGET_ARGS)
        if item.get("zstd_dict_path"):
            wget_args.extend([
                "--warc-compression-use-zstd",
                "--warc-zstd-dict-no-include",
                "--warc-zstd-dict", item["zstd_dict_path"],
            ])

        for item_name in item["item_name"].split("\0"):
            if not item_name.strip():
                continue
            wget_args.extend(["--warc-header", "x-wget-at-project-item-name: " + item_name])
            wget_args.append("item-name://" + item_name)
            for seed_url, warc_headers in build_seed_specs(item_name):
                for hk, hv in warc_headers:
                    wget_args.extend(["--warc-header", "{}: {}".format(hk, hv)])
                wget_args.append(seed_url)

        if "bind_address" in globals():
            wget_args.extend(["--bind-address", globals()["bind_address"]])

        return realize(wget_args, item)


project = Project(
    title="Gaia Online",
    project_html="""
    <img class="project-logo" alt="logo"
         src="https://www.gaiaonline.com/favicon.ico" height="50px"/>
    <h2>Gaia Online
        <span class="links">
            <a href="https://www.gaiaonline.com/">Website</a> &middot;
            <a href="https://tracker.archiveteam.org/gaiaonline/">Leaderboard</a>
        </span>
    </h2>
    <p>Forum threads, topic listings, user profiles, journals, the
    Aquarium (incl. its Flash movie), and guilds (their own separate
    forum subsystem), via a Googlebot User-Agent (bypassing the guest
    CAPTCHA wall).</p>
    """,
)

_TRACKER_ENDPOINT = (
    "https://{}/{}/multi={}/".format(TRACKER_HOST, TRACKER_ID, MULTI_ITEM_SIZE)
    if MULTI_ITEM_SIZE > 1
    else "https://{}/{}".format(TRACKER_HOST, TRACKER_ID)
)

pipeline = Pipeline(
    CheckIP(),
    GetItemFromTracker(_TRACKER_ENDPOINT, downloader, VERSION),
    PrepareDirectories(warc_prefix=TRACKER_ID),
    WgetDownload(
        WgetArgs(),
        max_tries=1,
        accept_on_exit_code=[0, 4, 8],
        env=_wget_env(),
    ),
    CheckIntegrity(),
    SetBadUrls(),
    MaybePrepareStatsForTracker(
        defaults={"downloader": downloader, "version": VERSION},
        file_groups={
            "data": [
                ItemInterpolation("%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s")
            ]
        },
        id_function=stats_id_function,
    ),
    MoveFiles(),
    LimitConcurrent(
        NumberConfigValue(
            min=1,
            max=20,
            default="20",
            name="shared:rsync_threads",
            title="Rsync threads",
            description="The maximum number of concurrent uploads.",
        ),
        MaybeUploadWithTracker(
            "https://%s/%s" % (TRACKER_HOST, TRACKER_ID),
            downloader=downloader,
            version=VERSION,
            files=[
                ItemInterpolation("%(data_dir)s/%(warc_upload_name)s"),
                ItemInterpolation("%(data_dir)s/%(warc_file_base)s_data.txt"),
            ],
            rsync_target_source_path=ItemInterpolation("%(data_dir)s/"),
            rsync_extra_args=[
                "--recursive",
                "--min-size", "1",
                "--no-compress",
                "--compress-level", "0",
            ],
        ),
    ),
    MaybeSendDoneToTracker(
        tracker_url="https://%s/%s" % (TRACKER_HOST, TRACKER_ID),
        stats=ItemValue("stats"),
    ),
)
