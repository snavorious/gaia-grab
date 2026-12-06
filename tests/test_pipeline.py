import base64
import gzip
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

for _p in ("/tmp/seesaw_deps", "/tmp/pydeps"):
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)


def _find_lua():
    for cand in ("/tmp/lua51/bin/lua", shutil.which("lua5.1"), shutil.which("lua")):
        if cand and os.path.exists(cand):
            return cand
    return None


def _make_fake_wget(tmpdir):
    path = os.path.join(tmpdir, "wget-at")
    with open(path, "w") as fh:
        fh.write("#!/bin/sh\necho 'GNU Wget 1.21.3-at.20260319.01'\n")
    os.chmod(path, 0o755)
    return path


def _load_pipeline(tmpdir):
    fake_wget = _make_fake_wget(tmpdir)
    os.environ["WGET_AT_OVERRIDE"] = fake_wget
    ns = {"downloader": "testnick"}
    orig_cwd = os.getcwd()
    try:
        os.chdir(REPO_DIR)
        code = open(os.path.join(REPO_DIR, "pipeline.py")).read()
        exec(compile(code, os.path.join(REPO_DIR, "pipeline.py"), "exec"), ns)
    finally:
        os.chdir(orig_cwd)
        os.environ.pop("WGET_AT_OVERRIDE", None)
    return ns


def _build_warc_record(wtype, uri, body_bytes, content_type="application/http; msgtype=response"):
    payload_sha1 = b"sha1:" + base64.b32encode(hashlib.sha1(body_bytes).digest())
    http_head = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n" if wtype == "response" else b""
    block = http_head + body_bytes
    block_sha1 = b"sha1:" + base64.b32encode(hashlib.sha1(block).digest())
    hdrs = [
        b"WARC/1.0",
        b"WARC-Type: " + wtype.encode("ascii"),
        b"WARC-Record-ID: <urn:uuid:00000000-0000-0000-0000-000000000001>",
        b"WARC-Date: 2026-12-04T00:00:00Z",
        b"Content-Type: " + content_type.encode("ascii"),
        b"Content-Length: " + str(len(block)).encode("ascii"),
        b"WARC-Block-Digest: " + block_sha1,
    ]
    if uri:
        hdrs.append(b"WARC-Target-URI: " + uri.encode("ascii"))
    if wtype == "response":
        hdrs.append(b"WARC-Payload-Digest: " + payload_sha1)
    return b"\r\n".join(hdrs) + b"\r\n\r\n" + block + b"\r\n\r\n"


class TestPipeline(unittest.TestCase):
    def test_load_without_file_and_wget_args(self):
        with tempfile.TemporaryDirectory() as tmp:
            ns = _load_pipeline(tmp)
            ns["ZstdDict"].created = 9e18
            ns["ZstdDict"].data = None
            class _Item(dict):
                def log_output(self, m): pass
            item = _Item({"item_name": 'thread:98037487\x00forum:1181', "data_dir": tmp})
            ns["PrepareDirectories"](ns["TRACKER_ID"]).process(item)
            args = ns["WgetArgs"]().realize(item)
            self.assertIn("--lua-script", args)
            self.assertIn('gaia.lua', args)
            self.assertIn("--reject-reserved-subnets", args)
            self.assertIn("item-name://" + 'thread:98037487', args)
            for seed in ['https://www.gaiaonline.com/forum/t.98037487/', 'https://www.gaiaonline.com/forum/x/f.1181/?sequence=1']:
                self.assertIn(seed, args)
            from seesaw.config import realize
            env = realize(ns["_wget_env"](), item)
            self.assertIn("item_map", env)
            self.assertIn('thread:98037487', env["item_map"])

    def test_check_integrity_and_set_bad_urls(self):
        with tempfile.TemporaryDirectory() as tmp:
            ns = _load_pipeline(tmp)
            ns["ZstdDict"].created = 9e18
            ns["ZstdDict"].data = None
            class _Item(dict):
                def log_output(self, m): pass
            item = _Item({"item_name": 'thread:98037487\x00forum:1181', "data_dir": tmp})
            ns["PrepareDirectories"](ns["TRACKER_ID"]).process(item)
            warc_path = "%(item_dir)s/%(warc_file_base)s.warc.%(warc_ext)s" % item
            rec = _build_warc_record("response", "https://example.com/", b"hello world")
            with gzip.open(warc_path, "wb") as gz:
                gz.write(rec)
            ns["CheckIntegrity"]().process(item)

            bad_path = "%(item_dir)s/%(warc_file_base)s_bad-items.txt" % item
            with open(bad_path, "w") as fh:
                fh.write('thread:98037487' + "\n")
            ns["SetBadUrls"]().process(item)
            self.assertEqual(item["item_name"], 'forum:1181')

            with gzip.open(warc_path, "wb") as gz:
                gz.write(rec.replace(b"hello world", b"corrupt!!!!"))
            with self.assertRaises(Exception):
                ns["CheckIntegrity"]().process(item)

            ns["MoveFiles"]().process(item)
            self.assertFalse(os.path.exists(item["item_dir"]))
            self.assertTrue(os.path.exists("%(data_dir)s/%(warc_upload_name)s" % item))


    def test_zstd_dict_path_and_wget_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            ns = _load_pipeline(tmp)
            self.assertIn("/usr/local/bin/wget-lua", open(os.path.join(REPO_DIR, "pipeline.py")).read())
            zstd_mod = ns.get("zstandard")
            if zstd_mod is None:
                self.skipTest("zstandard not installed")
            dict_bytes = zstd_mod.train_dictionary(
                65536, [b"WARC/1.0\r\nContent-Length: 5\r\n\r\nhello"] * 20
            ).as_bytes()
            dict_path = os.path.join(tmp, "item.zstdict")
            with open(dict_path, "wb") as dfh:
                dfh.write(dict_bytes)
            warc_path = os.path.join(tmp, "rot-0000.warc.zst")
            cctx = zstd_mod.ZstdCompressor(dict_data=zstd_mod.ZstdCompressionDict(dict_bytes))
            payload = b"WARC/1.0\r\nWARC-Type: response\r\n\r\nOK"
            with open(warc_path, "wb") as wfh:
                wfh.write(cctx.compress(payload))
            ns["ZstdDict"].data = b"ROTATED_WRONG_DICT"
            raw_f, reader = ns["_iter_warc_stream"]({
                "item_dir": tmp,
                "warc_file_base": "rot-0000",
                "warc_ext": "zst",
                "zstd_dict_path": dict_path,
            })
            try:
                self.assertEqual(reader.read(), payload)
            finally:
                if reader is not raw_f:
                    reader.close()
                raw_f.close()


    def test_wget_args_flags(self):
        with tempfile.TemporaryDirectory() as tmp:
            ns = _load_pipeline(tmp)
            ns["ZstdDict"].created = 9e18
            ns["ZstdDict"].data = None
            item = {"item_dir": tmp, "warc_file_base": "test-0000", "item_name": ""}
            args = ns["WgetArgs"]().realize(item)
            self.assertNotIn("--impersonate", args)
            joined = " ".join(args)
            if ns["TRACKER_ID"] == "tieba":
                self.assertIn("Content-Type: multipart/form-data; boundary=-*endfield-", joined)
                self.assertIn("x_bd_data_type: protobuf", joined)
            elif ns["TRACKER_ID"] == "tapatalk":
                self.assertIn("Content-Type: text/xml", joined)
            elif ns["TRACKER_ID"] == "bowlroll":
                self.assertIn("X-Requested-With: XMLHttpRequest", joined)
                self.assertIn("Origin: https://bowlroll.net", joined)

    def test_lua_script(self):
        lua_bin = _find_lua()
        if not lua_bin:
            self.skipTest("lua 5.1 binary not installed")
        with tempfile.TemporaryDirectory() as tmp:
            mock_path = os.path.join(tmp, "mock.lua")
            test_path = os.path.join(tmp, "run_test.lua")
            with open(mock_path, "w") as fh:
                fh.write(LUA_MOCK)
            with open(test_path, "w") as fh:
                fh.write('dofile("' + mock_path.replace("\\", "\\\\") + '")\n' + LUA_TEST_BODY)
            env = dict(os.environ)
            env["item_dir"] = tmp
            env["warc_file_base"] = "test-0000"
            env["item_map"] = '{"https://www.gaiaonline.com/forum/t.98037487/":"thread:98037487","https://www.gaiaonline.com/tank/42/":"aquarium:42"}'
            res = subprocess.run(
                [lua_bin, test_path],
                cwd=REPO_DIR,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(res.returncode, 0, res.stdout + "\n" + res.stderr)
            self.assertIn("LUA_TESTS_OK", res.stdout)


LUA_MOCK = '-- Minimal Lua 5.1 mock environment for unit-testing ArchiveTeam wget-at scripts\n\nlocal bit = {}\nfunction bit.band(a, b)\n  local res, p = 0, 1\n  while a > 0 and b > 0 do\n    if (a % 2 == 1) and (b % 2 == 1) then res = res + p end\n    a = math.floor(a / 2)\n    b = math.floor(b / 2)\n    p = p * 2\n  end\n  return res\nend\nfunction bit.rshift(a, n) return math.floor(a / (2 ^ n)) end\nfunction bit.lshift(a, n) return a * (2 ^ n) end\n\n-- socket.url polyfill\npackage.preload["socket.url"] = function()\n  local M = {}\n  function M.unescape(s)\n    return (string.gsub(s, "%%([0-9a-fA-F][0-9a-fA-F])", function(h)\n      return string.char(tonumber(h, 16))\n    end))\n  end\n  function M.escape(s)\n    return (string.gsub(s, "([^a-zA-Z0-9_%.~%-])", function(c)\n      return string.format("%%%02X", string.byte(c))\n    end))\n  end\n  function M.parse(url)\n    local t = {}\n    local rest = url\n    t.scheme, rest = string.match(rest, "^([a-zA-Z][a-zA-Z0-9%+%.%-]*):(.*)$")\n    if not t.scheme then rest = url end\n    if string.sub(rest, 1, 2) == "//" then\n      rest = string.sub(rest, 3)\n      t.authority, rest = string.match(rest, "^([^/%?#]*)(.*)$")\n      if t.authority then\n        local hp = t.authority\n        local at = string.find(hp, "@", 1, true)\n        if at then hp = string.sub(hp, at + 1) end\n        t.host, t.port = string.match(hp, "^([^:]+):?(.*)$")\n        if t.port == "" then t.port = nil end\n      end\n    end\n    local hash = string.find(rest, "#", 1, true)\n    if hash then\n      t.fragment = string.sub(rest, hash + 1)\n      rest = string.sub(rest, 1, hash - 1)\n    end\n    local q = string.find(rest, "?", 1, true)\n    if q then\n      t.query = string.sub(rest, q + 1)\n      rest = string.sub(rest, 1, q - 1)\n    end\n    t.path = rest\n    return t\n  end\n  function M.absolute(base, rel)\n    if string.match(rel, "^[a-zA-Z][a-zA-Z0-9%+%.%-]*://") then return rel end\n    local b = M.parse(base)\n    if string.sub(rel, 1, 2) == "//" then\n      return (b.scheme or "https") .. ":" .. rel\n    end\n    local origin = (b.scheme or "https") .. "://" .. (b.authority or "")\n    if string.sub(rel, 1, 1) == "/" then\n      return origin .. rel\n    end\n    if string.sub(rel, 1, 1) == "?" then\n      return origin .. (b.path or "/") .. rel\n    end\n    local dir = string.match(b.path or "/", "^(.*/)") or "/"\n    return origin .. dir .. rel\n  end\n  return M\nend\n\n-- utf8 polyfill for Lua 5.1\npackage.preload["utf8"] = function()\n  local M = {}\n  function M.char(...)\n    local out = {}\n    for i = 1, select("#", ...) do\n      local c = select(i, ...)\n      if c < 0x80 then\n        out[#out + 1] = string.char(c)\n      elseif c < 0x800 then\n        out[#out + 1] = string.char(0xC0 + math.floor(c / 64), 0x80 + (c % 64))\n      elseif c < 0x10000 then\n        out[#out + 1] = string.char(0xE0 + math.floor(c / 4096), 0x80 + (math.floor(c / 64) % 64), 0x80 + (c % 64))\n      else\n        out[#out + 1] = string.char(0xF0 + math.floor(c / 262144), 0x80 + (math.floor(c / 4096) % 64), 0x80 + (math.floor(c / 64) % 64), 0x80 + (c % 64))\n      end\n    end\n    return table.concat(out)\n  end\n  return M\nend\n\n-- htmlEntities polyfill\npackage.preload["htmlEntities"] = function()\n  local M = {}\n  local map = { amp = "&", lt = "<", gt = ">", quot = \'"\', apos = "\'", nbsp = " " }\n  function M.decode(s)\n    s = string.gsub(s, "&#([0-9]+);", function(n) return string.char(tonumber(n) % 256) end)\n    s = string.gsub(s, "&#[xX]([0-9a-fA-F]+);", function(h) return string.char(tonumber(h, 16) % 256) end)\n    s = string.gsub(s, "&([a-zA-Z]+);", function(k) return map[k] or ("&" .. k .. ";") end)\n    return s\n  end\n  return M\nend\n\n-- basexx polyfill\npackage.preload["basexx"] = function()\n  local M = {}\n  local b64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"\n  function M.from_base64(data)\n    data = string.gsub(data, "[^" .. b64 .. "=]", "")\n    return (data:gsub(".", function(x)\n      if x == "=" then return "" end\n      local r, f = "", (b64:find(x, 1, true) - 1)\n      for i = 6, 1, -1 do r = r .. (f % 2^i - f % 2^(i-1) > 0 and "1" or "0") end\n      return r\n    end):gsub("%d%d%d?%d?%d?%d?%d?%d?", function(x)\n      if #x ~= 8 then return "" end\n      local c = 0\n      for i = 1, 8 do c = c + (x:sub(i,i) == "1" and 2^(8-i) or 0) end\n      return string.char(c)\n    end))\n  end\n  function M.to_base64(data)\n    return ((data:gsub(".", function(x)\n      local r, b = "", x:byte()\n      for i = 8, 1, -1 do r = r .. (b % 2^i - b % 2^(i-1) > 0 and "1" or "0") end\n      return r\n    end) .. "0000"):gsub("%d%d%d?%d?%d?%d?", function(x)\n      if #x < 6 then return "" end\n      local c = 0\n      for i = 1, 6 do c = c + (x:sub(i,i) == "1" and 2^(6-i) or 0) end\n      return b64:sub(c + 1, c + 1)\n    end) .. ({ "", "==", "=" })[#data % 3 + 1])\n  end\n  function M.from_url64(data)\n    data = string.gsub(string.gsub(data, "-", "+"), "_", "/")\n    local pad = (4 - (#data % 4)) % 4\n    data = data .. string.rep("=", pad)\n    return M.from_base64(data)\n  end\n  function M.to_hex(data)\n    return (string.gsub(data, ".", function(c) return string.format("%02X", string.byte(c)) end))\n  end\n  return M\nend\n\n-- Minimal JSON decoder/encoder for cjson mock\npackage.preload["cjson"] = function()\n  local M = { null = {} }\n  local function skip_ws(s, i)\n    local _, j = string.find(s, "^%s*", i)\n    return j + 1\n  end\n  local parse_val\n  local function parse_str(s, i)\n    i = i + 1\n    local out = {}\n    while i <= #s do\n      local c = string.sub(s, i, i)\n      if c == \'"\' then return table.concat(out), i + 1 end\n      if c == "\\\\" then\n        local n = string.sub(s, i + 1, i + 1)\n        if n == \'"\' or n == "\\\\" or n == "/" then out[#out + 1] = n; i = i + 2\n        elseif n == "n" then out[#out + 1] = "\\n"; i = i + 2\n        elseif n == "r" then out[#out + 1] = "\\r"; i = i + 2\n        elseif n == "t" then out[#out + 1] = "\\t"; i = i + 2\n        elseif n == "u" then\n          local hex = string.sub(s, i + 2, i + 5)\n          local cp = tonumber(hex, 16) or 32\n          if cp < 128 then out[#out + 1] = string.char(cp)\n          else out[#out + 1] = require("utf8").char(cp) end\n          i = i + 6\n        else out[#out + 1] = n; i = i + 2 end\n      else\n        out[#out + 1] = c; i = i + 1\n      end\n    end\n    error("unterminated string")\n  end\n  parse_val = function(s, i)\n    i = skip_ws(s, i)\n    local c = string.sub(s, i, i)\n    if c == \'"\' then return parse_str(s, i)\n    elseif c == "{" then\n      local obj = {}\n      i = skip_ws(s, i + 1)\n      if string.sub(s, i, i) == "}" then return obj, i + 1 end\n      while true do\n        local k; k, i = parse_str(s, i)\n        i = skip_ws(s, i)\n        assert(string.sub(s, i, i) == ":")\n        local v; v, i = parse_val(s, i + 1)\n        obj[k] = v\n        i = skip_ws(s, i)\n        local sep = string.sub(s, i, i)\n        if sep == "}" then return obj, i + 1 end\n        assert(sep == ",")\n        i = skip_ws(s, i + 1)\n      end\n    elseif c == "[" then\n      local arr = {}\n      i = skip_ws(s, i + 1)\n      if string.sub(s, i, i) == "]" then return arr, i + 1 end\n      while true do\n        local v; v, i = parse_val(s, i)\n        arr[#arr + 1] = v\n        i = skip_ws(s, i)\n        local sep = string.sub(s, i, i)\n        if sep == "]" then return arr, i + 1 end\n        assert(sep == ",")\n        i = skip_ws(s, i + 1)\n      end\n    elseif string.sub(s, i, i + 3) == "true" then return true, i + 4\n    elseif string.sub(s, i, i + 4) == "false" then return false, i + 5\n    elseif string.sub(s, i, i + 3) == "null" then return M.null, i + 4\n    else\n      local num = string.match(s, "^-?%d+%.?%d*[eE]?[+-]?%d*", i)\n      assert(num and #num > 0, "bad json at " .. i)\n      return tonumber(num), i + #num\n    end\n  end\n  function M.decode(s)\n    local v = parse_val(s, 1)\n    return v\n  end\n  function M.encode(v)\n    if v == M.null or v == nil then return "null" end\n    if type(v) == "boolean" or type(v) == "number" then return tostring(v) end\n    if type(v) == "string" then\n      return \'"\' .. string.gsub(v, \'[\\\\"\\n\\r\\t]\', {[\'\\\\\']=\'\\\\\\\\\',[\'"\']=\'\\\\"\',[\'\\n\']=\'\\\\n\',[\'\\r\']=\'\\\\r\',[\'\\t\']=\'\\\\t\'}) .. \'"\'\n    end\n    if type(v) == "table" then\n      local is_arr = (#v > 0)\n      local parts = {}\n      if is_arr then\n        for _, x in ipairs(v) do parts[#parts + 1] = M.encode(x) end\n        return "[" .. table.concat(parts, ",") .. "]"\n      else\n        for k, x in pairs(v) do parts[#parts + 1] = M.encode(tostring(k)) .. ":" .. M.encode(x) end\n        return "{" .. table.concat(parts, ",") .. "}"\n      end\n    end\n    return "null"\n  end\n  return M\nend\n\npackage.preload["ssl.https"] = function()\n  return {\n    requests = {},\n    mock_responses = {},\n    request = function(arg1, arg2)\n      local url = type(arg1) == "table" and arg1.url or arg1\n      table.insert(package.loaded["ssl.https"].requests, {url = url, body = arg2, opts = arg1})\n      local resp = package.loaded["ssl.https"].mock_responses[url]\n      if type(resp) == "function" then return resp(arg1, arg2) end\n      if resp then return resp.body, resp.code or 200, resp.headers or {}, "HTTP/1.1 200 OK" end\n      return \'{"status_code":200}\', 200, {}, "HTTP/1.1 200 OK"\n    end\n  }\nend\n\npackage.preload["socket.http"] = function()\n  return package.preload["ssl.https"]()\nend\n\npackage.preload["zlib"] = function()\n  return {\n    deflate = function()\n      return function(s) return s end\n    end\n  }\nend\n\npackage.preload["openssl.digest"] = function()\n  return {\n    new = function()\n      local buf = {}\n      return {\n        update = function(self, s) buf[#buf + 1] = s end,\n        final = function(self) return "0000000000000000" end\n      }\n    end\n  }\nend\n\nwget = {\n  callbacks = {},\n  actions = { NOTHING = 0, CONTINUE = 1, EXIT = 2, ABORT = 3 },\n  exits = { SUCCESS = 0, GENERIC_ERROR = 1, IO_FAIL = 3 }\n}\n'

LUA_TEST_BODY = r'''dofile("gaia.lua")
local https = require("ssl.https")
local tmp_f = os.getenv("item_dir") .. "/page.html"
local fh = assert(io.open(tmp_f, "w"))
fh:write('<html><body><a name="101"></a><a href="https://www.gaiaonline.com/forum/t.98037487_736/?showImagesAll=1#736">show</a><img src="https://img.example/a.png">[img]https://img.example/b c.jpg[/img]</body></html>')
fh:close()
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/forum/t.98037487/"}, {statcode=200, local_file=tmp_f}) == true)
local urls = wget.callbacks.get_urls(tmp_f, "https://www.gaiaonline.com/forum/t.98037487/", false, nil)
local got = {}
for _, u in ipairs(urls) do got[u.url] = true end
assert(got["https://img.example/a.png"], "expected img src")
assert(got["https://img.example/b%20c.jpg"], "expected space-escaped bbcode img")
assert(got["https://www.gaiaonline.com/forum/t.98037487_16/"], "expected thread next page (1-based offsets, step 15)")

-- Broken external image must NOT abort item and must trigger Wayback fallback
https.mock_responses["https://archive.org/wayback/available?url=https%3A%2F%2Fimg.example%2Fa.png"] = {
  code = 200,
  body = '{"archived_snapshots":{"closest":{"available":true,"timestamp":"20200101000000"}}}'
}
assert(wget.callbacks.httploop_result({url="https://img.example/a.png"}, nil, {statcode=404}) == wget.actions.EXIT)
local wb = wget.callbacks.get_urls(nil, "https://img.example/a.png", false, nil)
assert(#wb == 1 and wb[1].url == "https://web.archive.org/web/20200101000000im_/https://img.example/a.png", "expected wayback image fallback")

local ok = wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/tank/42/"}, {statcode=200, local_file=tmp_f})
assert(ok == false, "expected aquarium without body#tank marker to be skipped")
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/forum/t.98037487/"}, {statcode=401, local_file=tmp_f}) == true, "login gate 401 should write")
assert(find_item("item-name://profile:12345").value == "12345"); assert(find_item("https://www.gaiaonline.com/profiles/user99/12345/").raw == "profile:12345"); assert(find_item("https://www.gaiaonline.com/profiles/someone-else/67890/").raw == "profile:67890"); assert(find_item("https://www.gaiaonline.com/forum/some-forum/some-thread/t.98037487/").raw == "thread:98037487"); assert(wget.callbacks.httploop_result({url="item-name://thread:99"}, nil, {statcode=0}) == wget.actions.EXIT)

-- Aquarium: pages with comment_item_text bodies paginate and collect images
local tank_f = os.getenv("item_dir") .. "/tank.html"
local fht = assert(io.open(tank_f, "w"))
fht:write('<html><body id="tank"><div class="comment_item_text">look https://offsite.example.org/pic.png</div><img src="https://img.example/tank.png"></body></html>')
fht:close()
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/tank/42/"}, {statcode=200, local_file=tank_f}) == true)
local turls = wget.callbacks.get_urls(tank_f, "https://www.gaiaonline.com/tank/42/", false, nil)
local tgot = {}
for _, u in ipairs(turls) do tgot[u.url] = true end
assert(tgot["https://img.example/tank.png"], "expected tank img queued")
assert(tgot["https://www.gaiaonline.com/tank/42/2"], "expected tank next page")

-- Guild soft-404: kept as evidence (record written), never crawled, never retried
local g_f = os.getenv("item_dir") .. "/guild.html"
local fhg = assert(io.open(g_f, "w"))
fhg:write('<html><head><title>Oops!</title></head><body>Sorry!</body></html>')
fhg:close()
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/guilds/id.777/"}, {statcode=200, local_file=g_f}) == true, "guild soft-404 should be kept as evidence")
local gurls = wget.callbacks.get_urls(g_f, "https://www.gaiaonline.com/guilds/id.777/", false, nil)
assert(#gurls == 0, "guild not-found page must not be crawled")
assert(wget.callbacks.httploop_result({url="https://www.gaiaonline.com/guilds/id.777/"}, nil, {statcode=200}) == wget.actions.NOTHING)

-- Guild forum CRITICAL ERROR (PHP TypeError, HTTP 500): kept, not retried, not crawled
local g5_f = os.getenv("item_dir") .. "/guild500.html"
local fhg5 = assert(io.open(g5_f, "w"))
fhg5:write('<html><head><title>CRITICAL ERROR</title></head><body>TypeError: Unsupported operand types</body></html>')
fhg5:close()
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/guilds/viewforum.php?f=888&start=0"}, {statcode=500, local_file=g5_f}) == true, "guild CRITICAL ERROR kept without retry")
assert(wget.callbacks.httploop_result({url="https://www.gaiaonline.com/guilds/viewforum.php?f=888&start=0"}, nil, {statcode=500}) == wget.actions.NOTHING, "guild CRITICAL ERROR must not be retried")
local g5urls = wget.callbacks.get_urls(g5_f, "https://www.gaiaonline.com/guilds/viewforum.php?f=888&start=0", false, nil)
assert(#g5urls == 0, "guild CRITICAL ERROR page must not be crawled")

-- Ordering independence: httploop_result called BEFORE write_to_warc also
-- refuses to retry a guild not-found page (it sniffs local_file directly).
local g6_f = os.getenv("item_dir") .. "/guild500b.html"
local fhg6 = assert(io.open(g6_f, "w"))
fhg6:write('<html><head><title>Database Error</title></head><body>Unknown column</body></html>')
fhg6:close()
assert(wget.callbacks.httploop_result({url="https://www.gaiaonline.com/guilds/viewtopic.php?t=123"}, nil, {statcode=500, local_file=g6_f}) == wget.actions.NOTHING, "guild soft-404 must be accepted even when write_to_warc has not run yet")
assert(wget.callbacks.write_to_warc({url="https://www.gaiaonline.com/guilds/viewtopic.php?t=123"}, {statcode=500, local_file=g6_f}) == true, "guild Database Error kept without retry")
print("LUA_TESTS_OK")'''
