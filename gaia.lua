local urlparse = require("socket.url")
local http = require("socket.http")
local https = require("ssl.https")
local cjson = require("cjson")

local item_dir = os.getenv("item_dir")
local warc_file_base = os.getenv("warc_file_base")
local item_map_raw = os.getenv("item_map") or "{}"
local ok_map, item_map = pcall(cjson.decode, item_map_raw)
if not ok_map or type(item_map) ~= "table" then
  item_map = {}
end

local item_type = nil
local item_value = nil
local item_name = nil

local downloaded = {}
local addedtolist = {}
local abortgrab = false
local killgrab = false
local bad_items = {}
local retry_url = false
local tries = 0
local last_status_code = 200

local last_page_sig = {}
local wb_tried = {}
local ext_retries = {}
local discovered_outlinks = {}
local url_item = {}
local aborted_items = {}
local url_tries = {}
local url_status = {}
local not_found_urls = {}

local function is_gaia_page(u)
  local host = string.match(u or "", "^https?://([^/:]+)")
  if not host then
    return false
  end
  host = string.lower(host)
  return host == "www.gaiaonline.com" or host == "gaiaonline.com"
end

local function is_internal_host(host)
  if not host or host == "" then
    return true
  end
  host = string.lower(host)
  return host == "gaiaonline.com" or string.match(host, "%.gaiaonline%.com$") ~= nil
      or host == "archive.org" or string.match(host, "%.archive%.org$") ~= nil
end

local function extract_outlinks(text)
  if not text or text == "" then
    return
  end
  for u in string.gmatch(text, [=[https?://[^%s<>'")%]]+]=]) do
    u = string.gsub(u, [=[[%)%.,;:!%?'" ]+$]=], "")
    local host = string.match(u, "^https?://([^/:]+)")
    if host and not is_internal_host(host) then
      discovered_outlinks[u] = true
    end
  end
end

abort_item = function(item)
  if not item then
    item = item_name
  end
  if item then
    aborted_items[item] = true
    if item == item_name then
      abortgrab = true
    end
    if not bad_items[item] then
      io.stdout:write("Aborting item " .. tostring(item) .. ".\n")
      io.stdout:flush()
      bad_items[item] = true
    end
  end
end

read_file = function(file)
  if file then
    local f = io.open(file, "rb")
    if not f then
      return nil
    end
    local data = f:read("*all")
    f:close()
    return data
  end
  return nil
end

processed = function(url)
  return downloaded[url] or addedtolist[url] or false
end

local function detect_login_gate(html, url_str, status_code)
  if status_code == 401 then
    return true
  end
  if url_str and (string.match(string.lower(url_str), "/login[/?]?") or string.match(string.lower(url_str), "/signin[/?]?")) then
    return true
  end
  local low = string.lower(html or "")
  local patterns = {
    "you must be logged in to view",
    "please log in to view",
    "sign in to view this",
    "is members only",
    "is for members only",
    "you must log in or sign up",
    "to access this part of the site, you must be a gaia member",
  }
  for _, pat in ipairs(patterns) do
    if string.find(low, pat, 1, true) then
      return true
    end
  end
  return false
end

local function is_not_found(html)
  local low = string.lower(html or "")
  return string.find(low, "no page here", 1, true) ~= nil
      or string.find(low, "error 404", 1, true) ~= nil
      or string.find(low, "page not found", 1, true) ~= nil
end

-- Gaia's legacy phpBB-derived guild subsystem serves its own, much less
-- sanitized not-found pages than the modern /forum/ system (gaiacore.py
-- confirmed): `Oops!` (bad guild id), `Database Error` (bad topic id),
-- `CRITICAL ERROR` (bad forum id -- an unhandled PHP TypeError served with
-- HTTP 500, not a clean 404) and `Session Error`. Existence is therefore
-- checked by <title>, and such pages are archived-but-not-crawled rather
-- than retried.
local GUILD_NOT_FOUND_TITLES = { "Oops!", "Database Error", "CRITICAL ERROR", "Session Error" }

local function is_guild_not_found(html)
  local title = string.match(html or "", "<[Tt][Ii][Tt][Ll][Ee]>([^<]*)</[Tt][Ii][Tt][Ll][Ee]>")
  if not title then
    return false
  end
  for _, t in ipairs(GUILD_NOT_FOUND_TITLES) do
    if string.find(title, t, 1, true) then
      return true
    end
  end
  return false
end

local function is_guild_url(url_str)
  return string.match(url_str or "", "^https?://[%w%-%.]*gaiaonline%.com/guilds/") ~= nil
end

find_item = function(url)
  local raw = item_map[url]
  if not raw and string.sub(url, 1, 12) == "item-name://" then
    raw = string.sub(url, 13)
  end
  if raw then
    local itype, val = string.match(raw, "^([^:]+):(.+)$")
    if (itype == "thread" or itype == "forum" or itype == "profile" or itype == "aquarium"
        or itype == "journal" or itype == "guild" or itype == "guild_forum" or itype == "guild_topic") and val then
      return {["type"] = itype, ["value"] = val, ["raw"] = raw}
    end
  end
  -- Redirect attribution: gaiaonline.com 301s "/forum/t.<id>/" and
  -- "/profiles/x/<id>/" to canonical slugged URLs that are never in item_map.
  -- This must run for every URL, not just the first item's URLs: in a
  -- 10-item batch, items 2..N arrive at their redirected URL, and gating
  -- this on `not item_name` attributes them to item 1.
  local tid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/forum/.-t%.(%d+)")
  if tid then
    return {["type"] = "thread", ["value"] = tid, ["raw"] = "thread:" .. tid}
  end
  local fid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/forum/.-f%.(%d+)")
  if fid then
    return {["type"] = "forum", ["value"] = fid, ["raw"] = "forum:" .. fid}
  end
  local pid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/profiles/[^/]+/(%d+)/?")
           or string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/profiles/(%d+)/?")
  if pid then
    return {["type"] = "profile", ["value"] = pid, ["raw"] = "profile:" .. pid}
  end
  local aid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/tank/(%d+)/?")
  if aid then
    return {["type"] = "aquarium", ["value"] = aid, ["raw"] = "aquarium:" .. aid}
  end
  local jid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/journal/%?mode=archive&u=(%d+)")
  if jid then
    return {["type"] = "journal", ["value"] = jid, ["raw"] = "journal:" .. jid}
  end
  local gid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/id%.(%d+)/?")
  if gid then
    return {["type"] = "guild", ["value"] = gid, ["raw"] = "guild:" .. gid}
  end
  local gfid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/viewforum%.php%?f=(%d+)")
  if gfid then
    return {["type"] = "guild_forum", ["value"] = gfid, ["raw"] = "guild_forum:" .. gfid}
  end
  local gtid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/viewtopic%.php%?t=(%d+)")
  if gtid then
    return {["type"] = "guild_topic", ["value"] = gtid, ["raw"] = "guild_topic:" .. gtid}
  end
  return nil
end

set_item = function(url)
  if url_item[url] then
    local owner = url_item[url]
    if owner ~= item_name then
      item_name = owner
      abortgrab = (aborted_items[owner] == true)
    end
    return
  end
  local found = find_item(url)
  if found then
    item_type = found["type"]
    item_value = found["value"]
    url_item[url] = found["raw"]
    if found["raw"] ~= item_name then
      retry_url = false
      tries = 0
      item_name = found["raw"]
      abortgrab = (aborted_items[item_name] == true)
      print("Archiving item " .. item_name)
    end
  end
end

allowed = function(url, parenturl)
  if not url or string.match(url, "^mailto:") or string.match(url, "^javascript:") then
    return false
  end
  local host = string.match(url, "^https?://([^/:]+)")
  return host ~= nil
end

wget.callbacks.download_child_p = function(urlpos, parent, depth, start_url_parsed, iri, verdict, reason)
  return false
end

local function collect_images(html, queue_url)
  for img in string.gmatch(html, '<[iI][mM][gG][^>]+[sS][rR][cC]="([^"]+)"') do
    if string.match(img, "^https?://") then
      queue_url(img)
    end
  end
  for img in string.gmatch(html, "<[iI][mM][gG][^>]+[sS][rR][cC]='([^']+)'") do
    if string.match(img, "^https?://") then
      queue_url(img)
    end
  end
  for img in string.gmatch(html, '%[[iI][mM][gG]%]%s*(https?://.-)%s*%[/[iI][mM][gG]%]') do
    queue_url(img)
  end
end

local function make_sig(list)
  table.sort(list)
  return table.concat(list, ",")
end

local function wayback_closest_image(url_str)
  http.TIMEOUT = 15
  local api_url = "https://archive.org/wayback/available?url=" .. urlparse.escape(url_str)
  local ok_req, body, code = pcall(https.request, api_url)
  if not ok_req or code ~= 200 or not body or body == "" then
    return nil
  end
  local ok_json, meta = pcall(cjson.decode, body)
  if not ok_json or type(meta) ~= "table" then
    return nil
  end
  local snaps = meta["archived_snapshots"]
  if type(snaps) ~= "table" then
    return nil
  end
  local closest = snaps["closest"]
  if type(closest) == "table" and closest["available"] and closest["timestamp"] then
    return "https://web.archive.org/web/" .. tostring(closest["timestamp"]) .. "im_/" .. url_str
  end
  return nil
end

local function extract_content_outlinks(html, url)
  -- Only scan user-authored message/about/journal blocks (avoid ad-tech/W3C/GTM boilerplate).
  for msg in string.gmatch(html, '<div class="messagecontent clearfix">(.-)</div>%s*</div>%s*</div>') do
    msg = string.gsub(msg, '%[[iI][mM][gG]%].-%[/[iI][mM][gG]%]', " ")
    msg = string.gsub(msg, "<[^>]+>", " ")
    extract_outlinks(msg)
  end
  for msg in string.gmatch(html, 'class="comment_item_text[^"]*"[^>]*>(.-)</div>') do
    msg = string.gsub(msg, "<[^>]+>", " ")
    extract_outlinks(msg)
  end
  local about = string.match(html, 'id="id_about">.-</h2>(.-)<div class="panel')
  if about then
    about = string.gsub(about, "<[^>]+>", " ")
    extract_outlinks(about)
  end
  if string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/journal/%?mode=view&") then
    -- gaiacore.py: the article body is <div class="post-body postcontent">.*?</div>
    local entry = string.match(html, '<div class="post%-body postcontent">(.-)</div>')
    if entry then
        entry = string.gsub(entry, "<[^>]+>", " ")
      extract_outlinks(entry)
    end
  end
  if string.match(url, "/guilds/viewtopic%.php") then
    -- gaiacore.py: anchored on the real sibling div that follows a post's
    -- content (guild topic posts routinely contain their own nested divs).
    for msg in string.gmatch(html, '<div class="content postcontent">(.-)</div>%s*<div class="bottom%-left">') do
        msg = string.gsub(msg, '%[[iI][mM][gG]%].-%[/[iI][mM][gG]%]', " ")
      msg = string.gsub(msg, "<[^>]+>", " ")
      extract_outlinks(msg)
    end
  end
end

wget.callbacks.get_urls = function(file, url, is_css, iri)
  local urls = {}
  downloaded[url] = true
  local owner = url_item[url] or item_name
  if owner and aborted_items[owner] then
    return urls
  end

  local seen = {}
  local function queue_url(u)
    if not u or u == "" then
      return
    end
    u = string.gsub(string.gsub(u, "&amp;", "&"), " ", "%%20")
    if seen[u] or processed(u) then
      return
    end
    seen[u] = true
    addedtolist[u] = true
    url_item[u] = owner
    table.insert(urls, {url = u})
  end

  -- Fallback to Wayback Machine when an external third-party image fails
  if not is_gaia_page(url) then
    local code = url_status[url] or last_status_code
    if code ~= 200
       and not string.match(url, "^https?://web%.archive%.org/")
       and not wb_tried[url] then
      wb_tried[url] = true
      local wb = wayback_closest_image(url)
      if wb then
        queue_url(wb)
      end
    end
    return urls
  end

  local html = read_file(file)
  if not html or #html == 0 then
    return urls
  end

  if is_guild_url(url) and (not_found_urls[url] or is_guild_not_found(html)) then
    return urls
  end
  if detect_login_gate(html, url, 200) or is_not_found(html) then
    return urls
  end

  extract_content_outlinks(html, url)

  -- 1. Forum thread (/forum/.../t.<tid> or /forum/t.<tid>_<offset>/)
  local tid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/forum/.-t%.(%d+)")
  if tid then
    local posts = {}
    local pseen = {}
    for pid in string.gmatch(html, "Post:%s*" .. tid .. "_(%d+)%s*created on") do
      if not pseen[pid] then pseen[pid] = true; table.insert(posts, pid) end
    end
    for pid in string.gmatch(html, '<a name="(%d+)"></a>') do
      if not pseen[pid] then pseen[pid] = true; table.insert(posts, pid) end
    end
    local sig = make_sig(posts)
    if #posts > 0 and sig ~= last_page_sig["thread:" .. tid] then
      last_page_sig["thread:" .. tid] = sig
      collect_images(html, queue_url)
      -- Gaia thread offsets are 1-based and step by 15: _1 (posts 1-15),
      -- _16 (posts 16-30), ... The base page /forum/t.<id>/ is page 1.
      local cur_off = tonumber(string.match(url, "t%.%d+_(%d+)/?$")) or 1
      local next_off = cur_off + 15
      if next_off <= 30000 then
        queue_url(string.format("https://www.gaiaonline.com/forum/t.%s_%d/", tid, next_off))
      end
    end
    return urls
  end

  -- 2. Forum topic listing (/forum/.../f.<fid>/?sequence=<N>)
  local fbase, fid, fseq = string.match(url, "^(https?://[%w%-%.]*gaiaonline%.com/forum/.-f%.(%d+)/?)%?sequence=(%d+)")
  if fbase and fid and fseq then
    if not string.find(html, "No topics available", 1, true) then
      local tpaths = {}
      local tseen = {}
      for tp in string.gmatch(html, 'href="(/forum/[a-z0-9%-]+/[a-z0-9%-]+/t%.%d+)[^"]*"') do
        if not tseen[tp] then tseen[tp] = true; table.insert(tpaths, tp) end
      end
      local sig = make_sig(tpaths)
      if #tpaths > 0 and sig ~= last_page_sig["forum:" .. fid] then
        last_page_sig["forum:" .. fid] = sig
        local next_off = tonumber(fseq) + 40
        if next_off <= 80000 then
          local base_clean = string.gsub(fbase, "/+$", "")
          queue_url(string.format("%s/?sequence=%d", base_clean, next_off))
        end
      end
    end
    return urls
  end

  -- 3. Profile (/profiles/.../<id>/)
  if string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/profiles/") then
    local lower = string.lower(html)
    if not string.match(lower, "<title>%s*general error%s*|") then
      collect_images(html, queue_url)
      if not string.match(url, "%?mode=") then
        local base_p = string.gsub(url, "/+$", "") .. "/"
        queue_url(base_p .. "?mode=comments")
        queue_url(base_p .. "?mode=friends")
      end
    end
    return urls
  end

  -- 4. Aquarium (/tank/<uid>/ or /tank/<uid>/<page>)
  local aid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/tank/(%d+)/?$")
  local apage = 1
  if not aid then
    local aid2, p2 = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/tank/(%d+)/(%d+)$")
    if aid2 and p2 then
      aid = aid2
      apage = tonumber(p2) or 1
    end
  end
  if aid then
    if not string.find(html, '<body id="tank">', 1, true) then
      return urls
    end
    if apage == 1 then
      queue_url("https://graphics.gaiaonline.com/images/Gaia_Flash/aquarium/FishTank.swf")
    end
    local comments = {}
    for c in string.gmatch(html, 'class="comment_item_text[^"]*"[^>]*>(.-)</div>') do
      table.insert(comments, c)
    end
    if #comments > 0 then
      local sig = make_sig(comments)
      if sig ~= last_page_sig["tank:" .. aid] then
        last_page_sig["tank:" .. aid] = sig
        collect_images(html, queue_url)
        if apage < 2000 then
          queue_url(string.format("https://www.gaiaonline.com/tank/%s/%d", aid, apage + 1))
        end
      end
    end
    return urls
  end

  -- 5. Journal (/journal/?mode=archive&u=<id> -> /journal/?mode=view&post_id=<pid>&u=<id>)
  local juid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/journal/%?mode=archive&u=(%d+)")
  if juid then
    if string.find(html, "Archive Listing", 1, true) then
      for post_id in string.gmatch(html, "[?&]post_id=(%d+)") do
        queue_url(string.format("https://www.gaiaonline.com/journal/?mode=view&post_id=%s&u=%s", post_id, juid))
      end
    end
    return urls
  end
  if string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/journal/%?mode=view&") then
    collect_images(html, queue_url)
    return urls
  end

  -- 6. Guild (/guilds/id.<gid>/ and /guilds/memberlist/<page>/id.<gid>)
  local mpage, mgid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/memberlist/(%d+)/id%.(%d+)")
  if mpage and mgid then
    local members = {}
    local mseen = {}
    for mid in string.gmatch(html, '<tr class="membership_row.-profiles/[^/"]+/(%d+)/') do
      if not mseen[mid] then mseen[mid] = true; table.insert(members, mid) end
    end
    local sig = make_sig(members)
    local pg = tonumber(mpage) or 1
    if #members > 0 and sig ~= last_page_sig["gmembers:" .. mgid] then
      last_page_sig["gmembers:" .. mgid] = sig
      if pg < 2000 then
        queue_url(string.format("https://www.gaiaonline.com/guilds/memberlist/%d/id.%s", pg + 1, mgid))
      end
    end
    return urls
  end
  local gid = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/id%.(%d+)/?")
  if gid then
    local root_fid = string.match(html, 'id="guilds_forum"[^>]*><a href="/guilds/viewforum%.php%?f=(%d+)"')
    if root_fid then
      queue_url("https://www.gaiaonline.com/guilds/viewforum.php?f=" .. root_fid .. "&start=0")
    end
    queue_url("https://www.gaiaonline.com/guilds/memberlist/1/id." .. gid)
    collect_images(html, queue_url)
    return urls
  end

  -- 7. Guild forum (/guilds/viewforum.php?f=<fid>&start=<N>)
  local gfid, gstart = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/viewforum%.php%?f=(%d+)&start=(%d+)")
  if gfid and gstart then
    local topics = {}
    local tseen = {}
    for t in string.gmatch(html, "viewtopic%.php%?t=(%d+)") do
      if not tseen[t] then tseen[t] = true; table.insert(topics, t) end
    end
    local sig = make_sig(topics)
    if #topics > 0 and sig ~= last_page_sig["gforum:" .. gfid] then
      last_page_sig["gforum:" .. gfid] = sig
      local next_s = tonumber(gstart) + 40
      if next_s <= 80000 then
        queue_url(string.format("https://www.gaiaonline.com/guilds/viewforum.php?f=%s&start=%d", gfid, next_s))
      end
    end
    return urls
  end

  -- 8. Guild topic (/guilds/viewtopic.php?t=<tid>&page=<N>)
  local gtid, gtpage = string.match(url, "^https?://[%w%-%.]*gaiaonline%.com/guilds/viewtopic%.php%?t=(%d+)&page=(%d+)")
  if gtid and gtpage then
    local posts = {}
    local pseen = {}
    for p in string.gmatch(html, '<a name="(%d+)"></a>') do
      if not pseen[p] then pseen[p] = true; table.insert(posts, p) end
    end
    local sig = make_sig(posts)
    if #posts > 0 and sig ~= last_page_sig["gtopic:" .. gtid] then
      last_page_sig["gtopic:" .. gtid] = sig
      collect_images(html, queue_url)
      local next_p = (tonumber(gtpage) or 1) + 1
      if next_p <= 2000 then
        queue_url(string.format("https://www.gaiaonline.com/guilds/viewtopic.php?t=%s&page=%d", gtid, next_p))
      end
    end
    return urls
  end

  return urls
end

wget.callbacks.write_to_warc = function(url, http_stat)
  local status_code = http_stat["statcode"]
  local url_str = url["url"]
  last_status_code = status_code
  url_status[url_str] = status_code
  set_item(url_str)
  local owner = url_item[url_str] or item_name
  if not owner then
    abort_item()
    return false
  end
  if aborted_items[owner] then
    return false
  end

  if not is_gaia_page(url_str) then
    if status_code == 200 then
      retry_url = false
      return true
    end
    if status_code == 403 or status_code == 404 or status_code == 410 then
      -- Preserve real 403/404 response for broken external image before Wayback fallback
      retry_url = false
      return true
    end
    retry_url = (status_code == 429 or status_code >= 500 or status_code == 0)
    return false
  end

  -- Guild subsystem soft-404s (see is_guild_not_found): archived as evidence
  -- (record kept), never retried, never crawled further.
  if is_guild_url(url_str) and (status_code == 200 or status_code == 500) then
    local ghtml = read_file(http_stat["local_file"]) or ""
    if ghtml ~= "" and is_guild_not_found(ghtml) then
      retry_url = false
      not_found_urls[url_str] = true
      return true
    end
  end

  if status_code == 429 or status_code >= 500 or status_code == 0 then
    retry_url = true
    return false
  end
  if status_code == 401 then
    retry_url = false
    return true
  end
  if status_code == 404 or status_code == 410 then
    retry_url = false
    return false
  end
  if status_code ~= 200 then
    return false
  end

  local html = read_file(http_stat["local_file"]) or ""
  if detect_login_gate(html, url_str, status_code) then
    retry_url = false
    return true
  end
  if is_not_found(html) then
    retry_url = false
    return false
  end
  if string.match(url_str, "/profiles/") and string.match(string.lower(html), "<title>%s*general error%s*|") then
    retry_url = false
    return false
  end
  if string.match(url_str, "^https?://[%w%-%.]*gaiaonline%.com/tank/") and not string.find(html, '<body id="tank">', 1, true) then
    retry_url = false
    return false
  end
  if string.match(url_str, "^https?://[%w%-%.]*gaiaonline%.com/journal/%?mode=archive&") and not string.find(html, "Archive Listing", 1, true) then
    retry_url = false
    return false
  end

  retry_url = false
  return true
end

wget.callbacks.httploop_result = function(url, err, http_stat)
  local status_code = http_stat["statcode"]
  local url_str = url["url"]
  last_status_code = status_code
  url_status[url_str] = status_code
  if killgrab then
    return wget.actions.ABORT
  end
  if string.sub(url_str, 1, 12) == "item-name://" then
    set_item(url_str)
    return wget.actions.EXIT
  end
  set_item(url_str)
  local owner = url_item[url_str] or item_name
  if owner and aborted_items[owner] then
    abort_item(owner)
    return wget.actions.EXIT
  end
  -- Archived as evidence but known-missing: finish without retry.
  if not_found_urls[url_str] then
    downloaded[url_str] = true
    url_tries[url_str] = 0
    return wget.actions.NOTHING
  end
  -- Belt-and-braces: if httploop_result runs before write_to_warc, the
  -- not_found_urls marker is not set yet, so sniff the body directly. A URL
  -- whose <title> matches the not-found set is accepted without retry.
  if is_guild_url(url_str) and (status_code == 200 or status_code == 500) and http_stat["local_file"] then
    local ghtml = read_file(http_stat["local_file"]) or ""
    if ghtml ~= "" and is_guild_not_found(ghtml) then
      not_found_urls[url_str] = true
      downloaded[url_str] = true
      url_tries[url_str] = 0
      return wget.actions.NOTHING
    end
  end

  -- Broken third-party image hosts never abort the Gaia item
  if not is_gaia_page(url_str) then
    if retry_url or status_code == 429 or status_code >= 500 then
      retry_url = false
      ext_retries[url_str] = (ext_retries[url_str] or 0) + 1
      if ext_retries[url_str] <= 1 then
        os.execute("sleep 2")
        return wget.actions.CONTINUE
      end
      return wget.actions.EXIT
    end
    if status_code == 0 or status_code >= 400 then
      return wget.actions.EXIT
    end
    downloaded[url_str] = true
    return wget.actions.NOTHING
  end

  if retry_url or status_code == 0 or status_code == 429 or status_code >= 500 then
    retry_url = false
    local t = (url_tries[url_str] or 0) + 1
    url_tries[url_str] = t
    tries = t
    if t > 5 then
      url_tries[url_str] = 0
      tries = 0
      abort_item(owner)
      return wget.actions.EXIT
    end
    local sleep_time = math.max(2, math.random(
      math.floor(math.pow(2, t - 0.5)),
      math.floor(math.pow(2, t))
    ))
    os.execute("sleep " .. sleep_time)
    return wget.actions.CONTINUE
  end
  downloaded[url_str] = true
  url_tries[url_str] = 0
  tries = 0
  return wget.actions.NOTHING
end

wget.callbacks.finish = function(start_time, end_time, wall_time, numurls, total_downloaded_bytes, total_multi_items)
  local bad_items_file = item_dir .. "/" .. warc_file_base .. "_bad-items.txt"
  local f = io.open(bad_items_file, "w")
  if f then
    for k, _ in pairs(bad_items) do
      f:write(k .. "\n")
    end
    f:close()
  end

  local urls_key = os.getenv("GAIA_URLS_BACKFEED_KEY")
  if urls_key and urls_key ~= "" then
    local payload = nil
    local count = 0
    for item, _ in pairs(discovered_outlinks) do
      payload = payload and (payload .. "\0" .. item) or item
      count = count + 1
      if count == 1000 then
        https.request("https://legacy-api.arpa.li/backfeed/legacy/" .. urls_key, payload .. "\0")
        payload = nil
        count = 0
      end
    end
    if payload then
      https.request("https://legacy-api.arpa.li/backfeed/legacy/" .. urls_key, payload .. "\0")
    end
  end
end

wget.callbacks.before_exit = function(exit_status, exit_status_string)
  if killgrab then
    return wget.exits.IO_FAIL
  end
  return exit_status
end
