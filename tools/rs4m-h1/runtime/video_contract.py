"""Public video fields shared by the publisher and snapshot readers."""
import re
import unicodedata
from urllib.parse import quote, unquote, urlsplit

PROVIDERS = ("odysee", "dtube")
HOSTS = {"odysee": "odysee.com", "dtube": "d.tube"}
CLAIM = r"[A-Za-z0-9_.~-]+:[a-f0-9]{1,40}"
PATHS = {
    "odysee": re.compile(rf"/(?:@{CLAIM}/)?{CLAIM}", re.I),
    "dtube": re.compile(r"/watch/[A-Za-z0-9_-]{1,120}"),
}
ITEM_FIELDS = {
    "id", "collection", "number", "page_url", "state", "slideshow",
    "description", "desired_revision", "revisions", "og", "title", "links",
}


def public_link(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 1024:
        raise ValueError("VIDEO_URL_FORMAT")
    if any(ord(c) < 33 or ord(c) == 127 for c in value) or "\\" in value:
        raise ValueError("VIDEO_URL_FORMAT")
    try:
        parts = urlsplit(value)
        path = unquote(parts.path, errors="strict").rstrip("/")
    except (ValueError, UnicodeError):
        raise ValueError("VIDEO_URL_FORMAT") from None
    for provider, host in HOSTS.items():
        if parts.scheme == "https" and parts.netloc.lower() == host and PATHS[provider].fullmatch(path):
            return provider, f"https://{host}{path}"
    raise ValueError("VIDEO_URL_PROVIDER_OR_PATH")


def input_role(name):
    name = name.casefold()
    stem, _, ext = name.rpartition(".")
    if ext == "url":
        return "original"
    if ext == "txt" and name != "og.txt":
        return "txt"
    if ext in ("jpg", "png") and (stem == "og" or stem.endswith(".og")):
        return "og"
    raise ValueError("INVALID_VIDEO_REPLACEMENT")


def parse_links(raw):
    if len(raw) > 4096:
        raise ValueError("VIDEO_URL_TOO_LARGE")
    try:
        lines = [line.strip() for line in raw.decode("utf-8-sig").splitlines() if line.strip()]
    except UnicodeError:
        raise ValueError("VIDEO_URL_UTF8") from None
    if lines and lines[0].casefold() == "[internetshortcut]":
        links = [line[4:] for line in lines[1:] if line.casefold().startswith("url=")]
        if len(links) != 1:
            raise ValueError("VIDEO_SHORTCUT_FORMAT")
        lines = links
    if not 1 <= len(lines) <= 2:
        raise ValueError("VIDEO_URL_REQUIRED")
    links = {}
    for value in lines:
        provider, link = public_link(value)
        if provider in links:
            raise ValueError("VIDEO_PROVIDER_DUPLICATE")
        links[provider] = link
    return links


def embed_links(links):
    frames = {}
    if "odysee" in links:
        claim = urlsplit(links["odysee"]).path[1:]
        frames["odysee"] = "https://odysee.com/%24/embed/" + quote(claim, safe="")
    if "dtube" in links:
        frames["dtube"] = "https://play.d.tube?v=" + links["dtube"].rsplit("/", 1)[1]
    return frames


def plain(value, limit):
    value = unicodedata.normalize("NFC", value)
    cleaned = "".join(c for c in value if c in "\n\t" or not unicodedata.category(c).startswith("C")
                      or c in "\u200c\u200d")
    return cleaned.strip()[:limit].rstrip()


def og_path(key, og):
    return f"/videa/og/{key}-{og['sha256'][:12]}{og['ext']}"

DEFAULT_OG_PATH = "images/og-default.jpg"
LEGACY_FALLBACK_SHA256 = "81df81efafcaab77f716a62b9c8500099fdedd4472ea5d33d0f80e4ebdcaa8bb"


def image_name(path, ids):
    match = re.fullmatch(r"videa/og/(bgzona-v-[0-9]{5})-[a-f0-9]{12}\.(?:jpg|png)", path)
    return match is not None and match[1] in ids


def validate_item(key, item, need):
    need(set(item) - {"activity"} == ITEM_FIELDS, "PUBLIC_VIDEO_FIELDS")
    n = item["number"]
    need(type(n) is int and 1 <= n <= 99999 and key == item["id"] == f"bgzona-v-{n:05d}"
         and item["page_url"] == f"/videa/v-{n:05d}/"
         and item["state"] in ("published", "archived") and item["slideshow"] is False
         and item["revisions"] == [] and type(item["desired_revision"]) is int
         and item["desired_revision"] >= 1, "PUBLIC_VIDEO_IDENTITY")
    need(isinstance(item["title"], str) and bool(item["title"])
         and item["title"] == plain(item["title"], 240)
         and isinstance(item["description"], str)
         and item["description"] == plain(item["description"], 8192), "PUBLIC_VIDEO_TEXT")
    links = item["links"]
    need(type(links) is dict and bool(links) and links.keys() <= set(PROVIDERS), "PUBLIC_VIDEO_LINKS")
    for provider, link in links.items():
        need(public_link(link) == (provider, link), "PUBLIC_VIDEO_LINKS")
    og = item["og"]
    need(type(og) is dict and set(og) - {"fallback"} == {"sha256", "ext", "blob", "public_path"}
         and type(og.get("fallback", False)) is bool
         and og["ext"] in (".jpg", ".png") and re.fullmatch("[a-f0-9]{64}", og["sha256"])
         and og["public_path"] == og_path(key, og)
         and og["blob"] == "objects/" + og["sha256"] + og["ext"], "PUBLIC_VIDEO_OG")


def catalog_row(item):
    result = {k: item[k] for k in ("id", "collection", "page_url", "state", "title",
                                  "description", "links", "slideshow")}
    result.update(revision=item["desired_revision"], og=item["og"]["public_path"])
    if "activity" in item:
        result["activity"] = item["activity"]
    return result


def build_row(row, item, current, need):
    need(row == catalog_row(item) and item["state"] == "published", "VIDEO_CATALOG_REGISTRY")
    og = item["og"]
    path = og["public_path"][1:]
    need(current.get(path) == og["sha256"], "VIDEO_OG_BINDING")
    is_fallback = og.get("fallback", og["sha256"] == LEGACY_FALLBACK_SHA256)
    result = dict(collection="videa", stem=item["id"], number=item["number"],
                  revision=row["revision"], title=row["title"], links=row["links"],
                  frames=embed_links(row["links"]), og=path,
                  ogPublicPath=DEFAULT_OG_PATH if is_fallback else path,
                  txt=f"txt/{item['id']}.txt", slideshow=False)
    if "activity" in item:
        result["activity"] = item["activity"]
    return result
