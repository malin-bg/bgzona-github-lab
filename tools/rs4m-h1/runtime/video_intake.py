"""Prepare video links and local OG bytes inside the existing source transaction."""
from html.parser import HTMLParser
from http.client import HTTPException
from io import BytesIO
from pathlib import PurePosixPath
import time
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from PIL import Image, ImageDraw, ImageOps

from importer import Reject, digest, text
from video_contract import LEGACY_FALLBACK_SHA256, PROVIDERS, og_path, parse_links, plain

HTML_LIMIT = 1024 * 1024
IMAGE_LIMIT = 5 * 1024 * 1024
PIXEL_LIMIT = 12_000_000
IMAGE_HOSTS = {
    "odysee": {"thumbnails.odycdn.com", "thumbs.odycdn.com", "cdn.thumbs.odycdn.com"},
    "dtube": {"nas1.d.tube"},
}
OG_PLACEHOLDERS = {"odysee": {"odysee"}, "dtube": {"dtube", "d.tube"}}


def read_links(raw):
    try:
        return parse_links(raw)
    except ValueError as exc:
        raise Reject(str(exc)) from None


def split_text(raw):
    value = text(raw)
    first, separator, rest = value.partition("\n")
    label, colon, title = first.partition(":")
    if colon and label.strip().casefold() in ("заглавие", "title"):
        title = plain(title, 240)
        if not title:
            raise Reject("VIDEO_TITLE_EMPTY")
        return {"title": title, **({"description": plain(rest, 8192)} if separator else {})}
    return {"description": plain(value, 8192)}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def download(url, hosts, types, size_limit):
    try:
        parts = urlsplit(url)
        if (parts.scheme != "https" or parts.netloc.lower() not in hosts
                or len(url) > 2048 or parts.fragment or any(ord(c) < 33 for c in url)):
            return None
        opener = build_opener(ProxyHandler({}), NoRedirect())
        request = Request(url, headers={"User-Agent": "BGZONA Preview", "Accept-Encoding": "identity"})
        deadline = time.monotonic() + 3
        with opener.open(request, timeout=2) as response:
            if (response.status != 200 or response.headers.get_content_type() not in types
                    or response.headers.get("Content-Encoding", "identity").lower() != "identity"
                    or int(response.headers.get("Content-Length", "0")) > size_limit):
                return None
            raw = bytearray()
            while time.monotonic() < deadline:
                part = response.read1(min(65536, size_limit + 1 - len(raw)))
                if not part:
                    return bytes(raw)
                raw.extend(part)
                if len(raw) > size_limit:
                    break
    except (OSError, HTTPException, ValueError):
        return None
    return None


class OpenGraph(HTMLParser):
    def __init__(self):
        super().__init__()
        self.fields = {}

    def handle_starttag(self, tag, attrs):
        if tag != "meta":
            return
        attrs = dict(attrs)
        key = attrs.get("property")
        if key in {"og:title", "og:description", "og:image"} and attrs.get("content"):
            self.fields.setdefault(key, attrs["content"])


def platform_image(raw):
    if not raw:
        return None
    try:
        with Image.open(BytesIO(raw), formats=("JPEG", "PNG", "WEBP")) as img:
            if img.width * img.height > PIXEL_LIMIT or getattr(img, "n_frames", 1) != 1:
                return None
            mode = "RGBA" if "A" in img.getbands() or "transparency" in img.info else "RGB"
            pixels = ImageOps.exif_transpose(img).convert(mode)
            fresh = Image.new(mode, pixels.size)
            fresh.paste(pixels)
            target = BytesIO()
            ext = ".png" if mode == "RGBA" else ".jpg"
            fresh.save(target, format="PNG" if ext == ".png" else "JPEG")
            return target.getvalue(), ext
    except (OSError, ValueError, SyntaxError, Image.DecompressionBombError):
        return None


def preview(links, need_title, need_description, need_image):
    fields, image = {}, None
    for provider in PROVIDERS:
        if provider not in links or not (need_title or need_description or need_image):
            continue
        url = links[provider]
        html = download(url, {urlsplit(url).netloc}, {"text/html"}, HTML_LIMIT)
        if not html:
            continue
        parser = OpenGraph()
        try:
            parser.feed(html.decode("utf-8", "replace"))
            parser.close()
        except (ValueError, AssertionError):
            continue
        title = plain(parser.fields.get("og:title", ""), 240)
        if not title or title.casefold() in OG_PLACEHOLDERS[provider]:
            continue
        if need_title:
            fields["title"] = title
            need_title = False
        if need_description and (description := plain(parser.fields.get("og:description", ""), 8192)):
            fields["description"] = description
            need_description = False
        if need_image and parser.fields.get("og:image"):
            image = platform_image(download(parser.fields["og:image"], IMAGE_HOSTS[provider],
                                            {"image/jpeg", "image/png", "image/webp"}, IMAGE_LIMIT))
            need_image = image is None
    return fields, image


def fallback():
    image = Image.new("RGB", (1280, 720), "#1d2736")
    ImageDraw.Draw(image).polygon(((560, 235), (560, 485), (770, 360)), fill="#e1e9f4")
    out = BytesIO()
    image.save(out, format="JPEG")
    return out.getvalue(), ".jpg"


def apply(row, fields, registry, buffers, evidence, *, clean, previous=None):
    """Update a detached registry, preserving every omitted field during edits."""
    previous = {} if previous is None else previous
    changed = {role: entry for role, entry in fields.items() if previous.get(role) != entry}
    key = row["id"]
    old = registry["items"].get(key)
    if old and old["state"] != "published":
        raise Reject("ARCHIVED_ITEM")
    if old and not changed:
        return key, "UNCHANGED"
    links = old["links"].copy() if old else {}
    if "original" in changed:
        links.update(read_links(changed["original"][1]))
    if not links:
        raise Reject("VIDEO_URL_REQUIRED")
    if any(item["collection"] == "videa" and item["id"] != key
           and set(links.values()).intersection(item["links"].values())
           for item in registry["items"].values()):
        raise Reject("VIDEO_DUPLICATE_URL")

    authored = split_text(changed["txt"][1]) if "txt" in changed else {}
    image = None
    uses_fallback = False
    if "og" in changed:
        path, raw = changed["og"]
        image = raw, PurePosixPath(path).suffix.lower()
    prior = {field: old[field] for field in ("title", "description")} if old else {}
    if old is None:
        platform, external_image = preview(links, "title" not in authored,
                                          "description" not in authored, image is None)
        stem = PurePosixPath(fields["original"][0]).stem
        prior = {"title": plain(stem, 240) or "Видео", "description": ""} | platform
        image = image or external_image
        if image is None:
            uses_fallback = True
            image = fallback()
        number = registry["counters"].get("videa", 0) + 1
        if number > 99999:
            raise Reject("COUNTER_EXHAUSTED")
        key = f"bgzona-v-{number:05d}"
        if key in registry["items"]:
            raise Reject("ID_COLLISION")
        registry["counters"]["videa"] = number
    else:
        number = old["number"]

    og = old["og"] if old else None
    if image:
        raw, meta = clean(*image, "og", evidence)
        og = {"sha256": meta["sha256"], "ext": meta["ext"], "blob": "objects/" + meta["sha256"] + meta["ext"]}
        og["public_path"] = og_path(key, og)
        if uses_fallback or meta["sha256"] == LEGACY_FALLBACK_SHA256:
            og["fallback"] = uses_fallback
        buffers[og["public_path"][1:]] = raw

    values = prior | authored | {"links": links, "og": og}
    if old and all(old[field] == value for field, value in values.items()):
        return key, "ACCEPTED"
    item = dict(old or {}, id=key, collection="videa", number=number, page_url=f"/videa/v-{number:05d}/",
                state="published", slideshow=False, revisions=[],
                desired_revision=old["desired_revision"] + 1 if old else 1)
    item.update(values)
    registry["items"][key] = item
    return key, "ACCEPTED"
