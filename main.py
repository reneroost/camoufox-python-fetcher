"""
camoufox sidecar — FastAPI service for patched-Firefox browser fetching.

VERSION: 2.0.0

WHY THIS EXISTS
---------------
camoufox is a patched Firefox build designed for web scraping evasion. It is
news-scraper's Firefox engine beside the nodriver (Chrome over CDP) sidecar:

  - Gecko rendering engine: WebGL renderer, canvas fingerprint, and font metrics
    differ structurally from Chrome's Blink stack, bypassing Chrome-targeted
    detection heuristics.
  - Playwright drives it over Firefox's Juggler protocol, which does not share
    Chrome's Runtime.enable CDP telltale.
  - Fingerprints are applied inside the binary, not by patched JS getters, and
    window.webdriver is patched out at the binary level.

VERSIONS
--------
pythonlib camoufox 0.5.8 + Playwright 1.62, browser v156.0.1-beta.36 (Firefox
156). The browser is a separate ~1.2 GB download. Install it pinned, so a new
stable release cannot change the browser under a running deployment:

  .venv/bin/python -m camoufox set official/stable/156.0.1-beta.36
  .venv/bin/python -m camoufox fetch

The Firefox 135 build this sidecar ran before was blocked almost everywhere:
on 2026-10-11, 6 of 35 single-attempt fetches of hard news sources passed,
against 25 of 35 on this version with the challenge wait below.

AS CURL_CFFI'S FALLBACK
-----------------------
This sidecar is news-scraper's fallback for curl_cffi. On 2026-10-11 every
strategy prod routes to curl_cffi was run through it (news-scraper's bench/, its
own strategies via /trend/test and /content/test, 3 attempts, DataImpulse):
43 of 43 trend lists and 46 of 49 article pages, against 43/43 and 49/49 for
curl_cffi on the same pages. The three misses are DataDome (nytimes.com twice,
wsj.com), which curl_cffi passes. Costs: median 7-8 s a fetch against 2.5 s,
and ~0.9-1.1 MB of proxy traffic against ~77 KB, since a browser loads every
script. news-scraper's runbook for switching to it is its FETCHERS.md, which
also covers the zendriver (Chrome) sidecar, the other fallback.

ARCHITECTURE
------------
- One shared Firefox process, launched at startup, recycled every
  BROWSER_RECYCLE_AFTER_FETCHES fetches and relaunched by the next fetch if it
  dies (see _ensure_browser).
- A non-HTML document (a JSON API) is returned as served, not as the DOM
  Firefox builds around it.
- asyncio.Semaphore(MAX_CONCURRENT_FETCHES) limits concurrency.
- Per request: a new context with its own fingerprint identity (AsyncNewContext)
  → navigate → wait out a Cloudflare interstitial if one appears → dwell or
  selector wait → extract → close. No cookies or storage shared between fetches.
- Java sends the proxy URL, locale, referrer hint and timing. The sidecar owns
  browser lifecycle, identity, route interception, navigation and extraction.

IDENTITY PER CONTEXT
--------------------
Every fetch gets a fresh identity — UA, screen, WebGL, fonts, voices, audio
noise — drawn by camoufox's fingerprint generator, so fetches from many exit
IPs do not all present one device. With a proxy, the context's timezone and
WebRTC IP come from the proxy's actual exit IP (camoufox looks it up through
the proxy at ip-api.com). The exit country is random in production, so the
timezone_id Java sends would contradict the IP; it is used only without a
proxy. Accept-Language is left to Firefox, which derives it from the locale
and keeps it identical to navigator.languages. If the exit lookup fails, the
fetch fails and Java retries it on a fresh exit, rather than sending the
host's timezone from behind a foreign IP.

CAMOUFOX_OS pins the OS of the drawn identities ("windows" | "macos" | "linux");
unset, each context draws its own.

PROXY AND LOOPBACK
------------------
The proxy is also what keeps a page away from this host, where news-scraper and
news-backend listen on loopback without a login. By default Firefox skips the
proxy for loopback addresses, so a publisher's redirect or script reached them,
and the internal answer came back as the page. LOOPBACK_THROUGH_PROXY takes that
exception away. A fetch without a proxy_url has no such protection; news-scraper
always sends one. After a camoufox upgrade, check with news-scraper's
bench/loopback.py.

HEADLESS / HEADED MODE
-----------------------
Configure via CAMOUFOX_HEADLESS:
  CAMOUFOX_HEADLESS=1       → headless (default)
  CAMOUFOX_HEADLESS=virtual → a headed Firefox on a private Xvfb display that
                              camoufox manages (needs Xvfb installed); set
                              CAMOUFOX_VIRTUAL_DISPLAY_SIZE=1920x1080x24, as the
                              default display is 1x1
  CAMOUFOX_HEADLESS=0       → headed on the host display
On 2026-10-11 the virtual display passed the same share of fetches as headless
(15 of 35 each, before the challenge wait), so headless stays the default.

MEMORY
------
Five news pages peaked at 1.08 GB PSS on 2026-12-27. The last long run, 92 fetches
on 2026-10-11, had a median of ~1.3 GB and a peak of 1.57 GB with the browser
recycled every 50 fetches, and climbed past 2.1 GB without; it still had uBlock
Origin, whose process alone could outgrow the unit (see EXCLUDED_ADDONS).
Threads: ~210 median, 264 peak — so the unit's TasksMax must
be well above 100, or Firefox cannot start threads and dies. See
systemd/camoufox-python-fetcher.service for the limits.

ENDPOINTS
---------
  POST /api/v1/fetch            — fetch a URL with region and proxy context
  GET  /api/v1/browser-version  — {"version": "156.0.1-beta.36", "major": "156"}
  GET  /health                  — 200 while Firefox runs, else 503
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import signal
from contextlib import asynccontextmanager, suppress
from enum import Enum
from pathlib import Path
from urllib.parse import unquote, urlparse

import uvicorn
from camoufox import DefaultAddons
from camoufox.async_api import AsyncCamoufox, AsyncNewContext
from camoufox.utils import driver_pid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
log = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────

MAX_CONCURRENT_FETCHES  = 1
DEFAULT_TIMEOUT_SECONDS = 30

# Cloudflare's managed challenge answers the first navigation with HTTP 403 (or
# 503) and an interstitial that a real browser solves on its own, then reloads
# into the page. Returning at that point throws away the one thing a browser has
# over curl_cffi, so the fetch waits for it to clear. Recognised by Cloudflare's
# own `cf-mitigated: challenge` header, else by a marker in the page: the inline
# `window._cf_chl_opt = {...}` of a managed challenge, or the Turnstile script a
# site's own wall loads (phys.org's "Checking your connection"). Not by the
# title ("Security Verification" at first paint, "Just a moment..." once its
# script runs). Only a 403/503 is checked, so a real page that embeds Turnstile
# or loads Cloudflare's background scripts is never mistaken for a wall.
# Bounded well inside the 30 s request budget Java gives this sidecar.
CHALLENGE_STATUSES  = frozenset({403, 503})
CHALLENGE_MARKERS   = ("_cf_chl_opt", "challenges.cloudflare.com/turnstile")
CHALLENGE_WAIT_MS   = 15_000
CHALLENGE_POLL_MS   = 500

# The largest page read, by the size its server declares: what Java accepts (scraper.outbound.max-document-bytes),
# and light-python-fetcher's limit too. Without it a 300 MB page filled the unit's MemoryMax and
# Java fetched it again. Firefox does not report what it has received, so a page that declares no
# size, or unpacks to far more than it declares, still ends at MemoryMax.
MAX_PAGE_BYTES = 16 * 1024 * 1024

# Must match SidecarClient.ERROR_TOO_LARGE in the Java codebase, which does not retry it.
ERROR_TOO_LARGE = "too_large"

# Firefox's memory climbs across fetches even though every context is closed:
# ~4 MB a fetch, from ~1.2 GB to ~1.8 GB over 140 fetches on 2026-10-11, with
# no plateau. Relaunching it every this many fetches keeps the sidecar bounded,
# for ~5 s per relaunch.
BROWSER_RECYCLE_AFTER_FETCHES = 50

# Firefox's own switch for "no exception for loopback" (PROXY AND LOOPBACK).
LOOPBACK_THROUGH_PROXY = {"network.proxy.allow_hijacking_localhost": True}

# camoufox adds uBlock Origin unless told not to, in whatever version is newest at install time. Its
# process grew from 260 MB to over 1.8 GB within ten seconds on some pages, and the kernel then killed
# Firefox. Without it, paired through the proxy (2 rounds of 9 sites, 2026-12-27), as many fetches
# passed, for about the same traffic: _handle_route already blocks what weighs most.
EXCLUDED_ADDONS = [DefaultAddons.UBO]

# Aborting these is safe: no anti-bot sensor is delivered as an image or font.
BLOCKED_RESOURCE_TYPES: frozenset[str] = frozenset({"image", "media", "font"})

# "analytics" intentionally absent — vendor sensor scripts may include it.
AD_AND_TRACKING_KEYWORDS: frozenset[str] = frozenset({
    "google-analytics",
    "doubleclick",
    "scorecardresearch",
    "taboola",
    "outbrain",
    "adnxs",
    "facebook.net",
    "adsystem",
})

# Vendor sensor / challenge scripts that must ALWAYS be allowed through.
# Aborting these is itself a detectable signal — the vendor's collector sees
# "client blocked our script" as a high-confidence automation tell.
SENSOR_PASSTHROUGH_PATTERNS: frozenset[str] = frozenset({
    # DataDome
    "datadome.co",
    "geo.captcha-delivery.com",
    "js.datadome.co",
    # Cloudflare managed challenge / Turnstile
    "challenges.cloudflare.com",
    # PerimeterX / HUMAN Security
    "perimeterx.net",
    "humansecurity.com",
    "px.js",
    # Kasada
    "kasada.io",
    # Akamai Bot Manager
    "akstat.io",
    # Imperva / Incapsula
    "incapsula.com",
})

# ── ReferrerHint ──────────────────────────────────────────────────────────────


class ReferrerHint(str, Enum):
    """
    Mirror of the Java ReferrerHint enum.
    Values must stay in sync with ReferrerHint.sidecarValue() in Java.
    """
    GOOGLE_SEARCH = "google_search"
    GOOGLE_NEWS   = "google_news"
    TWITTER       = "twitter"
    DIRECT        = "direct"


_REFERRER_URL: dict[ReferrerHint, str] = {
    ReferrerHint.GOOGLE_SEARCH: "https://www.google.com/",
    ReferrerHint.GOOGLE_NEWS:   "https://news.google.com/",
    ReferrerHint.TWITTER:       "https://t.co/",
    ReferrerHint.DIRECT:        "",
}

# ── DTOs ──────────────────────────────────────────────────────────────────────


class CamouFoxFetchRequest(BaseModel):
    """
    Wire-format request: news-scraper's NativeBrowserFetchRequest, sent by
    BrowserSidecarFetcher.

    Java sends only region and navigation context. camoufox draws UA, screen,
    OS, canvas/WebGL and fonts per context — those fields are absent by design.

    timezone_id is used only when there is no proxy_url (see IDENTITY PER
    CONTEXT); accept_language is accepted and ignored, as Firefox derives the
    header from locale_tag.
    """
    url:                 str
    proxy_url:           str | None = Field(default=None)
    locale_tag:          str        = Field(default="en-US")
    timezone_id:         str        = Field(default="America/New_York")
    accept_language:     str        = Field(default="en-US,en;q=0.9")
    referrer_hint:       str        = Field(default="direct")
    default_wait_millis: int        = Field(default=1500, ge=0)
    timeout_seconds:     int        = Field(default=DEFAULT_TIMEOUT_SECONDS, ge=1, le=120)
    wait_for_selector:   str | None = Field(default=None)


class CamouFoxFetchResponse(BaseModel):
    html:        str | None = None
    final_url:   str | None = None
    # The site's status; 0 when no answer of it arrived, and then error says why.
    status_code: int
    error:       str | None = None

# ── Application state ─────────────────────────────────────────────────────────

# Holds the live browser instance across requests.
# AsyncCamoufox context manager ownership lives in lifespan(); do not close
# the browser outside of the lifespan teardown.
_state: dict[str, object]            = {}
_fetch_semaphore: asyncio.Semaphore | None = None

# ── Lifespan ──────────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manages the singleton Firefox process for the lifetime of the sidecar."""
    global _fetch_semaphore
    _fetch_semaphore = asyncio.Semaphore(MAX_CONCURRENT_FETCHES)

    # ── OS fingerprint ────────────────────────────────────────────────────────
    #
    # camoufox selects OS fingerprint at LAUNCH time. The OS choice governs UA,
    # font set, screen resolution, and several navigator.* properties as an
    # internally consistent bundle. Changing it per-request is not possible
    # without relaunching the browser.
    #
    # CAMOUFOX_OS options: "windows" | "macos" | "linux" | "" (random each start)
    # Default: not set → camoufox picks randomly on each process start.
    # Production recommendation: CAMOUFOX_OS=windows (highest market share).
    raw_os = os.environ.get("CAMOUFOX_OS", "").strip()
    os_arg: str | None = raw_os if raw_os in {"windows", "macos", "linux"} else None
    if os_arg:
        log.info("camoufox OS fingerprint pinned to: %s", os_arg)
    else:
        log.info("CAMOUFOX_OS not set — camoufox will pick OS fingerprint randomly.")

    # ── Headless mode ─────────────────────────────────────────────────────────
    #
    # CAMOUFOX_HEADLESS=1        → headless=True   (default)
    # CAMOUFOX_HEADLESS=virtual  → headless="virtual" (camoufox-managed Xvfb)
    # CAMOUFOX_HEADLESS=0        → headless=False  (requires host Xvfb)
    raw_headless = os.environ.get("CAMOUFOX_HEADLESS", "1").strip()
    if raw_headless == "0":
        headless: bool | str = False
    elif raw_headless == "virtual":
        headless = "virtual"
    else:
        headless = True

    # ── Launch kwargs ─────────────────────────────────────────────────────────
    launch_kwargs: dict = {"headless": headless, "exclude_addons": EXCLUDED_ADDONS}
    if os_arg:
        launch_kwargs["os"] = os_arg

    # --no-sandbox is required when the process runs as root (uid 0).
    # Running as root in production should be avoided; the service file should
    # specify a non-root user. Kept as a guard for container environments.
    if os.getuid() == 0:
        launch_kwargs["args"] = ["--no-sandbox"]
        log.warning(
            "Running as root — passing --no-sandbox to Firefox. "
            "This is a mild automation signal. Prefer a non-root user "
            "in the service file."
        )

    _state["launch_kwargs"] = launch_kwargs
    _state["os"] = os_arg
    await _launch_browser()
    try:
        yield
    finally:
        await _close_browser()
        log.info("camoufox sidecar shutdown complete.")
        _state.clear()


async def _launch_browser() -> None:
    # A copy per launch: camoufox adds the preferences of the identity it draws to the dict it is
    # given, and a relaunch would keep the previous identity's.
    launcher = AsyncCamoufox(**_state["launch_kwargs"], firefox_user_prefs=dict(LOOPBACK_THROUGH_PROXY))
    browser  = await launcher.__aenter__()
    _state["launcher"] = launcher
    _state["browser"]  = browser
    _state["fetches"]  = 0
    log.info(
        "camoufox / Firefox launched. Version: %s | headless=%s | os=%s",
        getattr(browser, "version", "unknown"),
        _state["launch_kwargs"]["headless"],
        _state["os"] or "random",
    )


async def _close_browser() -> None:
    """
    Kills Firefox, so that whatever still waits for it fails, and clears up after it.
    Asking it to close would wait for ever on a Firefox that is stuck, and there is
    nothing to save: every fetch has its own context, thrown away at its end.
    """
    launcher = _state.pop("launcher", None)
    browser  = _state.pop("browser", None)
    if launcher is None:
        return
    driver = driver_pid(browser)  # Playwright's Node process; Firefox is its child, with a process group of its own
    for children in Path(f"/proc/{driver}/task").glob("*/children"):
        for pid in children.read_text().split():
            with suppress(ProcessLookupError):
                os.killpg(int(pid), signal.SIGKILL)
    try:
        await launcher.__aexit__(None, None, None)
    except Exception as exc:
        log.warning("Error while closing the browser: %s", _first_line(exc))


async def _ensure_browser():
    """
    The live browser, relaunched first if the previous one has gone.

    Firefox can die under the sidecar (a crash, or the unit's MemoryMax killing
    it) while this process stays up. Without this, every later fetch answered
    503 and so did /health until someone restarted the service by hand.
    Called under the fetch semaphore, so a relaunch never races a fetch.
    """
    browser = _state.get("browser")
    if browser is not None and browser.is_connected():
        if _state["fetches"] < BROWSER_RECYCLE_AFTER_FETCHES:
            _state["fetches"] += 1
            return browser
        log.info("Recycling the browser after %d fetches.", _state["fetches"])
    else:
        log.error("Browser is not connected — relaunching it.")
    await _close_browser()
    await _launch_browser()
    _state["fetches"] = 1
    return _state["browser"]


app = FastAPI(title="camoufox-sidecar", version="2.0.0", lifespan=lifespan)

# ── Route interception ────────────────────────────────────────────────────────


async def _handle_route(route) -> None:
    """
    Per-request resource filter.

    Priority order:
      1. Sensor / challenge domains ALWAYS pass through.
         Aborting them is a high-confidence automation tell.
      2. Heavy resource types (image, media, font) are aborted — bandwidth
         and page-load time reduced; no anti-bot sensor uses these types.
      3. Known ad/tracking network hostnames trigger abort.
      4. Everything else continues unmodified.
    """
    request_url   = route.request.url.lower()
    resource_type = route.request.resource_type

    for pattern in SENSOR_PASSTHROUGH_PATTERNS:
        if pattern in request_url:
            await route.continue_()
            return

    if resource_type in BLOCKED_RESOURCE_TYPES:
        await route.abort()
        return

    for keyword in AD_AND_TRACKING_KEYWORDS:
        if keyword in request_url:
            await route.abort()
            return

    await route.continue_()

# ── Core fetch logic ──────────────────────────────────────────────────────────


async def _dwell(page, base_wait_ms: int) -> None:
    """
    Scripted dwell with randomised timing and a single natural scroll.

    Jitter budget of ±33%, and the phase split between pre/post scroll is
    randomised independently, so the timing histogram does not cluster into a
    recognisable machine pattern.
    """
    try:
        jitter      = random.randint(0, base_wait_ms // 3)
        total_wait  = base_wait_ms + jitter
        split_ratio = random.uniform(0.45, 0.65)
        pre_scroll  = int(total_wait * split_ratio)
        post_scroll = total_wait - pre_scroll

        await page.wait_for_timeout(pre_scroll)

        scroll_px = random.randint(100, 350)
        await page.evaluate(f"() => window.scrollBy(0, {scroll_px})")

        await page.wait_for_timeout(post_scroll)
    except Exception as exc:
        log.debug("Dwell interrupted — proceeding with content extraction: %s", exc)


async def _is_cloudflare_interstitial(page, response) -> bool:
    if (response.headers.get("cf-mitigated") or "").lower() == "challenge":
        return True
    try:
        content = await page.content()
    except Exception:
        return False
    return any(marker in content for marker in CHALLENGE_MARKERS)


def _remaining_ms(deadline: float) -> int:
    return int((deadline - asyncio.get_running_loop().time()) * 1000)


async def _await_challenge(page, url: str, first_status: int,
                           last_document: dict[str, object], deadline: float) -> int:
    """
    Waits for a Cloudflare interstitial to clear and returns the status of the
    page it cleared into: the challenge script reloads the main frame, and the
    response listener records that document's status. If it never clears, returns
    the original status, so Java treats the fetch as blocked and retries it on a
    fresh exit. Never waits past the request's deadline.
    """
    budget_ms = min(CHALLENGE_WAIT_MS, _remaining_ms(deadline) - 1_000)
    log.info("Cloudflare interstitial on %s — waiting up to %d ms for it to clear", url, max(budget_ms, 0))
    for _ in range(max(budget_ms, 0) // CHALLENGE_POLL_MS):
        await page.wait_for_timeout(CHALLENGE_POLL_MS)
        latest = last_document.get("response")
        status = latest.status if latest is not None else first_status
        if status < 400:
            try:
                await page.wait_for_load_state(
                    "domcontentloaded", timeout=max(_remaining_ms(deadline), 1_000))
            except Exception:
                pass
            log.info("Cloudflare interstitial cleared for %s  status=%d", url, status)
            return status
    log.info("Cloudflare interstitial did not clear for %s", url)
    return first_status


def _resolve_referrer_hint(raw: str) -> ReferrerHint:
    try:
        return ReferrerHint(raw)
    except ValueError:
        log.warning("Unknown referrer_hint %r — defaulting to DIRECT.", raw)
        return ReferrerHint.DIRECT


def _build_proxy_config(proxy_url: str) -> dict:
    """
    The proxy URL as the dict Playwright expects, with plain credentials. Java
    percent-encodes them, and urlparse does not decode.
    """
    parsed = urlparse(proxy_url)
    config: dict = {
        "server": f"{parsed.scheme}://{parsed.hostname}:{parsed.port}",
    }
    if parsed.username:
        config["username"] = unquote(parsed.username)
    if parsed.password:
        config["password"] = unquote(parsed.password)
    return config


async def _execute_fetch(browser, req: CamouFoxFetchRequest) -> CamouFoxFetchResponse:
    """
    Core per-request fetch logic.

    Each request gets a new context with its own drawn identity, so cookies,
    storage and fingerprint are never shared between fetches. This function
    sets the per-request variables:
      - locale (navigator.language and Accept-Language)
      - proxy (per-session DataImpulse sticky credentials), from whose exit IP
        camoufox derives the timezone and WebRTC IP
      - referrer (per-attempt navigation origin variation)
    """
    # One deadline for the whole fetch. Java reads for timeout_seconds plus five
    # seconds of grace, and a read timeout there counts as the sidecar being
    # down — so the exit lookup, navigation and challenge wait all spend from
    # the same budget rather than each taking its own.
    deadline     = asyncio.get_running_loop().time() + req.timeout_seconds
    hint         = _resolve_referrer_hint(req.referrer_hint)
    referrer_url = _REFERRER_URL[hint]

    context_kwargs: dict = {"locale": req.locale_tag}
    if req.proxy_url:
        context_kwargs["proxy"] = _build_proxy_config(req.proxy_url)
    else:
        context_kwargs["timezone_id"] = req.timezone_id

    context = await AsyncNewContext(browser, os=_state.get("os"), **context_kwargs)
    try:
        page = await context.new_page()
        try:
            await page.route("**/*", _handle_route)

            nav_kwargs: dict = {
                "wait_until": "domcontentloaded",
                "timeout":    max(_remaining_ms(deadline), 1_000),
            }
            # Passing referer to goto() sets the Referer header on the initial
            # navigation request and causes Firefox to derive Sec-Fetch-Site
            # natively and correctly ("cross-site" for any external referrer;
            # "none" for direct). Applied only to the initial navigation, not
            # sub-resource requests.
            if referrer_url:
                nav_kwargs["referer"] = referrer_url

            # The latest main-frame document response: after a solved challenge
            # that is the page Cloudflare reloaded into, not the 403 that goto saw.
            last_document: dict[str, object] = {}
            fetch = asyncio.current_task()

            def _track_document(resp) -> None:
                if resp.frame == page.main_frame and resp.request.is_navigation_request():
                    last_document["response"] = resp
                    declared = resp.headers.get("content-length", "")
                    if declared.isdecimal() and int(declared) > MAX_PAGE_BYTES:
                        fetch.cancel()

            page.on("response", _track_document)

            response = await page.goto(req.url, **nav_kwargs)

            if response is None:
                log.error("Navigation returned None for %s", req.url)
                return CamouFoxFetchResponse(status_code=0, error="the navigation returned no response")

            status_code = response.status
            if status_code in CHALLENGE_STATUSES and await _is_cloudflare_interstitial(page, response):
                status_code = await _await_challenge(
                    page, req.url, status_code, last_document, deadline)
            final_url   = page.url

            log.info("navigation complete  status=%d  url=%s", status_code, req.url)

            # A non-HTML document is returned as served. Firefox renders JSON in
            # its viewer, so page.content() would hand Java the viewer's HTML
            # instead of the payload — which broke every JSON-API trend strategy
            # (NYT, the Guardian editions, Forbes, Wired...) on this sidecar.
            document = last_document.get("response") or response
            content_type = (document.headers.get("content-type") or "").lower()
            if content_type and "html" not in content_type:
                return CamouFoxFetchResponse(
                    html=await document.text(), final_url=final_url, status_code=status_code)

            # Selector wait takes priority over dwell when specified by the
            # extraction strategy (per-site config in Java). Selector wait
            # is more precise for sites whose dynamic content loads into a
            # known element; dwell is the fallback for generic scraping.
            if req.wait_for_selector:
                try:
                    await page.wait_for_selector(
                        req.wait_for_selector, timeout=min(5_000, max(_remaining_ms(deadline), 1_000)))
                except Exception:
                    log.debug(
                        "wait_for_selector '%s' timed out for %s — proceeding with content",
                        req.wait_for_selector,
                        req.url,
                    )
            elif req.default_wait_millis > 0:
                await _dwell(page, req.default_wait_millis)

            content = await page.content()
            if not content or not content.strip():
                log.error("page.content() returned empty DOM for %s", req.url)
                return CamouFoxFetchResponse(html=None, final_url=final_url, status_code=status_code)

            return CamouFoxFetchResponse(html=content, final_url=final_url, status_code=status_code)

        finally:
            await page.close()
    finally:
        await context.close()

# ── Endpoints ─────────────────────────────────────────────────────────────────


def _first_line(exc: BaseException) -> str:
    """The exception's type and first line, for the Java log; a driver's message goes on with its own call log."""
    return f"{type(exc).__name__}: {(str(exc).splitlines() or [''])[0]}"


@app.post("/api/v1/fetch", response_model=CamouFoxFetchResponse)
async def execute_fetch(req: CamouFoxFetchRequest) -> CamouFoxFetchResponse:
    """
    Fetches a URL using a camoufox Firefox context with the given region context.

    The asyncio semaphore limits execution to MAX_CONCURRENT_FETCHES (1), which
    mirrors the Java BrowserSidecarFetcher's Semaphore(1) in beforeFetch /
    afterFetch. A second request blocks here until the slot is free; the Java-side
    read timeout (sidecar timeout + 5 s grace) is the ultimate backstop.

    Execution failures return status_code=0 and the error in the body, so Java's
    retry path handles them; a browser that cannot be relaunched is a 503, which
    Java counts against the sidecar.
    """
    async with _fetch_semaphore:
        try:
            browser = await _ensure_browser()
        except Exception as exc:
            log.exception("Could not relaunch the browser: %s", exc)
            raise HTTPException(status_code=503, detail="Browser not available") from exc
        # The deadline inside bounds most waits, but some calls take none: a page whose script loops
        # never answers content(), and it would keep the only slot. Java gives up at +5 s.
        limit = req.timeout_seconds + 2
        fetch = asyncio.create_task(_execute_fetch(browser, req))
        done, _ = await asyncio.wait({fetch}, timeout=limit)
        if not done:
            log.error("Not done after %d s, killing the browser: %s", limit, req.url)
            fetch.cancel()
            await _close_browser()
            await asyncio.gather(fetch, return_exceptions=True)
            return CamouFoxFetchResponse(status_code=0, error=f"not done after {limit} s")
        if fetch.cancelled():  # by its own size check
            log.warning("Page over %d MB, not read: %s", MAX_PAGE_BYTES >> 20, req.url)
            return CamouFoxFetchResponse(status_code=0, error=ERROR_TOO_LARGE)
        try:
            return fetch.result()
        except Exception as exc:
            log.exception("camoufox fetch failed for %s: %s", req.url, exc)
            return CamouFoxFetchResponse(status_code=0, error=_first_line(exc))


@app.get("/api/v1/browser-version")
async def get_browser_version() -> dict[str, str]:
    """
    Returns the version of the running Firefox binary.

    Called at Java startup by BrowserSidecarValidator to log the Firefox version
    for diagnostics; nothing on the Java side depends on it.
    """
    browser = _state.get("browser")
    if browser is None or not browser.is_connected():
        raise HTTPException(status_code=503, detail="Browser not available")
    version: str = getattr(browser, "version", "unknown")
    major:   str = version.split(".")[0] if "." in version else version
    return {"version": version, "major": major}


@app.get("/health")
async def health() -> dict[str, str]:
    """200 while Firefox runs, 503 while it does not. The next fetch starts it again."""
    browser = _state.get("browser")
    if browser is None or not browser.is_connected():
        raise HTTPException(status_code=503, detail="Browser not available")
    return {"status": "ok"}

# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    host = os.getenv("CAMOUFOX_HOST", "127.0.0.1")
    port = int(os.getenv("CAMOUFOX_PORT", "8085"))
    uvicorn.run(app, host=host, port=port, log_level="info")
