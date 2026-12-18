"""A client for a NAVSAT vehicle feed: one GET that answers every vehicle's latest position.

No Gundi code is imported here. The feed URL is the account's credential: its path holds the account name,
a key and a client number (cdip-integrations/navsat/plan.md, section 0). So nothing raised from here carries
it. Every httpx error is re-raised as one of this module's errors `from None`, with a message that names no
URL: the error, its traceback and the runner's failure event (which reads `request_url` off an httpx error)
then have nothing to quote. These errors carry no `request` or `response` either.
"""
import json
import logging
import math
import zlib
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict, List, NamedTuple, Optional

import httpx
from pydantic.datetime_parse import parse_datetime

# v1's timeouts (requests' connect, read).
DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)
MAX_REDIRECTS = 5
# The most of a feed read, unpacked: past it the fetch fails, so a URL serving gigabytes (or a small body that
# unpacks to that) can't fill the memory of the runner, which every NAVSAT connection shares. A real feed is about
# 400 bytes a vehicle: a 2,000-vehicle fleet's is under 1 MB.
MAX_FEED_BYTES = 20 * 1024 * 1024
# The most one step of unpacking a compressed feed gives: httpx unpacks each network read whole, and a 64 KB read
# can unpack to 64 MB, so the feed is unpacked here, past the cap by at most this.
UNPACK_STEP_BYTES = 64 * 1024

# httpx logs every request's full URL at INFO, and httpcore its host and steps at DEBUG. Set for the whole
# process, Gundi API calls included: a level can't be set per client, and those lines add little the runner's
# own logs don't (plan.md section 3).
for _name in ("httpx", "httpcore"):
    logging.getLogger(_name).setLevel(logging.WARNING)


class NavsatError(Exception):
    """A NAVSAT feed failure. The message never contains the feed URL."""

    status_code: Optional[int] = None


class NavsatConnectionError(NavsatError):
    """The feed couldn't be reached or didn't answer in time; or httpx can't send to the URL at all."""

    UNREACHABLE, TIMED_OUT, FAILED, INVALID_URL = "unreachable", "timed_out", "failed", "invalid_url"

    def __init__(self, message: str, reason: str):
        super().__init__(message)
        self.reason = reason


class NavsatHTTPError(NavsatError):
    def __init__(self, message: str, status_code: int):
        super().__init__(message)
        self.status_code = status_code


class NavsatRefusedError(NavsatHTTPError):
    """401, 403 or 404: the feed URL is wrong, expired or revoked."""


class NavsatRateLimitedError(NavsatHTTPError):
    """429."""


class NavsatServerError(NavsatHTTPError):
    """5xx."""


class NavsatRequestRejectedError(NavsatHTTPError):
    """Any other answer that isn't a success."""


class NavsatBadResponseError(NavsatError):
    """A success whose body isn't a JSON list."""


class Vehicle(NamedTuple):
    unit_id: str
    plate: Optional[str]
    recorded_at: datetime  # timezone-aware, UTC
    latitude: float
    longitude: float
    additional: Dict[str, Any]


class Unreadable(NamedTuple):
    reason: str
    unit_id: Optional[str]


# Why a feed entry couldn't be read.
NOT_AN_OBJECT, NO_UNIT_ID, BAD_TIME, BAD_POSITION, UNPARSEABLE = (
    "not_an_object", "no_unit_id", "bad_time", "bad_position", "unparseable")


class Feed(NamedTuple):
    vehicles: List[Vehicle]
    unreadable: List[Unreadable]

    @property
    def entries(self) -> int:
        return len(self.vehicles) + len(self.unreadable)


async def fetch_feed(feed_url: str, *, http: Optional[httpx.AsyncClient] = None,
                     timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                     check_redirect: Optional[Callable[[str], Awaitable[None]]] = None) -> Feed:
    """GET the feed and read each vehicle on its own: an entry that can't be read is reported, not fatal.

    `check_redirect`, if given, is awaited with each redirect's target before it's requested; whatever it raises
    ends the fetch. No retries here: they're the caller's.
    """
    if http is None:
        async with httpx.AsyncClient(timeout=timeout) as own:
            return await fetch_feed(feed_url, http=own, timeout=timeout, check_redirect=check_redirect)
    body = await _get(http, feed_url, timeout, check_redirect)
    if not isinstance(body, list):
        raise NavsatBadResponseError(
            f"NAVSAT sent a response v2 couldn't read: expected a list of vehicles, got a JSON "
            f"{type(body).__name__}")
    vehicles, unreadable = [], []
    for entry in body:
        try:
            parsed = parse_vehicle(entry)
        except (ValueError, TypeError, OverflowError, RecursionError):
            # Not expected (parse_vehicle reads each field leniently): a guard, so one entry never fails the fetch.
            parsed = Unreadable(UNPARSEABLE, None)
        (unreadable if isinstance(parsed, Unreadable) else vehicles).append(parsed)
    return Feed(vehicles, unreadable)


async def _get(http: httpx.AsyncClient, feed_url: str, timeout: httpx.Timeout,
               check_redirect: Optional[Callable[[str], Awaitable[None]]]):
    # Each except re-raises `from None`, and its message is built here, never from the httpx error's text,
    # which quotes the URL.
    try:
        response = await http.send(
            http.build_request("GET", feed_url, timeout=timeout, headers={
                # Only what _read_capped unpacks: httpx would add br and zstd were their packages installed.
                "accept": "application/json", "accept-encoding": "gzip, deflate"}),
            stream=True, follow_redirects=False)
        try:
            # v1 (requests) followed redirects. Here only to https, checked before each hop is sent, as the URL is
            # the credential and is only ever sent encrypted.
            for _ in range(MAX_REDIRECTS):
                if response.next_request is None:
                    break
                if response.next_request.url.scheme != "https":
                    raise NavsatBadResponseError(
                        "NAVSAT redirected the feed to an address that isn't https; it wasn't followed")
                if check_redirect is not None:
                    await check_redirect(str(response.next_request.url))
                next_request = response.next_request
                await response.aclose()
                response = await http.send(next_request, stream=True, follow_redirects=False)
            else:
                if response.next_request is not None:
                    raise NavsatBadResponseError("NAVSAT sent a response v2 couldn't read: too many redirects")
            _check_status(response.status_code)
            body = await _read_capped(response)
        finally:
            await response.aclose()
    except (httpx.ConnectError, httpx.ConnectTimeout):
        raise NavsatConnectionError("NAVSAT couldn't be reached", NavsatConnectionError.UNREACHABLE) from None
    except httpx.TimeoutException:
        raise NavsatConnectionError("NAVSAT didn't answer in time", NavsatConnectionError.TIMED_OUT) from None
    except (httpx.UnsupportedProtocol, httpx.InvalidURL):
        raise NavsatConnectionError("The feed URL can't be used: it isn't a valid web address",
                                    NavsatConnectionError.INVALID_URL) from None
    except (httpx.HTTPError, httpx.StreamError) as e:
        raise NavsatConnectionError(f"The connection to NAVSAT failed ({type(e).__name__})",
                                    NavsatConnectionError.FAILED) from None
    # The body read whole, with only the header that says how to read it as text.
    content_type = response.headers.get("content-type")
    response = httpx.Response(200, headers={"content-type": content_type} if content_type else None, content=body)
    try:
        try:
            return response.json(parse_int=_bounded_int)
        except UnicodeDecodeError:
            # httpx's json() reads the bytes as UTF-8 (or UTF-16/32) whatever the header says. A feed that isn't is
            # read as text in the charset it declares, as v1's requests did; with none declared, as UTF-8 with each
            # byte that isn't replaced, so it spoils only its own character.
            return json.loads(response.text, parse_int=_bounded_int)
    # json.JSONDecodeError, or a body nested too deep to read
    except (ValueError, RecursionError):
        raise NavsatBadResponseError("NAVSAT sent a response v2 couldn't read: it isn't JSON") from None


def _check_status(status: int):
    if status in (401, 403, 404):
        raise NavsatRefusedError(f"NAVSAT refused the feed URL (HTTP {status})", status)
    if status == 429:
        raise NavsatRateLimitedError("NAVSAT is limiting requests (HTTP 429)", status)
    if status >= 500:
        raise NavsatServerError(f"NAVSAT answered with a server error (HTTP {status})", status)
    if not 200 <= status < 300:
        raise NavsatRequestRejectedError(f"NAVSAT didn't accept the request (HTTP {status})", status)


async def _read_capped(response: httpx.Response) -> bytes:
    """The body, unpacked, or NavsatBadResponseError once it's past MAX_FEED_BYTES: a declared size over it is
    refused before reading, and the read stops at the first step past it, holding at most UNPACK_STEP_BYTES more."""
    too_large = NavsatBadResponseError(
        f"NAVSAT sent a response v2 couldn't read: it's too large (over {MAX_FEED_BYTES // (1024 * 1024)} MB)")
    declared = response.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > MAX_FEED_BYTES:
        raise too_large
    # Unpacked as httpx would: each encoding it reads, the last applied first; one it doesn't is ignored.
    encodings = [value.strip().lower() for value in response.headers.get("content-encoding", "").split(",")]
    unpackers = [_Unpacker(encoding) for encoding in reversed(encodings) if encoding in ("gzip", "deflate")]
    body = bytearray()

    def add(pieces):
        for piece in pieces:
            body.extend(piece)
            if len(body) > MAX_FEED_BYTES:
                raise too_large

    read = 0
    try:
        async for chunk in response.aiter_raw():
            # The bytes read are capped too: some unpack to nothing (a gzip header's file name has no length limit).
            read += len(chunk)
            if read > MAX_FEED_BYTES:
                raise too_large
            pieces = [chunk]
            for unpacker in unpackers:
                pieces = unpacker.unpack(pieces)
            add(pieces)
            if unpackers and unpackers[0].ended:
                break  # what follows the end of the compressed feed isn't read; httpx ignores it too
        if any(unpacker.started and not unpacker.ended for unpacker in unpackers):
            # Cut short, by a proxy whose upstream died, say: a broken connection, retried, not a bad body.
            raise zlib.error("the compressed feed ended early")
    except zlib.error as e:
        raise httpx.DecodingError(str(e)) from None  # as httpx raises it
    return bytes(body)


class _Unpacker:
    """One gzip or deflate layer, unpacked UNPACK_STEP_BYTES at a time. Deflate is read with its zlib header, or
    without when the first data doesn't have one, as httpx does."""

    def __init__(self, encoding: str):
        self.encoding = encoding
        self.started = False
        self.unpack_object = zlib.decompressobj(zlib.MAX_WBITS | 16 if encoding == "gzip" else zlib.MAX_WBITS)

    @property
    def ended(self) -> bool:
        return self.unpack_object.eof

    def unpack(self, pieces):
        for piece in pieces:
            if self.ended:
                # Past the end, zlib would keep it, uncounted: dropped, as httpx ignores it.
                continue
            if not self.started and piece and self.encoding == "deflate":
                self.started = True
                try:
                    yield self.unpack_object.decompress(piece, UNPACK_STEP_BYTES)
                except zlib.error:
                    self.unpack_object = zlib.decompressobj(-zlib.MAX_WBITS)
                    yield self.unpack_object.decompress(piece, UNPACK_STEP_BYTES)
            else:
                self.started = self.started or bool(piece)
                yield self.unpack_object.decompress(piece, UNPACK_STEP_BYTES)
            # What a step left: all of it is unpacked here, so nothing is left for a flush at the end.
            while self.unpack_object.unconsumed_tail:
                yield self.unpack_object.decompress(self.unpack_object.unconsumed_tail, UNPACK_STEP_BYTES)


def _bounded_int(text: str) -> Optional[int]:
    """A JSON integer, or None if it's longer than Python will convert (4300 digits): read as a missing value, so it
    spoils only its own field and entry, not the whole body."""
    return int(text) if len(text.lstrip("-")) <= 4300 else None


# Reading one vehicle

# Sent in `additional` as text, as v1 did. v1 also sent `odometer` (below), and left out deviceName (the plate
# again), crDateTime (Costa Rica time) and serverDateTime.
TEXT_FIELDS = ("marca", "modelo", "year", "unitId", "eventId", "lugar")


def parse_vehicle(entry: Any):
    """A feed entry as a Vehicle, or Unreadable with the reason.

    Unlike v1, a field v1 required but that isn't needed to place the vehicle (plateNumber, lugar, odometer)
    may be missing or null: the vehicle is sent without it.
    """
    if not isinstance(entry, dict):
        return Unreadable(NOT_AN_OBJECT, None)
    unit_id = _text(entry.get("unitId"))
    if unit_id is None:
        # Not identified by the plate instead: it can change, which would make a new subject.
        return Unreadable(NO_UNIT_ID, None)
    recorded_at = parse_time(entry.get("gpsDateTime"))
    if recorded_at is None:
        return Unreadable(BAD_TIME, unit_id)
    latitude, longitude = _number(entry.get("latitude")), _number(entry.get("longitude"))
    if latitude is None or longitude is None:
        return Unreadable(BAD_POSITION, unit_id)
    additional = {key: _text(entry.get(key)) for key in TEXT_FIELDS}
    additional["unitId"] = unit_id
    odometer = _odometer(entry.get("odometer"))
    if odometer is not None:
        additional["odometer"] = odometer
    return Vehicle(
        unit_id=unit_id,
        plate=_text(entry.get("plateNumber")),
        recorded_at=recorded_at,
        latitude=latitude,
        longitude=longitude,
        additional={key: value for key, value in additional.items() if value is not None},
    )


def parse_time(value: Any) -> Optional[datetime]:
    """A time as v1 read gpsDateTime: with pydantic's datetime parser (ISO times, an offset with or without a colon,
    epoch numbers), in UTC when it has no offset. None if it isn't one."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return None
        if value[-1] == "z":
            value = value[:-1] + "Z"  # pydantic's parser takes only an uppercase Z
    try:
        parsed = parse_datetime(value)  # "0000-00-00 00:00:00" (no fix) is refused here
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):  # OverflowError: year 1 with a positive offset, say
        return None


def _text(value: Any) -> Optional[str]:
    """A value as stripped text; None when it's missing, blank or not a scalar."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None  # NaN and Infinity, which JSON parsers accept: not a unit's id or a model
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    text = str(value).strip()
    return text or None


def _number(value: Any) -> Optional[float]:
    """A finite number, from a number or from text (NAVSAT sends coordinates as text)."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value.strip() if isinstance(value, str) else value)
    except (TypeError, ValueError, OverflowError):  # OverflowError: an integer too large for a float
        return None
    return number if math.isfinite(number) else None


def _odometer(value: Any):
    """A whole number as an int, as v1 sent it; with decimals as a float (v1 failed the run); other text as is."""
    number = _number(value)
    if number is None:
        return _text(value) if isinstance(value, str) else None
    return int(number) if number.is_integer() else number
