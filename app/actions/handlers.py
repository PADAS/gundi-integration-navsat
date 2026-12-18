"""NAVSAT actions: check the feed URL, and pull every vehicle's latest position into Gundi.

Built to cdip-integrations/navsat/plan.md and navsat_v2_migration.feature (CONNECTORS-849).

The feed URL is the account's credential (its path holds the account name and a key), so no message, log
line or result written here contains it. The client's errors never carry it either.
"""
import asyncio
import functools
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Awaitable, Dict, List, NamedTuple, Optional, Set, Tuple
from urllib.parse import urlsplit

import httpx
import pydantic
import stamina
from gundi_client_v2.errors import AuthenticationError, GundiAPIError
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.state import IntegrationStateManager
from app.services.url_policy import validate_outbound_url
from app.services.utils import find_config_for_action
from . import client
from .client import (
    Feed,
    NavsatBadResponseError,
    NavsatConnectionError,
    NavsatError,
    NavsatRateLimitedError,
    NavsatRefusedError,
    NavsatRequestRejectedError,
    NavsatServerError,
    Vehicle,
)
from .configurations import AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
REPORTED_SOURCE_ID = "__reported__"

# Retries of the feed request, for a connection failure or a server error only (plan.md section 3).
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30
# The retry budget only stops new attempts, and httpx's read timeout is per read: a feed trickling its body could
# keep one attempt going for minutes. A fetch as a whole is cut off here, the last attempt given its read timeout:
# the pull's, and Test Connection's single attempt (whose URL, for a draft, comes from the request).
FETCH_TIMEOUT_SECONDS = RETRY_BUDGET_SECONDS + client.DEFAULT_TIMEOUT.read

OBSERVATIONS_BATCH_SIZE = 200
# Redis requests a run makes at once, reading or saving vehicles' states.
STATE_CONCURRENCY = 20

# The pull runs every 5 minutes: no batch is sent to Gundi later than this into the run, so a run normally
# ends before the next one starts.
RUN_BUDGET_SECONDS = 240
# Nor later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room for the Gundi retry loop
# (its timeout plus its longest wait; app/services/gundi.py), the warnings and the state saves. The
# runner's clock starts before the handler's, while the activity logger publishes the run's start.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + ACTION_START_ALLOWANCE_SECONDS + 30)
# Every send to Gundi is cut off this long (plus ACTION_START_ALLOWANCE_SECONDS) before the runner's limit, so the
# run still has time to finish before the runner cancels it: saving the states of a send accepted just before
# (SAVE_TIMEOUT_SECONDS), the finish (FINISH_TIMEOUT_SECONDS): the refusal saves and two warnings, releasing the
# run lock and the activity logger's completion event. A send
# that started before send-by can otherwise last about 4.5 minutes against a Sensors API that hangs
# (app/services/gundi.py). A send cut off isn't known to be accepted, so its positions are sent again next run.
SAVE_TIMEOUT_SECONDS = 20
# Reading the vehicles' states, before sending: a state not read in time is taken as none (the position is sent,
# and EarthRanger drops a repeat), so a slow Redis can't use up the time for sending.
READ_TIMEOUT_SECONDS = 20
FINISH_TIMEOUT_SECONDS = 60
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock never
# expires and a run never releases a lock a later run has taken.
RUN_LOCK_TTL_MARGIN_SECONDS = 60
# Taking the lock, which the run can't do without: past this (the Redis client has no socket timeout), or if Redis
# fails, the run ends with an error in seconds rather than at the runner's limit. A lock set by a call cut off here
# holds until it expires, and the next runs skip.
RUN_LOCK_TIMEOUT_SECONDS = 20
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all, and the delete is cut
# off here (the Redis client has no socket timeout), so one started in time never lands after the lock expired.
RUN_LOCK_RELEASE_SECONDS = 45
# The activity logger's completion event is published inside the runner's limit too (its first attempt; its
# retries, in the template, can't be bounded from here).
ACTION_COMPLETE_ALLOWANCE_SECONDS = 20
# A cancelled call (a send, a Redis call) is waited for this long to finish unwinding (closing its connection, say)
# before the run moves on. After the hard stop that happens up to three times: the send cut off, the saves after an
# accepted send, and the finish's saves.
UNWIND_SECONDS = 5
END_OF_RUN_SECONDS = (SAVE_TIMEOUT_SECONDS + FINISH_TIMEOUT_SECONDS + RUN_LOCK_RELEASE_SECONDS
                      + ACTION_COMPLETE_ALLOWANCE_SECONDS + 3 * UNWIND_SECONDS)

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is split
# in halves and sent again, so only the observations Gundi refuses are rejected. A position Gundi refuses on
# its own is kept: not saved as sent, so it's tried again next run. Its vehicle is paused only on its own
# history (see _ObservationsPuller._settle_refusals). A chunk left unsplit because the split budget is spent is
# kept too, and the rest of the batch is still sent. Any other Gundi failure (its login included) is the same
# for every vehicle, so it ends the run.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50
# A vehicle whose positions Gundi refuses on their own in this many runs in which it accepted other positions, with
# none of its own accepted since, is paused: its position is skipped. At one run every 5 minutes, a quarter of an
# hour. The count is the vehicle's, not one position's: trackers refresh their time even when parked.
LONE_REFUSAL_RUNS_BEFORE_SKIP = 3
# For this long; then its newest position is tried again (alone): one request an hour while Gundi keeps refusing it.
REFUSED_VEHICLE_PAUSE_SECONDS = 3600
# A vehicle Gundi has refused on its own before is sent alone, after the batches, so it can't make a batch of
# healthy vehicles be split or held; at most this many a run (the oldest positions first).
LONE_SENDS_PER_RUN = 50

# A position dated more than this past now is skipped and its vehicle's saved time not moved, so a clock
# running fast can't stop the vehicle until that date. A saved time further out than this is damaged and
# ignored, for the same reason.
FUTURE_TOLERANCE_MS = 3600 * 1000

# Why a vehicle's position isn't sent, as counted in the run's result.
UNCHANGED, DUPLICATE, ZERO_POSITION, OUT_OF_RANGE, IN_THE_FUTURE, TOO_OLD = (
    "unchanged", "duplicate", "zero_position", "out_of_range", "in_the_future", "too_old")
PAUSED = "paused_after_refusals"  # its vehicle paused after Gundi refused it (reported when it was paused)
# The ones worth a warning: the vehicle can't be placed. (Unchanged and duplicate positions are normal.)
REPORTED_DROPS = (ZERO_POSITION, OUT_OF_RANGE, IN_THE_FUTURE, TOO_OLD)
# A position dated before this is a placeholder or junk, not a fix: "0" or a bare date read as epoch seconds
# (1970), "-inf" (year 1). NAVSAT's sample is from 2022.
OLDEST_POSITION = datetime(2000, 1, 1, tzinfo=timezone.utc)

# The activity log gets at most two warning rows a run, one per kind below, each at most once a day per
# connection. Every drop is still counted in the run's result.
SKIPPED_VEHICLES, REJECTED_BY_GUNDI = "skipped_vehicles", "rejected_by_gundi"
REPORT_EVERY_SECONDS = 24 * 3600
REPORT_STATE_TIMEOUT_SECONDS = 5
REPORT_PUBLISH_TIMEOUT_SECONDS = 10
REPORT_SAMPLE_SIZE = 10

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, what: str, kept: float):
    """Logged once per process for each limit: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand %s; it stops "
                   "halfway through the limit instead.", limit, kept, what)


def _deadlines(started_at: float) -> Tuple[float, float]:
    """When a run stops starting sends to Gundi (what's left is sent next run), and when a send in flight is cut
    off."""
    limit = settings.MAX_ACTION_EXECUTION_TIME
    room = limit - STOP_SENDING_BEFORE_LIMIT_SECONDS
    if room < limit / 2:
        _warn_short_limit(limit, "for sending", STOP_SENDING_BEFORE_LIMIT_SECONDS)
        room = limit / 2
    reserve = ACTION_START_ALLOWANCE_SECONDS + END_OF_RUN_SECONDS
    if reserve > limit / 2:
        _warn_short_limit(limit, "to finish a run", reserve)
        reserve = limit / 2
    hard_stop = started_at + limit - reserve
    return min(started_at + min(RUN_BUDGET_SECONDS, room), hard_stop), hard_stop


# The feed URL

CHECK_FEED_URL = "check the NAVSAT feed URL in the connection's Authentication settings."


def _feed_url(auth_config: AuthenticateConfig) -> str:
    """The feed URL, if httpx can send to it safely. No message here quotes it: it's a secret."""
    url = auth_config.feed_url.get_secret_value()
    try:
        parsed = urlsplit(url)
        scheme, netloc, hostname = parsed.scheme.lower(), parsed.netloc, parsed.hostname
        has_userinfo = bool(parsed.username or parsed.password)
    except ValueError:  # e.g. an unclosed [ in the host
        scheme = netloc = hostname = None
        has_userinfo = False
    # The URL is the credential, so it's only ever sent encrypted.
    if scheme != "https" or not netloc:
        raise IntegrationConfigurationError(
            f"The NAVSAT feed URL must be a full address starting with https://: {CHECK_FEED_URL}")
    if has_userinfo:
        # It would end up wherever the URL does; NAVSAT's feed takes no username or password anyway.
        raise IntegrationConfigurationError(
            f"The NAVSAT feed URL must not contain a username or password: {CHECK_FEED_URL}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(url)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    # Raised outside the except above, so the error doesn't carry httpx's, whose text may quote the URL.
    if not port_ok or not hostname or any(char.isspace() for char in hostname):
        raise IntegrationConfigurationError(f"The NAVSAT feed URL has an invalid host or port: {CHECK_FEED_URL}")
    return url


def _get_feed_url(integration: Integration) -> str:
    """The feed URL from the connection's Authentication settings."""
    stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
    if not stored:
        raise IntegrationConfigurationError(
            "The connection has no NAVSAT feed URL: set it in the connection's Authentication settings.")
    try:
        auth_config = AuthenticateConfig.parse_obj(stored.data)
    except pydantic.ValidationError as e:
        # Name the fields only: the error text can echo the values, the URL included.
        fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
        raise IntegrationConfigurationError(
            f"The connection's Authentication settings are invalid ({', '.join(fields)}): {CHECK_FEED_URL}"
        ) from None
    return _feed_url(auth_config)


def _is_bad_url(error: Exception) -> bool:
    return isinstance(error, NavsatConnectionError) and error.reason == NavsatConnectionError.INVALID_URL


def _without_status(error: NavsatError) -> str:
    """The client's message without its "(HTTP nnn)": the portal's text adds the status code itself."""
    text, suffix = str(error), f" (HTTP {error.status_code})"
    return text[:-len(suffix)] if error.status_code is not None and text.endswith(suffix) else text


def _as_integration_error(error: NavsatError) -> IntegrationError:
    """The template's error type for a client error, so the portal shows the right category."""
    status_code = error.status_code
    message = _without_status(error)
    if _is_bad_url(error):
        return IntegrationConfigurationError(f"The NAVSAT feed URL can't be used: {CHECK_FEED_URL}")
    if isinstance(error, NavsatRefusedError):
        return IntegrationAuthError(
            f"{message}: {CHECK_FEED_URL} NAVSAT can say whether the URL still works.", status_code=status_code)
    if isinstance(error, NavsatRateLimitedError):
        return IntegrationRateLimitError(message, status_code=status_code)
    if isinstance(error, NavsatConnectionError):
        return IntegrationConnectionError(message)
    if isinstance(error, (NavsatServerError, NavsatRequestRejectedError, NavsatBadResponseError)):
        return IntegrationBadResponseError(message, status_code=status_code)
    return IntegrationError(message)


def _url_policy_applies() -> bool:
    """Whether the feed URL is checked against the runner's outbound URL policy, on Test Connection and on the
    pull: when EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES is on in the deployment, for every connection. On Test
    Connection the URL can come from the request, on a saved connection too, as the runner merges the request's
    config_overrides into the saved Authentication settings; the pull's is the saved one, which whoever edits the
    connection sets."""
    return bool(settings.EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES)


async def _check_feed_url(url: str):
    """Apply the runner's outbound URL policy for drafts to a feed URL, or a redirect's target.

    The runner checks only a draft's base_url, but NAVSAT reads the feed URL in the Authentication settings, which
    a Test Connection request can set, on a saved connection as on a draft. Raises ValueError, with text that names
    only the host and resolved address (never the path, which holds the credentials), when refused. A host whose
    lookup fails or times out says nothing about the URL: that raises NavsatConnectionError (unreachable), as
    httpx's own failed lookup does.
    """
    try:
        await validate_outbound_url(url, allowlist=settings.EPHEMERAL_BASE_URL_ALLOWLIST, what="NAVSAT feed URL")
    except ValueError as e:
        # The policy raises ValueError for all its refusals; these two are its failed lookups. A test fails if the
        # template rewords them.
        if str(e).startswith(("Timed out resolving", "Cannot resolve")):
            raise NavsatConnectionError("NAVSAT couldn't be reached", NavsatConnectionError.UNREACHABLE) from None
        raise


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the feed URL by reading the feed, for the portal's connection test."""
    try:
        feed_url = _feed_url(action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    check = _check_feed_url if _url_policy_applies() else None
    try:
        if check is not None:
            await check(feed_url)
        # Each redirect too, before it's sent.
        feed = await _within_fetch_time(client.fetch_feed(feed_url, check_redirect=check))
    except ValueError as e:  # the policy refused the URL or a redirect
        return {"valid_credentials": False, "error": str(e)}
    except NavsatRefusedError as e:
        return {"valid_credentials": False, "error": f"{e}: {CHECK_FEED_URL}"}
    except (NavsatRequestRejectedError, NavsatBadResponseError) as e:
        return {"valid_credentials": False, "error": str(e)}
    except NavsatError as e:
        if _is_bad_url(e):
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        # NAVSAT couldn't say either way (unreachable, rate limited, a server error): report the failure
        # rather than call the URL invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True, "vehicles": feed.entries}


# Pull observations

def _is_retryable(error: Exception) -> bool:
    if _is_bad_url(error):
        return False  # it would fail the same way every time
    return isinstance(error, (NavsatConnectionError, NavsatServerError))


def _retrieve(task: asyncio.Future):
    """Read a finished task's outcome, so a failure isn't logged later as never retrieved."""
    if not task.cancelled():
        task.exception()


async def _unwind(tasks) -> None:
    """Cancel the tasks not done, and wait (at most UNWIND_SECONDS) for them to finish unwinding, so none is
    normally still running after the caller moves on (to releasing the run lock, say). Each task's outcome is
    retrieved: now if it has finished, otherwise when it does. One still unwinding past the wait (or when this run is
    cancelled again meanwhile) is left to finish on its own, and logged."""
    pending = [task for task in tasks if not task.done()]
    for task in pending:
        task.cancel()
    try:
        if pending:
            await asyncio.wait(pending, timeout=UNWIND_SECONDS)
    finally:
        late = 0
        for task in tasks:
            if task.done():
                _retrieve(task)
            else:
                task.add_done_callback(_retrieve)
                late += 1
        if late:
            logger.warning("%s cancelled still unwinding after %s s; left to finish on its own.",
                           _plural(late, "call"), UNWIND_SECONDS)


async def _within_fetch_time(fetch: Awaitable[Feed]) -> Feed:
    try:
        return await asyncio.wait_for(fetch, FETCH_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        # Only the cut-off: the client turns httpx's timeouts into NavsatConnectionError, and the URL policy its DNS
        # timeout into ValueError (NavsatConnectionError on the pull).
        raise NavsatConnectionError("NAVSAT didn't answer in time", NavsatConnectionError.TIMED_OUT) from None


async def _fetch_feed(feed_url: str) -> Feed:
    return await _within_fetch_time(_fetch_feed_with_retries(feed_url))


async def _check_pulled_feed_url(url: str):
    """The outbound URL policy on the pull, for the saved feed URL and each redirect: whoever edits the connection
    sets the URL, as on Test Connection. A host that can't be resolved is NAVSAT unreachable (_check_feed_url),
    retried; any other refusal is the URL's fault, and the next run would be refused the same way."""
    try:
        await _check_feed_url(url)
    except ValueError as e:
        raise IntegrationConfigurationError(f"{e} {CHECK_FEED_URL[:1].upper()}{CHECK_FEED_URL[1:]}") from None


async def _fetch_feed_with_retries(feed_url: str) -> Feed:
    check = _check_pulled_feed_url if _url_policy_applies() else None
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                                   timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
            with attempt:
                if check is not None:
                    await check(feed_url)
                return await client.fetch_feed(feed_url, http=http, check_redirect=check)


def _ms(moment: datetime) -> int:
    return (moment - EPOCH) // timedelta(milliseconds=1)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _drop_reason(vehicle: Vehicle, now_ms: int) -> Optional[str]:
    if vehicle.latitude == 0 and vehicle.longitude == 0:
        return ZERO_POSITION  # no fix; v1 sent it
    if not (-90.0 <= vehicle.latitude <= 90.0 and -180.0 <= vehicle.longitude <= 180.0):
        return OUT_OF_RANGE
    if _ms(vehicle.recorded_at) > now_ms + FUTURE_TOLERANCE_MS:
        return IN_THE_FUTURE
    if vehicle.recorded_at < OLDEST_POSITION:
        return TOO_OLD
    return None


def _observation(vehicle: Vehicle, subject_type: str) -> dict:
    """A vehicle's position as a Gundi observation, laid out as v1 sent it (plan.md section 1)."""
    observation = {"source": vehicle.unit_id}
    if vehicle.plate:
        # Without one, EarthRanger names a new subject after the source.
        observation["source_name"] = vehicle.plate
    observation.update({
        # v1's connector sent none; Gundi v1 filled one in from its device-group settings before routing. v2
        # doesn't, so the connection's setting is sent. EarthRanger applies it to new subjects only.
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": _iso(vehicle.recorded_at),
        "location": {"lat": vehicle.latitude, "lon": vehicle.longitude},
        "additional": dict(vehicle.additional),
    })
    return observation


def _vehicle_state_id(unit_id: str) -> str:
    return f"vehicle:{unit_id}"


def _last_sent_ms(state, now_ms: int) -> Optional[int]:
    """A vehicle's last sent time; None when there's none or it's unusable (older or damaged state may hold
    anything, and a time far in the future would stop the vehicle until then)."""
    value = state.get("last_sent_ms") if isinstance(state, dict) else None
    if not isinstance(value, int) or isinstance(value, bool) or value > now_ms + FUTURE_TOLERANCE_MS:
        return None
    return value


class _Refusal(NamedTuple):
    at_ms: int  # the vehicle's last position Gundi refused
    runs: int  # runs in which Gundi refused its positions on their own while accepting others, since it accepted one
    paused_until_ms: Optional[int]


def _int(value) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _refusal(state, now_ms: int) -> Optional[_Refusal]:
    """A vehicle's refusal history; None if there's none (Gundi accepted its last position sent) or it's damaged.
    A pause further ahead than REFUSED_VEHICLE_PAUSE_SECONDS is damaged too, and ignored: it would stop the vehicle
    until then."""
    refused = state.get("refused") if isinstance(state, dict) else None
    if not isinstance(refused, dict):
        return None
    at_ms, runs, paused_until_ms = (_int(refused.get(key)) for key in ("at", "runs", "paused_until_ms"))
    if at_ms is None or runs is None or runs < 0:
        return None
    if paused_until_ms is not None and paused_until_ms > now_ms + REFUSED_VEHICLE_PAUSE_SECONDS * 1000:
        paused_until_ms = None
    return _Refusal(at_ms, runs, paused_until_ms)


def _without_observations(error: Exception) -> Exception:
    """A failed send's error without the request. The runner puts a failed request's body (the observations: plates
    and positions) and the error text in the portal's Logs tab. Gundi's answer may quote the observations, so it is
    kept to its status; a timeout or connection error keeps its type and message, which name no data. Either way
    the retry verdict is unchanged. (As Bidtrack and Wells Fargo.)"""
    if isinstance(error, GundiAPIError):
        return GundiAPIError(status_code=error.status_code)
    if isinstance(error, httpx.HTTPStatusError):
        return GundiAPIError(status_code=error.response.status_code)
    try:
        return type(error)(str(error))
    except Exception:
        return httpx.TransportError(str(error))


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


def _count(counts: Dict[str, int], key: str, by: int = 1):
    counts[key] = counts.get(key, 0) + by


class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is sent next run."""


class _ObservationsPuller:
    def __init__(self, integration_id: str, config: PullObservationsConfig, send_by: float, hard_stop: float):
        self.integration_id = integration_id
        self.subject_type = config.subject_type
        self.send_by = send_by
        self.hard_stop = hard_stop
        self.redis_slots = asyncio.Semaphore(STATE_CONCURRENCY)
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.now_ms = 0
        self.sent = 0
        self.to_send = 0
        self.skipped: Dict[str, int] = {}
        self.unreadable: Dict[str, int] = {}
        self.skipped_sample: Dict[str, List[str]] = {}  # unit ids, by reason, for the warning
        self.saved: Dict[str, dict] = {}  # each vehicle's saved state, as read this run
        self.unread: Set[str] = set()  # unit ids whose saved state couldn't be read this run
        self.accepted: set = set()  # unit ids Gundi accepted this run
        self.refused: List[Vehicle] = []  # positions Gundi refused on their own this run
        self.refusal: Optional[Exception] = None  # Gundi's last refusal this run
        self.budget_held = False  # a chunk was kept unsplit, the split budget spent
        self.rejected: List[str] = []  # unit ids whose position was skipped for good
        self.held: List[str] = []  # unit ids whose refused position is tried again next run
        # Gundi refused, while accepting nothing this run, something it hadn't refused before: perhaps everything
        self.new_refusal_of_everything = False

    def _skip(self, reason: str, unit_id: Optional[str], counts: Dict[str, int]):
        _count(counts, reason)
        if unit_id is not None and (counts is self.unreadable or reason in REPORTED_DROPS):
            sample = self.skipped_sample.setdefault(reason, [])
            if len(sample) < REPORT_SAMPLE_SIZE:
                sample.append(unit_id)

    async def run(self, feed: Feed) -> dict:
        now_ms = self.now_ms = int(_now() * 1000)
        for entry in feed.unreadable:
            self._skip(entry.reason, entry.unit_id, self.unreadable)
        newest: Dict[str, Vehicle] = {}
        for vehicle in feed.vehicles:
            # Before the duplicates, so an unusable position never wins over a usable one of the same unit.
            reason = _drop_reason(vehicle, now_ms)
            if reason:
                self._skip(reason, vehicle.unit_id, self.skipped)
                continue
            kept = newest.get(vehicle.unit_id)
            if kept is not None:
                # The feed should list a unit once; if not, its newest position is the one that counts.
                _count(self.skipped, DUPLICATE)
                if vehicle.recorded_at <= kept.recorded_at:
                    continue
            newest[vehicle.unit_id] = vehicle
        to_send = await self._changed(list(newest.values()), now_ms)
        try:
            await self._send(sorted(to_send, key=lambda vehicle: vehicle.recorded_at))
        except asyncio.CancelledError:
            # Cancelled by the runner (its limit, or the request going away), which waits for the run to unwind:
            # no finishing. The refusals are counted again next run, and the warnings published when next due.
            raise
        except BaseException:
            # Also when Gundi failed the run: the refusals seen before it are counted, and reported.
            await self._finish()
            raise
        await self._finish()
        if self.new_refusal_of_everything:
            # Gundi refused everything this run, and something it hadn't refused before: more likely its fault than
            # the data's, so the run fails visibly, with Gundi's status. Nothing is counted or skipped.
            raise _without_observations(self.refusal)
        return self._result(feed)

    async def _changed(self, vehicles: List[Vehicle], now_ms: int) -> List[Vehicle]:
        """The vehicles whose position is newer than the last one Gundi accepted for them."""
        def read(vehicle: Vehicle):
            return lambda: state_manager.get_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                   source_id=_vehicle_state_id(vehicle.unit_id))

        states = await self._redis(map(read, vehicles), READ_TIMEOUT_SECONDS)
        failed = [(vehicle.unit_id, state) for vehicle, state in zip(vehicles, states) if isinstance(state, Exception)]
        if failed:
            # Read as no saved time: the position is sent, and EarthRanger drops it if it's a repeat.
            logger.error("Could not read the sent time of %s (integration %s); sending their positions: %s",
                         _plural(len(failed), "vehicle"), self.integration_id,
                         ", ".join(unit_id for unit_id, _ in failed[:20]), exc_info=failed[0][1])
        self.unread.update(unit_id for unit_id, _ in failed)
        changed = []
        for vehicle, state in zip(vehicles, states):
            self.saved[vehicle.unit_id] = state if isinstance(state, dict) else {}
            last = _last_sent_ms(state, now_ms)
            refusal = _refusal(state, now_ms)
            if last is not None and _ms(vehicle.recorded_at) <= last:
                _count(self.skipped, UNCHANGED)
            elif refusal is not None and refusal.paused_until_ms is not None and now_ms < refusal.paused_until_ms:
                _count(self.skipped, PAUSED)
            else:
                changed.append(vehicle)
        return changed

    def _refused_on_its_own_before(self, vehicle: Vehicle) -> bool:
        """Whether Gundi has refused this vehicle's positions on their own while accepting others, since it last
        accepted one. (Not for a vehicle whose state couldn't be read: its history is unknown.)"""
        refusal = _refusal(self.saved.get(vehicle.unit_id), self.now_ms)
        return vehicle.unit_id not in self.unread and refusal is not None and refusal.runs >= 1

    # Sending

    async def _send(self, vehicles: List[Vehicle]):
        """Send in batches; then, alone, up to LONE_SENDS_PER_RUN vehicles Gundi has refused on their own before,
        so they don't use up the split budget and get healthy vehicles held with them. Those past that are left for
        next run."""
        self.to_send = len(vehicles)
        alone = [vehicle for vehicle in vehicles if self._refused_on_its_own_before(vehicle)]
        batched = [vehicle for vehicle in vehicles if not self._refused_on_its_own_before(vehicle)]
        chunks = ([batched[start:start + OBSERVATIONS_BATCH_SIZE]
                   for start in range(0, len(batched), OBSERVATIONS_BATCH_SIZE)]
                  + [[vehicle] for vehicle in alone[:LONE_SENDS_PER_RUN]])
        for batch in chunks:
            held: List[Vehicle] = []
            try:
                await self._post(batch, held)
            except _SendTimeUp:
                # The rest of the batch is tried again next run.
                logger.warning("Out of time for this run; the vehicles not sent yet are sent next run "
                               "(integration %s)", self.integration_id)
                return
            except (GundiAPIError, httpx.HTTPError) as e:
                raise _without_observations(e) from None
            finally:
                self.held.extend(vehicle.unit_id for vehicle in held)

    async def _post(self, chunk: List[Vehicle], held: List[Vehicle]):
        """Send a chunk, halving it while Gundi rejects its data. The observations it refuses one by one go in
        self.refused; a chunk left unsplit because the split budget is spent goes in `held`."""
        # Checked before every request: STOP_SENDING_BEFORE_LIMIT_SECONDS leaves room for one request only.
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await self._send_before_hard_stop(chunk)
        except _SendTimeUp:
            raise
        except Exception as e:
            # Only Gundi refusing the request is about the data. Its login (Keycloak) answers 400 too, for a bad
            # client or grant: that ends the run.
            if isinstance(e, AuthenticationError) or source_status_code(e) not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            self.refusal = e
            if len(chunk) == 1:
                self.refused.append(chunk[0])
                return
            if self.split_requests_left < 2:
                # Its bad observations can't be told from the good ones this run; the other halves still go.
                held.extend(chunk)
                self.budget_held = True
                return
        else:
            self.sent += len(chunk)
            self.accepted.update(vehicle.unit_id for vehicle in chunk)
            await self._save_sent(chunk)
            return
        # Split outside the except block, so an error in a half never carries Gundi's refusal (and its text, which
        # may quote the observations) as its context.
        self.split_requests_left -= 2
        half = len(chunk) // 2
        await self._post(chunk[:half], held)
        await self._post(chunk[half:], held)

    async def _send_before_hard_stop(self, chunk: List[Vehicle]):
        """Send a chunk, cut off at the hard stop (raising _SendTimeUp): not known to be accepted, it's sent again
        next run. Run as a task, so only the hard stop is taken for it: a timeout the send itself raises is the
        send's error, as any other."""
        send = asyncio.ensure_future(send_observations_to_gundi(
            observations=[_observation(vehicle, self.subject_type) for vehicle in chunk],
            integration_id=self.integration_id))
        try:
            done, _ = await asyncio.wait({send}, timeout=max(self.hard_stop - _clock(), 0))
        finally:
            await _unwind([send])  # cut off, or this run cancelled: the send unwinds (within UNWIND_SECONDS)
        if not done:
            raise _SendTimeUp()
        send.result()  # the send's own outcome: returns, or raises its error

    async def _settle_refusals(self):
        """Pause, or keep for next run, each vehicle whose position Gundi refused on its own this run.

        Only the vehicle's own history proves it's at fault. Other vehicles' being accepted in the same run proves
        only that Gundi is up; paused on that evidence alone, a passing problem with one vehicle would lose its
        positions (cdip-integrations/v2-connector-issues.md, issue 1). So a refused position is kept: not saved as
        sent, so it's sent again next run (alone, see _send). The runs in which Gundi refused the vehicle's positions
        while accepting others are counted in its state, across its positions (trackers refresh their time even when
        parked), and it's paused for REFUSED_VEHICLE_PAUSE_SECONDS once the count reaches
        LONE_REFUSAL_RUNS_BEFORE_SKIP. An accepted position clears the count.
        A run in which Gundi accepts nothing counts for none, pauses no vehicle and marks no position as sent; only
        each refused position's time is saved, so it's known if refused again:
        - if Gundi refused a vehicle it hadn't refused before, perhaps it refuses everything: the run fails;
        - if it refused only vehicles it had refused on their own before, or positions it had refused before (a
          parked vehicle's, sent again), nothing new is learnt: they're kept quietly, so one bad vehicle can't fail
          every run (at night, say, when it's the only one with a new position). A vehicle never accepted can:
          until a run in which Gundi accepts others counts its refusal, each new position it reports while nothing
          else is accepted is a new refusal, and fails the run.
        So should Gundi refuse everything while every vehicle is parked, runs stay quiet (with the daily warning)
        until a vehicle moves: its new position is a new refusal, and the run fails.
        """
        # A vehicle whose state couldn't be read has an unknown refusal history: its refusal isn't taken for a new
        # one, and its state isn't written over (which would erase its sent time and restart its count). It's
        # sent again next run.
        unknown = [vehicle for vehicle in self.refused if vehicle.unit_id in self.unread]
        known = [vehicle for vehicle in self.refused if vehicle.unit_id not in self.unread]
        self.held.extend(vehicle.unit_id for vehicle in unknown)
        if not self.accepted and self.refusal is not None:
            self.new_refusal_of_everything = self.budget_held or any(
                not self._refused_before(vehicle) for vehicle in known)
        if not known:
            return
        skip, keep = [], []
        for vehicle in known:
            refusal = _refusal(self.saved.get(vehicle.unit_id), self.now_ms)
            refused = {"at": _ms(vehicle.recorded_at), "runs": (refusal.runs if refusal else 0) + bool(self.accepted)}
            # Paused only on new evidence: a run in which Gundi accepted other positions.
            if self.accepted and refused["runs"] >= LONE_REFUSAL_RUNS_BEFORE_SKIP:
                paused_until_ms = self.now_ms + REFUSED_VEHICLE_PAUSE_SECONDS * 1000
                skip.append((vehicle, {**refused, "paused_until_ms": paused_until_ms}))
            else:
                keep.append((vehicle, refused))
        self.rejected.extend(vehicle.unit_id for vehicle, _ in skip)
        self.held.extend(vehicle.unit_id for vehicle, _ in keep)
        await self._save([(vehicle, {**self._sent_state(vehicle), "refused": refused}) for vehicle, refused in skip]
                         + [(vehicle, {**self._kept_state(vehicle), "refused": refused}) for vehicle, refused in keep])

    def _refused_before(self, vehicle: Vehicle) -> bool:
        """Whether Gundi has refused this vehicle on its own before, or this very position."""
        refusal = _refusal(self.saved.get(vehicle.unit_id), self.now_ms)
        return refusal is not None and (refusal.runs >= 1 or refusal.at_ms == _ms(vehicle.recorded_at))

    async def _finish(self):
        """Settle the refusals, then report, all within FINISH_TIMEOUT_SECONDS: past it, the rest is logged and
        left, so a slow Redis or publisher can't take the run past the runner's limit. Each step is cut off at the
        shared deadline; a step cancelled while saving then waits up to UNWIND_SECONDS for its cancelled Redis calls
        to unwind (counted in END_OF_RUN_SECONDS). Never raises, so an error the run is ending with isn't
        replaced."""
        finish_by = _clock() + FINISH_TIMEOUT_SECONDS
        for step, what in ((self._settle_refusals, "saving refusals"), (self._report, "publishing warnings")):
            left = finish_by - _clock()
            try:
                if left <= 0:
                    raise asyncio.TimeoutError()
                await asyncio.wait_for(step(), left)
            except asyncio.TimeoutError:
                logger.error("Ran out of time %s (integration %s); tried again next run.", what, self.integration_id)
            except Exception:
                logger.exception("Failed %s (integration %s)", what, self.integration_id)

    def _kept_state(self, vehicle: Vehicle) -> dict:
        last = _last_sent_ms(self.saved.get(vehicle.unit_id), self.now_ms)
        return {} if last is None else {"last_sent_ms": last}

    async def _save_sent(self, vehicles: List[Vehicle]):
        """Record each vehicle's position as sent, which clears any refusal count.

        A time ahead of now (a clock running up to FUTURE_TOLERANCE_MS fast) is saved as now, so the vehicle's
        correctly dated positions that follow aren't skipped as unchanged until real time catches up. That
        position is then sent again while the feed still shows it, and EarthRanger drops the repeats.
        """
        await self._save(self._sent_states(vehicles))

    def _sent_states(self, vehicles: List[Vehicle]) -> List[tuple]:
        return [(vehicle, self._sent_state(vehicle)) for vehicle in vehicles]

    def _sent_state(self, vehicle: Vehicle) -> dict:
        return {"last_sent_ms": min(_ms(vehicle.recorded_at), self.now_ms)}

    async def _save(self, states: List[tuple]):
        """Save vehicles' states. A save that fails is logged: the position is sent again next run, and EarthRanger
        drops the repeat (or a refusal goes uncounted once)."""
        if not states:
            return

        def save(vehicle: Vehicle, state: dict):
            return lambda: state_manager.set_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, state,
                                                   source_id=_vehicle_state_id(vehicle.unit_id))

        results = await self._redis((save(vehicle, state) for vehicle, state in states), SAVE_TIMEOUT_SECONDS)
        failed = [vehicle.unit_id for (vehicle, _), result in zip(states, results) if isinstance(result, Exception)]
        if failed:
            logger.error("Could not save the state of %s (integration %s): %s",
                         _plural(len(failed), "vehicle"), self.integration_id, ", ".join(failed[:20]),
                         exc_info=next(result for result in results if isinstance(result, Exception)))

    async def _redis(self, calls, timeout: float) -> list:
        """Make Redis calls (each a function returning the call's coroutine), STATE_CONCURRENCY at a time, for at most
        timeout seconds: each call's result, or its exception (asyncio.TimeoutError for one not done in time, or
        cancelled). A call not done is cancelled and waited for to unwind, also when this run is: a save left
        running could land after a later run's, and undo it. A call is made only once it has a slot, so one never
        made leaves no coroutine behind (Python would log it as never awaited)."""
        async def bounded(call):
            async with self.redis_slots:
                return await call()

        tasks = [asyncio.ensure_future(bounded(call)) for call in calls]
        if not tasks:
            return []
        try:
            done, _ = await asyncio.wait(tasks, timeout=timeout)
        finally:
            await _unwind(tasks)
        return [(task.exception() or task.result()) if task in done and not task.cancelled()
                else asyncio.TimeoutError("not done in time") for task in tasks]

    # Reporting: at most two warnings a run, each at most once a day

    async def _due(self, kind: str) -> bool:
        """Whether this kind of warning wasn't published in the last REPORT_EVERY_SECONDS. Should Redis fail, it
        isn't published (the warning still reaches the service log), so an outage can't add rows every run."""
        try:
            return not await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=f"{REPORTED_SOURCE_ID}:{kind}"),
                REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when the %s warning was last published (integration %s)", kind,
                             self.integration_id)
            return False

    async def _warn_once_a_day(self, kind: str, title: str, **data):
        """Publish a warning, then mark it published for REPORT_EVERY_SECONDS. One that isn't published stays
        unmarked, so the next run publishes it rather than staying silent for a day."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        if not await self._due(kind):
            return
        try:
            await asyncio.wait_for(log_action_activity(
                integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID, title=title,
                level=LogLevel.WARNING, data=data or None), REPORT_PUBLISH_TIMEOUT_SECONDS)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return
        try:
            await asyncio.wait_for(state_manager.set_if_absent(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, ttl_seconds=REPORT_EVERY_SECONDS,
                source_id=f"{REPORTED_SOURCE_ID}:{kind}"), REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            # At worst the warning is published once more next run.
            logger.exception("Could not mark the %s warning as published (integration %s)", kind, self.integration_id)

    async def _report(self):
        skipped = {**self.unreadable, **{reason: self.skipped[reason] for reason in REPORTED_DROPS
                                         if reason in self.skipped}}
        if skipped:
            await self._warn_once_a_day(
                SKIPPED_VEHICLES,
                # Not "the rest were sent": this is reported also when the send failed, and unchanged positions
                # aren't sent at all.
                f"NAVSAT listed {_plural(sum(skipped.values()), 'vehicle')} whose position v2 couldn't use; they "
                "were skipped",
                by_reason=skipped, unit_ids=self.skipped_sample,
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")
        if self.rejected or self.held:
            await self._warn_once_a_day(
                REJECTED_BY_GUNDI,
                f"Gundi refused the positions of {_plural(len(self.rejected) + len(self.held), 'vehicle')}: "
                f"{len(self.held)} to be sent again next run, {len(self.rejected)} paused for "
                f"{REFUSED_VEHICLE_PAUSE_SECONDS // 3600} h after being refused in "
                f"{LONE_REFUSAL_RUNS_BEFORE_SKIP} runs",
                held=self.held[:REPORT_SAMPLE_SIZE], skipped=self.rejected[:REPORT_SAMPLE_SIZE],
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")

    def _result(self, feed: Feed) -> dict:
        return {
            "vehicles_in_feed": feed.entries,
            "observations_sent": self.sent,
            "skipped": dict(sorted(self.skipped.items())),
            "unreadable": dict(sorted(self.unreadable.items())),
            "rejected_by_gundi": len(self.rejected),
            "held_for_next_run": len(self.held),
            # Not sent for want of time this run: still newer than their saved time, so sent next run.
            "left_for_next_run": self.to_send - self.sent - len(self.rejected) - len(self.held),
        }


async def _pull_observations(integration_id: str, feed_url: str, config: PullObservationsConfig,
                             started_at: float) -> dict:
    try:
        feed = await _fetch_feed(feed_url)
    except NavsatError as e:
        # v1 turned a failing feed into an empty list ("no new data"); v2 fails visibly (plan.md section 2).
        raise _as_integration_error(e) from e
    return await _ObservationsPuller(integration_id, config, *_deadlines(started_at)).run(feed)


@action_title("Pull Observations")
@crontab_schedule("*/5 * * * *")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull every NAVSAT vehicle's latest position into Gundi, if it changed since the last one sent."""
    feed_url = _get_feed_url(integration)
    integration_id = str(integration.id)
    # No ephemeral branch: the runner refuses to run a pull action ephemerally (action_runner.py).
    locked_at = _clock()
    try:
        locked = await asyncio.wait_for(state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS), RUN_LOCK_TIMEOUT_SECONDS)
    except Exception as e:
        # Nothing to release: the lock wasn't taken by this run, and may be another's.
        reason = (f"Redis didn't answer in {RUN_LOCK_TIMEOUT_SECONDS} s" if isinstance(e, asyncio.TimeoutError)
                  else f"Redis failed ({type(e).__name__})")
        raise IntegrationError(f"Could not take the pull's run lock: {reason}. Nothing was pulled; the next run "
                               "tries again.") from None
    if not locked:
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"run_skipped": "A previous pull for this integration is still running."}
    try:
        return await _pull_observations(integration_id, feed_url, action_config, locked_at)
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run
            # may hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await asyncio.wait_for(state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                                  source_id=RUN_LOCK_SOURCE_ID),
                                       RUN_LOCK_RELEASE_SECONDS)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
