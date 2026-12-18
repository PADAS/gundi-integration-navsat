"""Tests for the Pull Observations action.

Scenarios follow cdip-integrations/navsat/navsat_v2_migration.feature. A fake NAVSAT feed (below) answers
the way the v1 connector's sample shows, with failures tests can switch on.
"""
import asyncio
import json
import logging
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
import stamina
from gundi_client_v2.errors import AuthenticationError, GundiAPIError
from gundi_core.events import LogLevel

from app import settings
from app.actions import client, handlers
from app.actions.configurations import PullObservationsConfig
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
)

FEED_URL = "https://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos"
SECRETS = ("ACCOUNT0", "K3Y0", "/ws/feed/")
AUTH = {"feed_url": FEED_URL}
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
LUGAR = "0.913 km de Refugio Nacional de Vida Silvestre Osa,Puerto Jiménez,Golfito,Puntarenas"
SAMPLE = {
    "plateNumber": "M761160", "deviceName": "M761160", "year": "2018", "marca": "Suzuki Kingquad 400",
    "modelo": "Desconocido", "unitId": "23603", "eventId": "1", "gpsDateTime": "2022-03-21 22:00:02",
    "crDateTime": "2022-03-21 16:00:02", "serverDateTime": "2022-03-21 23:13:10", "latitude": "8.404284",
    "longitude": "-83.3368", "odometer": "1337", "lugar": LUGAR,
}


def assert_no_secret(text):
    for secret in SECRETS:
        assert secret not in str(text)


def gps(moment: datetime) -> str:
    """A time as NAVSAT writes gpsDateTime: UTC, no offset."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def vehicle(unit_id, at=NOW - timedelta(minutes=2), **fields):
    return {**SAMPLE, "unitId": unit_id, "plateNumber": f"P{unit_id}", "deviceName": f"P{unit_id}",
            "gpsDateTime": gps(at), **fields}


# Fakes

class FakeNavsat:
    def __init__(self):
        self.vehicles = []
        self.answers = []  # responses or exceptions, one per request, before the vehicles are served
        self.requests = 0
        self.now = NOW.timestamp()
        self.clock = 0.0

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests += 1
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return httpx.Response(200, json=self.vehicles)


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}
        self.fail_sets = False

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        if self.fail_sets:
            raise ConnectionError("redis down")
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def expire_reports(self):
        for key in [k for k in self.values if k[2].startswith(handlers.REPORTED_SOURCE_ID)]:
            del self.values[key]

    def vehicle(self, integration, unit_id):
        return self.values.get((str(integration.id), "pull_observations", f"vehicle:{unit_id}"))

    def put_vehicle(self, integration, unit_id, value):
        self.values[(str(integration.id), "pull_observations", f"vehicle:{unit_id}")] = value

    def lock(self, integration):
        return (str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID)


# Fixtures

@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def navsat(mocker):
    fake = FakeNavsat()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).mock(side_effect=fake.handle)
        fake.router = mock  # for a test to route another host
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"), data=AUTH)])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sources(sent):
    return [o["source"] for o in observations(sent)]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def gundi_error(status):
    return GundiAPIError(status, "rejected")


# Transformation

@pytest.mark.asyncio
async def test_the_v1_sample_becomes_one_observation_as_v1_sent_it(navsat, state, sent, warnings, integration):
    navsat.vehicles = [SAMPLE]
    result = await pull(integration)
    assert observations(sent) == [{
        "source": "23603",
        "source_name": "M761160",
        "subject_type": "truck",
        "type": "tracking-device",
        "recorded_at": "2022-03-21T22:00:02Z",
        "location": {"lat": 8.404284, "lon": -83.3368},
        "additional": {"marca": "Suzuki Kingquad 400", "modelo": "Desconocido", "year": "2018", "unitId": "23603",
                       "eventId": "1", "odometer": 1337, "lugar": LUGAR},
    }]
    assert sent.call_args.kwargs["integration_id"] == str(integration.id)
    assert result == {"vehicles_in_feed": 1, "observations_sent": 1, "skipped": {}, "unreadable": {},
                      "rejected_by_gundi": 0, "held_for_next_run": 0, "left_for_next_run": 0}
    assert warnings.call_count == 0


@pytest.mark.asyncio
async def test_a_time_with_an_offset_keeps_it(navsat, state, sent, warnings, integration):
    navsat.vehicles = [{**SAMPLE, "gpsDateTime": "2022-03-21T16:00:02-06:00"}]
    await pull(integration)
    assert observations(sent)[0]["recorded_at"] == "2022-03-21T22:00:02Z"


def test_a_subject_type_must_be_a_subtype_value():
    import pydantic
    with pytest.raises(pydantic.ValidationError):
        PullObservationsConfig(subject_type="Pickup Truck")  # EarthRanger would make a new, unconfigured subtype
    assert PullObservationsConfig(subject_type="pickup_truck").subject_type == "pickup_truck"
    assert PullObservationsConfig.schema()["properties"]["subject_type"]["pattern"] == r"^\s*[A-Za-z0-9_-]*\s*$"


@pytest.mark.asyncio
@pytest.mark.parametrize("configured, expected", [
    (None, "truck"), ("", "truck"), (" car ", "car"),
    ("Pickup_4x4", "Pickup_4x4"),  # as typed: EarthRanger's subtype values are case-sensitive
])
async def test_new_subjects_get_the_connections_subject_type(navsat, state, sent, warnings, integration,
                                                             configured, expected):
    navsat.vehicles = [vehicle("1")]
    await pull(integration, **({} if configured is None else {"subject_type": configured}))
    assert observations(sent)[0]["subject_type"] == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("problem, counted", [
    ({"lugar": None}, None),  # v1: ValidationError uncaught, nothing sent, the job crashed
    ({"lugar": "__missing__"}, None),
    ({"odometer": None}, None),
    ({"plateNumber": None}, None),
    ({"latitude": ""}, ("unreadable", "bad_position")),
    ({"gpsDateTime": "0000-00-00 00:00:00"}, ("unreadable", "bad_time")),
    ({"latitude": "95"}, ("skipped", "out_of_range")),  # v1: ValidationError in transform
    ({"longitude": "200"}, ("skipped", "out_of_range")),
    ({"unitId": None}, ("unreadable", "no_unit_id")),  # v1: sent with device_id null
    ({"latitude": "0", "longitude": "0.0"}, ("skipped", "zero_position")),  # v1: sent
])
async def test_a_bad_vehicle_is_skipped_not_the_run(navsat, state, sent, warnings, integration, problem, counted):
    bad = vehicle("2", **problem)
    if problem.get("lugar") == "__missing__":
        del bad["lugar"]
    navsat.vehicles = [vehicle("1"), bad, vehicle("3")]
    result = await pull(integration)
    if counted is None:
        # Fields v1 required but that don't place the vehicle: it's sent without them.
        assert sorted(sources(sent)) == ["1", "2", "3"]
    else:
        assert sorted(sources(sent)) == ["1", "3"]
        group, reason = counted
        assert result[group] == {reason: 1}


@pytest.mark.asyncio
async def test_an_odometer_with_decimals_is_sent(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1", odometer="1527.5")]
    await pull(integration)
    assert observations(sent)[0]["additional"]["odometer"] == 1527.5


@pytest.mark.asyncio
async def test_a_vehicle_without_a_plate_is_sent_without_a_name(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("23604", plateNumber=None)]
    await pull(integration)
    observation, = observations(sent)
    assert observation["source"] == "23604" and "source_name" not in observation


@pytest.mark.asyncio
async def test_a_unit_listed_twice_sends_its_newest_position(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9)), vehicle("1", at=NOW - timedelta(minutes=1)),
                       vehicle("1", at=NOW - timedelta(minutes=5))]
    result = await pull(integration)
    assert [o["recorded_at"] for o in observations(sent)] == ["2026-12-17T11:59:00Z"]
    assert result["skipped"] == {"duplicate": 2}


@pytest.mark.asyncio
async def test_an_unusable_newer_listing_doesnt_hide_a_usable_one(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9)),
                       vehicle("1", at=NOW - timedelta(minutes=4), latitude="0", longitude="0")]
    result = await pull(integration)
    assert [o["recorded_at"] for o in observations(sent)] == ["2026-12-17T11:51:00Z"]
    assert result["skipped"] == {"zero_position": 1}


# Which positions are sent

@pytest.mark.asyncio
async def test_each_run_sends_each_vehicles_current_position(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1"), vehicle("2"), vehicle("3")]
    result = await pull(integration)
    assert sorted(sources(sent)) == ["1", "2", "3"]
    assert result["observations_sent"] == 3
    assert state.vehicle(integration, "1") == {"last_sent_ms": int((NOW - timedelta(minutes=2)).timestamp() * 1000)}
    assert state.lock(integration) not in state.values  # released


@pytest.mark.asyncio
async def test_an_unchanged_position_isnt_sent_again(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("23603", at=NOW - timedelta(minutes=2)), vehicle("2")]
    await pull(integration)
    sent.reset_mock()
    navsat.vehicles = [vehicle("23603", at=NOW - timedelta(minutes=2)), vehicle("2", at=NOW)]
    result = await pull(integration)
    assert sources(sent) == ["2"]
    assert result["skipped"] == {"unchanged": 1}
    sent.reset_mock()
    result = await pull(integration)
    assert sent.call_count == 0  # nothing new: nothing sent
    assert result["skipped"] == {"unchanged": 2} and result["observations_sent"] == 0


@pytest.mark.asyncio
async def test_a_date_in_the_future_is_skipped_and_doesnt_block_the_vehicle(navsat, state, sent, warnings,
                                                                           integration):
    navsat.vehicles = [vehicle("1", at=NOW + timedelta(days=3))]
    result = await pull(integration)
    assert sent.call_count == 0
    assert result["skipped"] == {"in_the_future": 1}
    assert state.vehicle(integration, "1") is None  # its time isn't moved
    navsat.vehicles = [vehicle("1", at=NOW)]
    await pull(integration)
    assert sources(sent) == ["1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("gps_time", ["0", "-inf", 1, "20220321", "1999-12-31 23:59:59"])
async def test_a_date_before_2000_is_skipped_and_reported(navsat, state, sent, warnings, integration, gps_time):
    # pydantic reads "0" and a bare date as epoch seconds (1970) and "-inf" as year 1: placeholders, not fixes.
    navsat.vehicles = [vehicle("1", gpsDateTime=gps_time), vehicle("2")]
    result = await pull(integration)
    assert sources(sent) == ["2"]
    assert result["skipped"] == {"too_old": 1}
    assert state.vehicle(integration, "1") is None
    assert warnings.await_count == 1 and "1 vehicle" in warnings.await_args.kwargs["title"]


@pytest.mark.asyncio
async def test_a_date_a_little_ahead_is_sent(navsat, state, sent, warnings, integration):
    # Clocks differ a little; only more than an hour ahead is skipped.
    navsat.vehicles = [vehicle("1", at=NOW + timedelta(minutes=30))]
    await pull(integration)
    assert sources(sent) == ["1"]


@pytest.mark.asyncio
async def test_a_clock_running_fast_doesnt_stall_the_vehicle(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1", at=NOW + timedelta(minutes=50))]
    await pull(integration)
    assert state.vehicle(integration, "1") == {"last_sent_ms": int(NOW.timestamp() * 1000)}  # saved as now
    navsat.now += 300
    navsat.vehicles = [vehicle("1", at=NOW + timedelta(minutes=4))]  # correctly dated, before the fast one
    sent.reset_mock()
    await pull(integration)
    assert sources(sent) == ["1"]


@pytest.mark.asyncio
async def test_a_failed_state_read_sends_the_position_rather_than_fail_the_run(navsat, state, sent, warnings,
                                                                             integration, caplog):
    original = state.get_state

    async def flaky(integration_id, action_id, source_id="no-source"):
        if source_id == "vehicle:2":
            raise ConnectionError("redis blip")
        return await original(integration_id, action_id, source_id=source_id)

    state.get_state = flaky
    navsat.vehicles = [vehicle("1"), vehicle("2"), vehicle("3")]
    result = await pull(integration)
    assert sorted(sources(sent)) == ["1", "2", "3"] and result["observations_sent"] == 3
    assert "Could not read the sent time of 1 vehicle" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("saved", ["garbage", {"last_sent_ms": "x"}, {"last_sent_ms": True},
                                   {"last_sent_ms": int((NOW + timedelta(days=30)).timestamp() * 1000)}])
async def test_damaged_state_is_ignored(navsat, state, sent, warnings, integration, saved):
    state.put_vehicle(integration, "1", saved)
    navsat.vehicles = [vehicle("1")]
    await pull(integration)
    assert sources(sent) == ["1"]


@pytest.mark.asyncio
async def test_a_failed_state_save_doesnt_fail_the_run(navsat, state, sent, warnings, integration, caplog):
    state.fail_sets = True
    navsat.vehicles = [vehicle("1")]
    result = await pull(integration)
    assert result["observations_sent"] == 1
    assert "Could not save the state of 1 vehicle" in caplog.text


@pytest.mark.asyncio
async def test_positions_are_sent_in_batches(navsat, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 6)]
    await pull(integration)
    assert [len(call.kwargs["observations"]) for call in sent.call_args_list] == [2, 2, 1]
    # oldest first
    assert sources(sent) == ["5", "4", "3", "2", "1"]


@pytest.mark.asyncio
async def test_out_of_time_the_rest_is_sent_next_run(navsat, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 6)]

    async def slow_send(**kwargs):
        navsat.clock += handlers.RUN_BUDGET_SECONDS / 2 + 1

    sent.side_effect = slow_send
    result = await pull(integration)
    assert result["observations_sent"] == 4 and result["left_for_next_run"] == 1
    navsat.clock = 0
    sent.reset_mock()
    sent.side_effect = None
    await pull(integration)
    assert sources(sent) == ["1"]


# Gundi refusing data. A refused position is skipped only on its own history: other vehicles being accepted
# proves only that Gundi is up (cdip-integrations/v2-connector-issues.md, issue 1).

def refusing(*unit_ids, status=422):
    async def send(observations, integration_id):
        if any(o["source"] in unit_ids for o in observations):
            raise gundi_error(status)
    return send


def gundi_error_quoting(status, plate):
    """A GundiAPIError as gundi-client-v2 raises it: chained from httpx's error, whose request holds the
    observations and whose answer quotes them."""
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/", json=[{"source_name": plate}])
    response = httpx.Response(status, request=request, text=f'{{"detail": "bad observation for {plate}"}}')
    try:
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as cause:
            raise GundiAPIError(status_code=status, detail=response.text) from cause
    except GundiAPIError as error:
        return error


def formatted(error):
    return "".join(traceback.format_exception(type(error), error, error.__traceback__))


@pytest.mark.asyncio
async def test_a_refused_vehicle_is_paused_after_three_runs_in_which_gundi_accepts_others(navsat, state, sent,
                                                                                          warnings, integration):
    at_ms = int((NOW - timedelta(minutes=5)).timestamp() * 1000)
    sent.side_effect = refusing("2")
    for run in (1, 2):
        # Another vehicle moves every run, so Gundi accepts something in each.
        navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=4 - run)), vehicle("2", at=NOW - timedelta(minutes=5))]
        result = await pull(integration)
        assert result["held_for_next_run"] == 1 and result["rejected_by_gundi"] == 0
        assert state.vehicle(integration, "2") == {"refused": {"at": at_ms, "runs": run}}  # not saved as sent
    navsat.vehicles = [vehicle("1", at=NOW), vehicle("2", at=NOW - timedelta(minutes=5))]
    result = await pull(integration)
    assert result["rejected_by_gundi"] == 1 and result["held_for_next_run"] == 0
    # paused: not tried again every run
    paused_until_ms = int(NOW.timestamp() * 1000) + handlers.REFUSED_VEHICLE_PAUSE_SECONDS * 1000
    assert state.vehicle(integration, "2") == {"last_sent_ms": at_ms,
                                               "refused": {"at": at_ms, "runs": 3, "paused_until_ms": paused_until_ms}}
    sent.reset_mock()
    await pull(integration)
    assert "2" not in sources(sent)


@pytest.mark.asyncio
async def test_a_parked_vehicles_refused_position_is_kept_quietly_not_failing_every_run(navsat, state, sent,
                                                                                         warnings, integration):
    navsat.vehicles = [vehicle("1"), vehicle("2", at=NOW - timedelta(minutes=5))]
    sent.side_effect = refusing("2")
    await pull(integration)  # vehicle 1 accepted: one counted run
    for _ in range(5):
        # Only vehicle 2 is sent now, alone, and refused: nothing new is learnt, so the run neither fails nor counts.
        result = await pull(integration)
        assert result["held_for_next_run"] == 1 and result["observations_sent"] == 0
        assert state.vehicle(integration, "2")["refused"]["runs"] == 1
    navsat.vehicles = [vehicle("1", at=NOW), vehicle("2", at=NOW - timedelta(minutes=5))]
    await pull(integration)  # vehicle 1 moved and was accepted: counted
    assert state.vehicle(integration, "2")["refused"]["runs"] == 2


@pytest.mark.asyncio
async def test_whether_a_refusal_counts_doesnt_depend_on_the_order_sent(navsat, state, sent, warnings, integration,
                                                                         mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    sent.side_effect = refusing("2")
    counts = []
    for refused_first in (True, False):
        state.values.clear()
        minutes = (9, 1) if refused_first else (1, 9)  # sent oldest first
        navsat.vehicles = [vehicle("2", at=NOW - timedelta(minutes=minutes[0])),
                           vehicle("1", at=NOW - timedelta(minutes=minutes[1]))]
        await pull(integration)
        counts.append(state.vehicle(integration, "2")["refused"]["runs"])
    assert counts == [1, 1]


@pytest.mark.asyncio
async def test_a_new_position_keeps_the_count_and_an_accepted_one_clears_it(navsat, state, sent, warnings,
                                                                             integration):
    # The count is the vehicle's: a new position doesn't start it again (Chris's review on #1).
    sent.side_effect = refusing("2")
    for run in (1, 2):
        navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=4 - run)), vehicle("2", at=NOW - timedelta(minutes=5))]
        await pull(integration)
    assert state.vehicle(integration, "2")["refused"]["runs"] == 2
    sent.side_effect = None  # Gundi accepts vehicle 2's new position: the count is cleared
    navsat.vehicles = [vehicle("1", at=NOW), vehicle("2", at=NOW - timedelta(minutes=1))]
    await pull(integration)
    assert state.vehicle(integration, "2") == {"last_sent_ms": int((NOW - timedelta(minutes=1)).timestamp() * 1000)}


@pytest.mark.asyncio
@pytest.mark.parametrize("refused", ["x", {"at": "x", "runs": 9}, {"runs": True}, {"at": None}])
async def test_a_damaged_refusal_count_starts_again(navsat, state, sent, warnings, integration, refused):
    state.put_vehicle(integration, "2", {"refused": refused})
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    sent.side_effect = refusing("2")
    result = await pull(integration)
    assert result["held_for_next_run"] == 1
    assert state.vehicle(integration, "2")["refused"]["runs"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("batch_size", [200, 2])
async def test_when_gundi_refuses_everything_nothing_is_counted_and_the_run_fails(navsat, state, sent, warnings,
                                                                                 integration, mocker, batch_size):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", batch_size)
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 4)]
    sent.side_effect = gundi_error_quoting(400, "P2")
    with pytest.raises(GundiAPIError) as raised:
        await pull(integration)
    assert raised.value.status_code == 400 and "P2" not in formatted(raised.value)
    for n, unit_id in enumerate("123", start=1):  # only the refused position's time: not counted, sent or paused
        at_ms = int((NOW - timedelta(minutes=n)).timestamp() * 1000)
        assert state.vehicle(integration, unit_id) in (None, {"refused": {"at": at_ms, "runs": 0}})
    for _ in range(3):  # the same positions refused again: kept quietly, never counted
        result = await pull(integration)
        assert result["held_for_next_run"] in (3, 0) and result["rejected_by_gundi"] == 0
    assert all("last_sent_ms" not in (state.vehicle(integration, unit_id) or {}) for unit_id in "123")
    sent.side_effect = None
    sent.reset_mock()
    await pull(integration)
    assert sorted(sources(sent)) == ["1", "2", "3"]


@pytest.mark.asyncio
async def test_a_new_refusal_of_everything_fails_the_run_even_with_others_held(navsat, state, sent, warnings,
                                                                               integration):
    navsat.vehicles = [vehicle("1"), vehicle("2", at=NOW - timedelta(minutes=5))]
    sent.side_effect = refusing("2")
    await pull(integration)
    sent.side_effect = refusing("1", "2", "3")  # vehicle 3 is new, and Gundi now refuses everything
    navsat.vehicles = [vehicle("1"), vehicle("2", at=NOW - timedelta(minutes=5)), vehicle("3")]
    with pytest.raises(GundiAPIError):
        await pull(integration)


@pytest.mark.asyncio
async def test_with_the_split_budget_spent_only_the_chunk_tried_is_held(navsat, state, sent, warnings, integration,
                                                                        mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 2)
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 9)]
    sent.side_effect = refusing("8", "6", status=400)  # sent oldest first: 8..5 is the first half, 4..1 the second
    result = await pull(integration)
    # One split: the first half is refused and can't be split again, so it's held; the second half still goes.
    assert result["held_for_next_run"] == 4 and result["observations_sent"] == 4
    assert result["rejected_by_gundi"] == 0 and result["left_for_next_run"] == 0
    for unit_id in "8765":
        assert state.vehicle(integration, unit_id) is None


@pytest.mark.asyncio
async def test_a_failed_gundi_login_isnt_taken_for_a_refusal(navsat, state, sent, warnings, integration):
    # Keycloak answers 400 for a bad client or grant; the template reads that status off the error.
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    sent.side_effect = AuthenticationError(status_code=400)
    with pytest.raises(AuthenticationError):
        await pull(integration)
    assert sent.call_count == 1  # not split
    assert state.vehicle(integration, "1") is None and state.vehicle(integration, "2") is None
    assert not any(title.startswith("Gundi refused") for title in titles(warnings))


@pytest.mark.asyncio
@pytest.mark.parametrize("status, retryable", [(503, True), (400, False)])
async def test_a_failed_send_keeps_the_observations_out_of_the_error(navsat, state, sent, warnings, integration,
                                                                     status, retryable):
    from app.services.retry_policies import is_retryable_failure
    navsat.vehicles = [vehicle("1", plateNumber="QUOTED-PLATE")]
    sent.side_effect = gundi_error_quoting(status, "QUOTED-PLATE")
    with pytest.raises(GundiAPIError) as raised:
        await pull(integration)
    error = raised.value
    assert error.status_code == status and is_retryable_failure(error) is retryable  # the retry verdict is kept
    assert error.__cause__ is None and "QUOTED-PLATE" not in formatted(error)


@pytest.mark.asyncio
async def test_a_failure_while_splitting_doesnt_carry_the_refusal(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1"), vehicle("2", at=NOW - timedelta(minutes=3))]
    sent.side_effect = [gundi_error_quoting(400, "QUOTED-PLATE"), gundi_error(503)]
    with pytest.raises(GundiAPIError) as raised:
        await pull(integration)
    assert raised.value.status_code == 503 and "QUOTED-PLATE" not in formatted(raised.value)


@pytest.mark.asyncio
async def test_a_send_timeout_keeps_the_observations_out_of_the_error(navsat, state, sent, warnings, integration):
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/",
                            json=[{"source_name": "QUOTED-PLATE"}])
    sent.side_effect = httpx.ReadTimeout("timed out", request=request)
    navsat.vehicles = [vehicle("1")]
    with pytest.raises(httpx.ReadTimeout) as raised:
        await pull(integration)
    with pytest.raises(RuntimeError):
        raised.value.request  # no request for the runner to attach
    assert "QUOTED-PLATE" not in formatted(raised.value)


@pytest.mark.asyncio
async def test_refusals_before_a_gundi_failure_are_still_counted(navsat, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 5)]  # sent 4, 3 | 2, 1
    calls = []

    async def send(observations, integration_id):
        calls.append([o["source"] for o in observations])
        if calls[-1] == ["4", "3"]:
            raise gundi_error(422)  # split: 4 refused on its own, 3 accepted
        if "4" in calls[-1]:
            raise gundi_error(422)
        if "2" in calls[-1]:
            raise gundi_error(503)  # then Gundi fails the next batch

    sent.side_effect = send
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert state.vehicle(integration, "4")["refused"]["runs"] == 1  # counted: Gundi accepted 3 in this run
    assert any(title.startswith("Gundi refused") for title in titles(warnings))


@pytest.mark.asyncio
async def test_a_send_still_in_flight_at_the_hard_stop_is_cut_off(state, sent, warnings, integration, mocker):
    import asyncio
    clock = {"now": 9.99}
    mocker.patch.object(handlers, "_clock", side_effect=lambda: clock["now"])
    mocker.patch.object(handlers, "_now", return_value=NOW.timestamp())

    async def hang(**kwargs):
        await asyncio.sleep(5)

    sent.side_effect = hang
    feed = client.Feed([client.parse_vehicle(vehicle("1"))], [])
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=10.0,
                                          hard_stop=10.04)
    result = await asyncio.wait_for(puller.run(feed), 2)  # cut off after about 0.05 s, not 5
    assert result["observations_sent"] == 0 and result["left_for_next_run"] == 1
    assert state.vehicle(integration, "1") is None  # not known to be accepted: sent again next run


@pytest.mark.parametrize("limit", [540, 300, 200, 120, 60])
def test_sending_stops_before_the_hard_stop_which_leaves_time_to_finish(mocker, limit):
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", limit)
    send_by, hard_stop = handlers._deadlines(0.0)
    assert 0 < send_by <= hard_stop < limit
    # The time to finish is kept whatever the limit, or half the limit when that's all there is.
    reserve = handlers.ACTION_START_ALLOWANCE_SECONDS + handlers.END_OF_RUN_SECONDS
    assert limit - hard_stop == min(reserve, limit / 2)
    if limit == 540:
        assert (send_by, hard_stop) == (handlers.RUN_BUDGET_SECONDS, 540 - reserve)


@pytest.mark.asyncio
async def test_a_timeout_inside_the_send_is_a_gundi_failure_not_the_hard_stop(navsat, state, sent, warnings,
                                                                              integration):
    import asyncio
    navsat.vehicles = [vehicle("1")]
    sent.side_effect = asyncio.TimeoutError()  # the send's own timeout, long before the hard stop
    with pytest.raises(asyncio.TimeoutError):
        await pull(integration)
    assert state.vehicle(integration, "1") is None


def test_the_time_kept_to_finish_covers_all_the_handler_does_after_the_hard_stop(mocker):
    mocker.patch.object(handlers.settings, "MAX_ACTION_EXECUTION_TIME", 540)
    _, hard_stop = handlers._deadlines(0.0)
    after = (handlers.SAVE_TIMEOUT_SECONDS + handlers.FINISH_TIMEOUT_SECONDS  # the run's own saves and finish
             + handlers.RUN_LOCK_RELEASE_SECONDS + handlers.ACTION_COMPLETE_ALLOWANCE_SECONDS  # lock, completion
             + 3 * handlers.UNWIND_SECONDS)  # cancelled calls unwinding: the send, the saves, the finish's saves
    assert handlers.ACTION_START_ALLOWANCE_SECONDS + hard_stop + after <= 540


@pytest.mark.asyncio
async def test_a_send_still_in_flight_is_cancelled_when_the_run_is(state, sent, warnings, integration, mocker):
    import asyncio
    mocker.patch.object(handlers, "_now", return_value=NOW.timestamp())
    cancelled = asyncio.Event()

    async def hang(**kwargs):
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    sent.side_effect = hang
    feed = client.Feed([client.parse_vehicle(vehicle("1")),
                        client.parse_vehicle(vehicle("2", latitude="0", longitude="0"))], [])
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=handlers._clock() + 60,
                                          hard_stop=handlers._clock() + 60)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(puller.run(feed), 0.05)
    assert cancelled.is_set()
    assert warnings.await_count == 0  # no finishing once cancelled: the runner is waiting for the run to unwind


@pytest.mark.asyncio
async def test_a_save_in_flight_is_cancelled_with_the_run(state, sent, warnings, integration, mocker):
    # Left running, it could land after a later run's save and undo it.
    import asyncio
    mocker.patch.object(handlers, "_now", return_value=NOW.timestamp())
    original = state.set_state

    async def slow(integration_id, action_id, value, source_id="no-source"):
        await asyncio.sleep(0.2)
        return await original(integration_id, action_id, value, source_id=source_id)

    state.set_state = slow
    feed = client.Feed([client.parse_vehicle(vehicle("1"))], [])
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=handlers._clock() + 60,
                                          hard_stop=handlers._clock() + 60)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(puller.run(feed), 0.05)  # cancelled while saving the accepted position
    await asyncio.sleep(0.3)
    assert state.vehicle(integration, "1") is None


@pytest.mark.asyncio
async def test_the_finish_as_a_whole_is_bounded(navsat, state, sent, warnings, integration, mocker):
    # The refusal save hangs past the finish's deadline; the warnings mustn't then run on unbounded.
    import asyncio
    mocker.patch.object(handlers, "SAVE_TIMEOUT_SECONDS", 5)
    mocker.patch.object(handlers, "FINISH_TIMEOUT_SECONDS", 0.1)
    original = state.set_state

    async def hang_on_1(integration_id, action_id, value, source_id="no-source"):
        if source_id == "vehicle:1":
            await asyncio.sleep(5)
        return await original(integration_id, action_id, value, source_id=source_id)

    async def hang(*args, **kwargs):
        await asyncio.sleep(5)

    state.set_state = hang_on_1
    warnings.side_effect = hang
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    sent.side_effect = refusing("1")
    result = await asyncio.wait_for(pull(integration), 1)  # about 0.1 s, not 5 or more
    assert result["observations_sent"] == 1
    # Counted before the save that hung: held for next run, not left for want of sending time.
    assert result["held_for_next_run"] == 1 and result["left_for_next_run"] == 0


@pytest.mark.asyncio
async def test_a_hanging_state_store_doesnt_hold_the_run_past_its_limit(navsat, state, sent, warnings, integration,
                                                                       mocker):
    import asyncio
    mocker.patch.object(handlers, "SAVE_TIMEOUT_SECONDS", 0.02)
    mocker.patch.object(handlers, "FINISH_TIMEOUT_SECONDS", 0.1)
    original = state.set_state

    async def hang_on_vehicles(integration_id, action_id, value, source_id="no-source"):
        if source_id.startswith("vehicle:"):
            await asyncio.sleep(5)
        return await original(integration_id, action_id, value, source_id=source_id)

    state.set_state = hang_on_vehicles
    navsat.vehicles = [vehicle("1"), vehicle("2", latitude="0", longitude="0")]
    result = await asyncio.wait_for(pull(integration), 2)  # about 0.02 s, not 5
    assert result["observations_sent"] == 1
    assert state.vehicle(integration, "1") is None  # not saved: sent again next run


@pytest.mark.asyncio
async def test_a_hanging_finish_is_cut_off_and_the_runs_error_kept(navsat, state, sent, warnings, integration,
                                                                   mocker):
    import asyncio
    mocker.patch.object(handlers, "FINISH_TIMEOUT_SECONDS", 0.05)

    async def hang(*args, **kwargs):
        await asyncio.sleep(5)

    warnings.side_effect = hang
    navsat.vehicles = [vehicle("1", latitude="0", longitude="0"), vehicle("2")]
    sent.side_effect = gundi_error(503)
    with pytest.raises(GundiAPIError):  # not the finish's timeout
        await asyncio.wait_for(pull(integration), 2)


@pytest.mark.asyncio
async def test_state_saves_are_bounded_like_reads(navsat, state, sent, warnings, integration, mocker):
    import asyncio
    mocker.patch.object(handlers, "STATE_CONCURRENCY", 3)
    in_flight, peak = 0, 0
    original = state.set_state

    async def counted(*args, **kwargs):
        nonlocal in_flight, peak
        in_flight += 1
        peak = max(peak, in_flight)
        await asyncio.sleep(0)
        in_flight -= 1
        return await original(*args, **kwargs)

    state.set_state = counted
    navsat.vehicles = [vehicle(str(n)) for n in range(30)]
    await pull(integration)
    assert peak <= 3 and len([k for k in state.values if k[2].startswith("vehicle:")]) == 30


@pytest.mark.asyncio
@pytest.mark.parametrize("others", [[], ["2"]])
async def test_a_refused_vehicle_whose_state_couldnt_be_read_is_left_alone(navsat, state, sent, warnings, integration,
                                                                          others):
    # Its refusal history is unknown: written over, its sent time would be erased and its count restarted; taken
    # for a new refusal, it would fail the run.
    at = NOW - timedelta(minutes=2)
    saved = {"last_sent_ms": int((NOW - timedelta(hours=1)).timestamp() * 1000),
             "refused": {"at": int(at.timestamp() * 1000), "runs": 2}}
    state.put_vehicle(integration, "1", saved)
    original = state.get_state

    async def failing_for_1(integration_id, action_id, source_id="no-source"):
        if source_id == "vehicle:1":
            raise ConnectionError("redis blip")
        return await original(integration_id, action_id, source_id=source_id)

    state.get_state = failing_for_1
    navsat.vehicles = [vehicle("1", at=at)] + [vehicle(unit_id) for unit_id in others]
    sent.side_effect = refusing("1")
    result = await pull(integration)  # doesn't fail
    assert state.vehicle(integration, "1") == saved
    assert result["observations_sent"] == len(others)


@pytest.mark.asyncio
async def test_a_position_dated_ahead_stays_skipped_once_paused(navsat, state, sent, warnings, integration):
    # Its sent time is saved as now, earlier than its own: the pause still keeps it from being sent every run.
    ahead = NOW + timedelta(minutes=30)
    sent.side_effect = refusing("1")
    for run in range(handlers.LONE_REFUSAL_RUNS_BEFORE_SKIP):
        navsat.vehicles = [vehicle("1", at=ahead), vehicle(f"other-{run}")]  # others accepted each run
        result = await pull(integration)
    assert result["rejected_by_gundi"] == 1
    sent.reset_mock()
    navsat.vehicles = [vehicle("1", at=ahead)]
    result = await pull(integration)  # alone, and refused, it would fail the run as a new refusal
    assert sent.call_count == 0 and result["skipped"] == {handlers.PAUSED: 1}


@pytest.mark.asyncio
async def test_a_total_refusal_while_the_fleet_is_parked_fails_once_a_vehicle_moves(navsat, state, sent, warnings,
                                                                                   integration):
    sent.side_effect = gundi_error(422)  # Gundi refuses everything
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    with pytest.raises(GundiAPIError):
        await pull(integration)
    await pull(integration)  # the same positions, refused before: quiet
    navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=1)), vehicle("2")]
    with pytest.raises(GundiAPIError):  # a new position, refused: the run fails again
        await pull(integration)


@pytest.mark.asyncio
async def test_a_new_vehicle_refused_while_the_fleet_is_parked_fails_one_run_not_every_run(navsat, state, sent,
                                                                                           warnings, integration):
    # At night only a new vehicle, never accepted, has a position, and Gundi refuses it: the first run can't tell
    # that from Gundi refusing everything and fails; the runs after it keep it quietly (/code-review on #1).
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    await pull(integration)
    sent.side_effect = refusing("3")
    navsat.vehicles = [vehicle("1"), vehicle("2"), vehicle("3", at=NOW - timedelta(minutes=1))]
    with pytest.raises(GundiAPIError):
        await pull(integration)
    for _ in range(11):
        result = await pull(integration)
        assert result["held_for_next_run"] == 1 and result["rejected_by_gundi"] == 0
    assert state.vehicle(integration, "3") == {
        "refused": {"at": int((NOW - timedelta(minutes=1)).timestamp() * 1000), "runs": 0}}


# A vehicle's refusals count across its positions (trackers refresh their time even when parked), until Gundi
# accepts one (Chris's review on #1).

def sent_alone(sent):
    return [call.kwargs["observations"][0]["source"] for call in sent.call_args_list
            if len(call.kwargs["observations"]) == 1]


@pytest.mark.asyncio
async def test_a_vehicle_refused_with_each_new_position_is_paused_after_three_runs(navsat, state, sent, warnings,
                                                                                   integration):
    sent.side_effect = refusing("2")
    for run in range(3):
        # Both move every run: Gundi accepts 1, refuses each new position of 2.
        navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9 - run)),
                           vehicle("2", at=NOW - timedelta(minutes=8 - run))]
        result = await pull(integration)
        assert state.vehicle(integration, "2")["refused"]["runs"] == run + 1
    assert result["rejected_by_gundi"] == 1 and result["held_for_next_run"] == 0
    assert any(title.startswith("Gundi refused") for title in titles(warnings))
    sent.reset_mock()
    navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=5)), vehicle("2", at=NOW - timedelta(minutes=4))]
    result = await pull(integration)
    assert sources(sent) == ["1"] and result["skipped"] == {handlers.PAUSED: 1}


@pytest.mark.asyncio
async def test_a_paused_vehicle_is_tried_again_after_the_pause_and_cleared_when_accepted(navsat, state, sent,
                                                                                         warnings, integration):
    sent.side_effect = refusing("2")
    for run in range(3):
        navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9 - run)),
                           vehicle("2", at=NOW - timedelta(minutes=8 - run))]
        await pull(integration)
    navsat.now += handlers.REFUSED_VEHICLE_PAUSE_SECONDS + 1
    later = datetime.fromtimestamp(navsat.now, timezone.utc)
    sent.reset_mock()
    navsat.vehicles = [vehicle("1", at=later - timedelta(minutes=2)), vehicle("2", at=later - timedelta(minutes=1))]
    result = await pull(integration)  # tried once, alone, and refused again: paused again
    assert sent_alone(sent).count("2") == 1 and result["rejected_by_gundi"] == 1
    navsat.now += handlers.REFUSED_VEHICLE_PAUSE_SECONDS + 1
    later = datetime.fromtimestamp(navsat.now, timezone.utc)
    sent.side_effect = None
    navsat.vehicles = [vehicle("2", at=later - timedelta(minutes=1))]
    await pull(integration)
    assert state.vehicle(integration, "2") == {"last_sent_ms": int((later - timedelta(minutes=1)).timestamp() * 1000)}


@pytest.mark.asyncio
async def test_a_run_in_which_gundi_accepts_nothing_pauses_nothing(navsat, state, sent, warnings, integration):
    # Its pause over, a vehicle paused before is refused again, alone, with nothing else sent: no new evidence it's
    # the vehicle's fault, so it isn't paused again or its position marked as sent (Chris's review on #1).
    old_ms = int((NOW - timedelta(hours=2)).timestamp() * 1000)
    paused = {"last_sent_ms": old_ms, "refused": {"at": old_ms, "runs": 3, "paused_until_ms": old_ms + 1}}
    state.put_vehicle(integration, "X", paused)
    new = NOW - timedelta(minutes=1)
    navsat.vehicles = [vehicle("X", at=new)]
    sent.side_effect = gundi_error(400)
    result = await pull(integration)
    assert result["rejected_by_gundi"] == 0 and result["held_for_next_run"] == 1
    assert state.vehicle(integration, "X") == {"last_sent_ms": old_ms,
                                               "refused": {"at": int(new.timestamp() * 1000), "runs": 3}}
    sent.reset_mock()
    await pull(integration)
    assert sources(sent) == ["X"]  # tried again next run


@pytest.mark.asyncio
async def test_a_run_failing_as_gundi_refusing_everything_saves_only_the_refused_times(navsat, state, sent, warnings,
                                                                                     integration):
    # Not counted, paused or marked sent (Chris's review on #1); the time only, so the same position refused
    # again next run is known (/code-review on #1).
    state.put_vehicle(integration, "2", {"last_sent_ms": 1, "refused": {"at": 1, "runs": 1}})
    navsat.vehicles = [vehicle("1"), vehicle("2", at=NOW - timedelta(minutes=3))]
    sent.side_effect = gundi_error(422)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    ms = lambda moment: int(moment.timestamp() * 1000)  # noqa: E731
    assert state.vehicle(integration, "1") == {"refused": {"at": ms(NOW - timedelta(minutes=2)), "runs": 0}}
    assert state.vehicle(integration, "2") == {"last_sent_ms": 1,
                                               "refused": {"at": ms(NOW - timedelta(minutes=3)), "runs": 1}}
    assert any(title.startswith("Gundi refused") for title in titles(warnings))


@pytest.mark.asyncio
async def test_a_known_refused_vehicle_refused_alone_doesnt_fail_the_run(navsat, state, sent, warnings, integration):
    # At night: the fleet parked, and only the vehicle Gundi keeps refusing has a new position.
    sent.side_effect = refusing("2")
    navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9)), vehicle("2", at=NOW - timedelta(minutes=8))]
    await pull(integration)
    for minute in (7, 6):
        navsat.vehicles = [vehicle("1", at=NOW - timedelta(minutes=9)),
                           vehicle("2", at=NOW - timedelta(minutes=minute))]
        result = await pull(integration)  # doesn't raise
        assert result["held_for_next_run"] == 1 and result["observations_sent"] == 0
    assert state.vehicle(integration, "2")["refused"]["runs"] == 1  # nothing accepted: not counted


@pytest.mark.asyncio
async def test_known_refused_vehicles_are_sent_alone_and_stop_holding_healthy_ones(navsat, state, sent, warnings,
                                                                                   integration):
    bad = {"10", "60", "110", "160", "185"}
    sent.side_effect = refusing(*bad)
    results = []
    for run in range(3):
        navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(seconds=900 - 300 * run - n)) for n in range(200)]
        sent.reset_mock()
        results.append(await pull(integration))
    # The first run's split budget can't isolate them all (31 held); from the second on, every healthy one is sent.
    assert results[0]["held_for_next_run"] > len(bad)
    assert [result["observations_sent"] for result in results[1:]] == [195, 195]
    last = results[-1]
    assert last["held_for_next_run"] + last["rejected_by_gundi"] == len(bad)
    assert sorted(sent_alone(sent)) == sorted(bad) and sent.call_count == 1 + len(bad)  # one batch, then each alone
    assert all(not bad & {o["source"] for o in call.kwargs["observations"]}
               for call in sent.call_args_list if len(call.kwargs["observations"]) > 1)


@pytest.mark.asyncio
async def test_at_most_so_many_known_refused_vehicles_are_sent_a_run(navsat, state, sent, warnings, integration,
                                                                     mocker):
    mocker.patch.object(handlers, "LONE_SENDS_PER_RUN", 2)
    for unit_id in "2345":
        state.put_vehicle(integration, unit_id, {"refused": {"at": 1, "runs": 1}})
    navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=n)) for n in range(1, 6)]
    result = await pull(integration)
    assert sources(sent) == ["1", "5", "4"]  # the healthy batch, then the two oldest known-refused, alone
    assert result["left_for_next_run"] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("paused_until", [10 ** 15, "x", True])
async def test_a_damaged_pause_is_ignored(navsat, state, sent, warnings, integration, paused_until):
    state.put_vehicle(integration, "1", {"refused": {"at": 1, "runs": 3, "paused_until_ms": paused_until}})
    navsat.vehicles = [vehicle("1")]
    await pull(integration)
    assert sources(sent) == ["1"]


@pytest.mark.asyncio
async def test_gundi_refusing_everything_keeps_failing_while_vehicles_move(navsat, state, sent, warnings, integration):
    sent.side_effect = gundi_error(422)
    for run in range(4):
        navsat.vehicles = [vehicle(str(n), at=NOW - timedelta(minutes=9 - run, seconds=n)) for n in range(3)]
        with pytest.raises(GundiAPIError):
            await pull(integration)


@pytest.mark.asyncio
async def test_a_hanging_state_read_doesnt_use_up_the_time_for_sending(navsat, state, sent, warnings, integration,
                                                                       mocker):
    import asyncio
    mocker.patch.object(handlers, "READ_TIMEOUT_SECONDS", 0.02)
    original = state.get_state

    async def hang_on_1(integration_id, action_id, source_id="no-source"):
        if source_id == "vehicle:1":
            await asyncio.sleep(5)
        return await original(integration_id, action_id, source_id=source_id)

    state.get_state = hang_on_1
    navsat.vehicles = [vehicle("1"), vehicle("2")]
    result = await asyncio.wait_for(pull(integration), 1)  # about 0.02 s, not 5
    assert sorted(sources(sent)) == ["1", "2"]  # not read in time: taken as no saved state
    assert result["observations_sent"] == 2


@pytest.mark.asyncio
async def test_a_feed_that_trickles_is_cut_off(state, sent, warnings, integration, mocker):
    import asyncio
    mocker.patch.object(handlers, "FETCH_TIMEOUT_SECONDS", 0.05)

    async def trickle(*args, **kwargs):
        await asyncio.sleep(5)  # each read within httpx's read timeout, the whole far beyond it

    mocker.patch.object(client, "fetch_feed", side_effect=trickle)
    with pytest.raises(IntegrationConnectionError) as caught:
        await asyncio.wait_for(pull(integration), 1)
    assert "NAVSAT didn't answer in time" in str(caught.value)
    assert sent.call_count == 0


@pytest.mark.asyncio
async def test_a_redis_call_is_made_only_once_it_has_a_slot(integration):
    # One made and then dropped unawaited would be logged by Python as never awaited.
    import asyncio
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=0, hard_stop=0)
    puller.redis_slots = asyncio.Semaphore(1)
    made = []

    def call(n):
        def make():
            made.append(n)
            return asyncio.sleep(1)
        return make

    results = await puller._redis([call(n) for n in range(3)], 0.05)
    assert made == [0]
    assert all(isinstance(result, asyncio.TimeoutError) for result in results)


def slow_to_unwind(cleaned_up):
    """A call that, cancelled, takes a moment to clean up (closing its connection, say)."""
    import asyncio

    async def call(**kwargs):
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            await asyncio.sleep(0.02)
            cleaned_up.append(True)
            raise
    return call


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_by", ["timeout", "cancellation"])
async def test_cancelled_redis_calls_have_unwound_before_moving_on(integration, ended_by):
    # Before the run moves on (to releasing its lock, say), no cancelled call is still cleaning up.
    import asyncio
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=0, hard_stop=0)
    cleaned_up = []
    call = slow_to_unwind(cleaned_up)
    redis = puller._redis([lambda: call(), lambda: call()], 0.01 if ended_by == "timeout" else 60)
    if ended_by == "timeout":
        await redis
    else:
        task = asyncio.ensure_future(redis)
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert cleaned_up == [True, True]


@pytest.mark.asyncio
async def test_a_cancelled_calls_failure_is_retrieved_not_left_for_the_garbage_collector(integration):
    import asyncio
    import gc
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=0, hard_stop=0)
    reported = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda loop, context: reported.append(context.get("message")))

    async def fails_while_unwinding():
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            raise ConnectionError("connection lost while closing")

    try:
        await puller._redis([lambda: fails_while_unwinding()], 0.01)
        await asyncio.sleep(0.05)  # a call left unwinding has failed by now
        gc.collect()
    finally:
        loop.set_exception_handler(None)
    assert reported == []


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_by", ["unwinding past the wait", "a second cancel during the wait"])
async def test_a_call_still_unwinding_has_its_failure_retrieved_when_it_ends(mocker, ended_by):
    # Past UNWIND_SECONDS (or cancelled again while waiting), the run moves on; the call's late failure must still
    # be retrieved, not logged as never retrieved.
    import asyncio
    import gc
    mocker.patch.object(handlers, "UNWIND_SECONDS", 0.01)
    reported = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda loop, context: reported.append(context.get("message")))

    async def slow_then_fails():
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            await asyncio.sleep(0.05)
            raise ConnectionError("connection lost while closing")

    try:
        task = asyncio.ensure_future(slow_then_fails())
        await asyncio.sleep(0)
        unwind = asyncio.ensure_future(handlers._unwind([task]))
        if ended_by == "a second cancel during the wait":
            await asyncio.sleep(0)
            unwind.cancel()
        await asyncio.gather(unwind, return_exceptions=True)
        del task, unwind
        await asyncio.sleep(0.1)  # the call has failed by now
        gc.collect()
    finally:
        loop.set_exception_handler(None)
    assert reported == []


@pytest.mark.asyncio
async def test_a_send_cancelled_with_the_run_has_unwound_before_the_run_ends(state, sent, warnings, integration,
                                                                              mocker):
    import asyncio
    mocker.patch.object(handlers, "_now", return_value=NOW.timestamp())
    cleaned_up = []
    sent.side_effect = slow_to_unwind(cleaned_up)
    feed = client.Feed([client.parse_vehicle(vehicle("1"))], [])
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=handlers._clock() + 60,
                                          hard_stop=handlers._clock() + 60)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(puller.run(feed), 0.05)
    assert cleaned_up == [True]


@pytest.mark.asyncio
async def test_a_redis_call_cancelled_on_its_own_is_not_done_not_a_crash(integration):
    import asyncio
    puller = handlers._ObservationsPuller(str(integration.id), PullObservationsConfig(), send_by=0, hard_stop=0)

    async def cancelled():
        raise asyncio.CancelledError()

    async def fine():
        return {"last_sent_ms": 1}

    results = await puller._redis([lambda: cancelled(), lambda: fine()], 1)
    assert isinstance(results[0], asyncio.TimeoutError) and results[1] == {"last_sent_ms": 1}


@pytest.mark.asyncio
async def test_a_hanging_lock_release_doesnt_hold_the_run(navsat, state, sent, warnings, integration, mocker):
    # The Redis client has no socket timeout: a delete hanging would keep a run that sent its positions until the
    # runner's limit, reported as a timeout.
    import asyncio
    mocker.patch.object(handlers, "RUN_LOCK_RELEASE_SECONDS", 0.05)

    async def hang(*args, **kwargs):
        await asyncio.sleep(5)

    state.delete_state = hang
    navsat.vehicles = [vehicle("1")]
    result = await asyncio.wait_for(pull(integration), 1)
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["hang", "error"])
async def test_a_redis_failure_taking_the_lock_fails_the_run_quickly_and_clearly(navsat, state, sent, warnings,
                                                                                integration, mocker, failure):
    # The lock is the one Redis call the run can't do without: it ends the run with a clear error, in seconds,
    # rather than at the runner's limit as a timeout or with Redis's own error (Chris's review on #1).
    import asyncio
    mocker.patch.object(handlers, "RUN_LOCK_TIMEOUT_SECONDS", 0.05)

    async def take(*args, **kwargs):
        if failure == "hang":
            await asyncio.sleep(5)
        raise ConnectionError("redis down")

    state.set_if_absent = take
    deleted = mocker.patch.object(state, "delete_state", AsyncMock())
    navsat.vehicles = [vehicle("1")]
    with pytest.raises(IntegrationError) as raised:
        await asyncio.wait_for(pull(integration), 1)
    assert "run lock" in raised.value.message and "Redis" in raised.value.message
    assert navsat.requests == 0 and sent.call_count == 0
    assert not deleted.called  # never taken, so never released: it may be another run's


@pytest.mark.asyncio
async def test_another_gundi_failure_fails_the_run(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1")]
    sent.side_effect = gundi_error(503)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert state.vehicle(integration, "1") is None
    assert state.lock(integration) not in state.values  # released on failure too


# Failures of the feed: an error, not "no new data"

@pytest.mark.asyncio
@pytest.mark.parametrize("answers, error_type, message, status, requests", [
    ([httpx.Response(403)], IntegrationAuthError, "NAVSAT refused the feed URL: check", 403, 1),
    ([httpx.Response(500)] * 3, IntegrationBadResponseError, "NAVSAT answered with a server error", 500, 3),
    ([httpx.ConnectError("down")] * 3, IntegrationConnectionError, "NAVSAT couldn't be reached", None, 3),
    ([httpx.ReadTimeout("slow")] * 3, IntegrationConnectionError, "NAVSAT didn't answer in time", None, 3),
    ([httpx.Response(200, text="<html/>")], IntegrationBadResponseError,
     "NAVSAT sent a response v2 couldn't read", None, 1),
])
async def test_a_feed_that_fails_is_an_error(navsat, state, sent, warnings, integration, answers, error_type,
                                             message, status, requests):
    navsat.answers = list(answers)
    with pytest.raises(error_type) as caught:
        await pull(integration)
    assert caught.value.message.startswith(message)
    assert "(HTTP" not in caught.value.message  # the portal's text adds the status itself
    assert caught.value.status_code == status
    assert navsat.requests == requests
    assert sent.call_count == 0
    assert state.lock(integration) not in state.values


@pytest.mark.asyncio
async def test_a_failure_that_passes_is_retried(navsat, state, sent, warnings, integration):
    navsat.answers = [httpx.Response(502), httpx.ConnectError("blip")]
    navsat.vehicles = [vehicle("1")]
    result = await pull(integration)
    assert navsat.requests == 3 and result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_a_url_that_cant_be_used_is_a_configuration_error(navsat, state, sent, warnings, integration):
    integration.configurations[0].data = {"feed_url": "http://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0"}
    with pytest.raises(IntegrationConfigurationError) as caught:
        await pull(integration)
    assert_no_secret(caught.value)
    assert navsat.requests == 0


# The outbound URL policy on the pull (Chris's review on #1): the saved feed URL is set by whoever edits the
# connection, so with EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES on it's checked, and each redirect, before it's sent.

@pytest.fixture
def url_policy_on(mocker):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", True)
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", [])


def resolve(mocker, addresses):
    """Resolve each host to its address ({host: address}), or raise the exception given for it."""
    async def lookup(host):
        answer = addresses[host]
        if isinstance(answer, list):
            answer = answer.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return [answer]
    return mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(side_effect=lookup))


@pytest.mark.asyncio
@pytest.mark.parametrize("allowlist, address, refusal", [
    ([], "169.254.169.254", "private or reserved"),
    (["ws.navsat.co.cr"], "93.184.216.34", "allowlist"),
])
async def test_a_pull_refuses_a_feed_url_the_policy_doesnt_allow(mocker, navsat, state, sent, warnings, integration,
                                                                url_policy_on, allowlist, address, refusal):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", allowlist)
    resolver = resolve(mocker, {"ws.navsat.example": address})
    navsat.vehicles = [vehicle("1")]
    with pytest.raises(IntegrationConfigurationError) as caught:
        await pull(integration)
    assert refusal in caught.value.message
    assert caught.value.message.endswith(" Check the NAVSAT feed URL in the connection's Authentication settings.")
    assert_no_secret(caught.value.message)
    assert_no_secret("".join(traceback.format_exception(caught.value)))
    assert resolver.call_count == (0 if allowlist else 1)  # not retried: it would be refused the same way
    assert navsat.requests == 0 and sent.call_count == 0
    assert state.lock(integration) not in state.values


@pytest.mark.asyncio
async def test_a_pull_checks_each_redirect_before_following_it(mocker, navsat, state, sent, warnings, integration,
                                                              url_policy_on):
    resolve(mocker, {"ws.navsat.example": "93.184.216.34", "internal.example": "10.0.0.5"})
    navsat.answers = [httpx.Response(302, headers={"location": "https://internal.example/ws/feed/ACCOUNT0/K3Y0"})]
    internal = navsat.router.route(host="internal.example").respond(200, json=[vehicle("1")])
    with pytest.raises(IntegrationConfigurationError) as caught:
        await pull(integration)
    assert "private or reserved" in caught.value.message
    assert_no_secret(caught.value.message)
    assert navsat.requests == 1 and not internal.called and sent.call_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [OSError("Name or service not known"), asyncio.TimeoutError()])
async def test_a_feed_host_that_cant_be_resolved_is_retried_then_unreachable(mocker, navsat, state, sent, warnings,
                                                                            integration, url_policy_on, failure):
    resolver = resolve(mocker, {"ws.navsat.example": failure})
    with pytest.raises(IntegrationConnectionError) as caught:
        await pull(integration)
    assert caught.value.message == "NAVSAT couldn't be reached"
    assert resolver.call_count == 3 and navsat.requests == 0


@pytest.mark.asyncio
async def test_a_feed_host_that_resolves_on_a_retry_is_pulled(mocker, navsat, state, sent, warnings, integration,
                                                             url_policy_on):
    resolve(mocker, {"ws.navsat.example": [OSError("blip"), "93.184.216.34"]})
    navsat.vehicles = [vehicle("1")]
    result = await pull(integration)
    assert result["observations_sent"] == 1 and navsat.requests == 1


@pytest.mark.asyncio
async def test_a_pull_reads_a_feed_url_the_policy_allows(mocker, navsat, state, sent, warnings, integration,
                                                        url_policy_on):
    resolver = resolve(mocker, {"ws.navsat.example": "93.184.216.34"})
    navsat.vehicles = [vehicle("1")]
    result = await pull(integration)
    assert result["observations_sent"] == 1 and resolver.call_count == 1


@pytest.mark.asyncio
async def test_a_pull_doesnt_check_the_feed_url_with_the_policy_off(mocker, navsat, state, sent, warnings,
                                                                   integration):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", False)
    resolver = resolve(mocker, {"ws.navsat.example": "169.254.169.254"})
    navsat.vehicles = [vehicle("1")]
    result = await pull(integration)
    assert result["observations_sent"] == 1 and not resolver.called


# Runs don't overlap

@pytest.mark.asyncio
async def test_a_run_doesnt_start_while_the_last_one_is_going(navsat, state, sent, warnings, integration):
    state.values[state.lock(integration)] = 1
    result = await pull(integration)
    # Not under "skipped", which in a run's result counts the vehicles skipped, by reason (Chris's review on #1).
    assert result == {"run_skipped": "A previous pull for this integration is still running."}
    assert navsat.requests == 0
    assert state.values[state.lock(integration)] == 1  # not released: it isn't this run's


@pytest.mark.asyncio
async def test_the_lock_outlives_the_runners_limit(navsat, state, sent, warnings, integration):
    navsat.vehicles = [vehicle("1")]
    taken = {}
    original = state.set_if_absent

    async def spy(*args, **kwargs):
        taken.update(kwargs)
        return await original(*args, **kwargs)

    state.set_if_absent = spy
    await pull(integration)
    assert taken["source_id"] == handlers.RUN_LOCK_SOURCE_ID
    assert taken["ttl_seconds"] > handlers.settings.MAX_ACTION_EXECUTION_TIME


# The logging budget

@pytest.mark.asyncio
async def test_a_run_adds_at_most_two_warning_rows_and_repeats_none_within_a_day(navsat, state, sent, warnings,
                                                                                 integration):
    good = [vehicle(str(n)) for n in range(20)]
    malformed = ([vehicle(f"b{n}", latitude="") for n in range(4)] + [vehicle(f"z{n}", latitude="0", longitude="0")
                                                                      for n in range(3)]
                 + [{**SAMPLE, "unitId": None}] * 2 + ["junk"])
    navsat.vehicles = good + malformed

    async def refuse_one(observations, integration_id):
        if any(o["source"] == "7" for o in observations):
            raise gundi_error(400)

    sent.side_effect = refuse_one
    result = await pull(integration)
    assert len(titles(warnings)) == 2
    # Not "and the rest were sent": also reported when the send failed, and unchanged positions aren't sent.
    assert titles(warnings)[0] == "NAVSAT listed 10 vehicles whose position v2 couldn't use; they were skipped"
    data = warnings.call_args_list[0].kwargs["data"]
    assert data["by_reason"] == {"bad_position": 4, "no_unit_id": 2, "not_an_object": 1, "zero_position": 3}
    assert data["unit_ids"] == {"bad_position": ["b0", "b1", "b2", "b3"], "zero_position": ["z0", "z1", "z2"]}
    assert result["unreadable"] == {"bad_position": 4, "no_unit_id": 2, "not_an_object": 1}
    assert result["skipped"] == {"zero_position": 3}
    assert all(call.kwargs["level"] == LogLevel.WARNING for call in warnings.call_args_list)

    warnings.reset_mock()
    await pull(integration)
    assert warnings.call_count == 0  # seen within the last 24 h
    state.expire_reports()
    result = await pull(integration)
    # The bad vehicles are still there, and 7 is still kept: sent alone now, it's never counted, so not skipped.
    assert len(titles(warnings)) == 2
    assert result["held_for_next_run"] == 1 and result["rejected_by_gundi"] == 0


@pytest.mark.asyncio
async def test_a_warning_that_cant_be_published_doesnt_fail_the_run_and_is_tried_next_run(navsat, state, sent,
                                                                                          warnings, integration):
    warnings.side_effect = RuntimeError("pubsub down")
    navsat.vehicles = [vehicle("1"), vehicle("2", latitude="")]
    result = await pull(integration)
    assert result["observations_sent"] == 1
    warnings.side_effect = None
    warnings.reset_mock()
    await pull(integration)
    assert len(titles(warnings)) == 1


@pytest.mark.asyncio
async def test_a_warning_is_marked_published_only_after_it_is(navsat, state, sent, warnings, integration):
    marker = (str(integration.id), "pull_observations", f"{handlers.REPORTED_SOURCE_ID}:{handlers.SKIPPED_VEHICLES}")
    seen = []
    warnings.side_effect = lambda **kwargs: seen.append(marker in state.values)
    navsat.vehicles = [vehicle("1"), vehicle("2", latitude="")]
    await pull(integration)
    assert seen == [False] and marker in state.values


# The feed URL is never written anywhere

@pytest.mark.asyncio
async def test_the_feed_url_reaches_no_log_and_no_result(navsat, state, sent, warnings, integration, caplog, activity):
    caplog.set_level(logging.DEBUG)
    navsat.vehicles = [vehicle("1"), vehicle("2", latitude=""), {**SAMPLE, "unitId": None}]
    results = [await pull(integration)]
    for answers in ([httpx.Response(403, text=FEED_URL)], [httpx.ConnectError(FEED_URL)] * 3,
                    [httpx.Response(500, text=FEED_URL)] * 3, [httpx.ReadTimeout(FEED_URL)] * 3):
        navsat.answers = list(answers)
        with pytest.raises(Exception) as caught:
            await pull(integration)
        results.append(caught.value)
        assert_no_secret(caught.value)
        # The chained causes too, as the runner's error_traceback prints them.
        assert_no_secret("".join(traceback.format_exception(type(caught.value), caught.value,
                                                            caught.value.__traceback__)))
    assert_no_secret(results)
    for record in caplog.records:
        assert_no_secret(record.getMessage())
        assert_no_secret(repr(record.__dict__))
        if record.exc_info:
            assert_no_secret(logging.Formatter().formatException(record.exc_info))
    assert_no_secret(warnings.call_args_list)
    assert_no_secret(activity.call_args_list)
    assert_no_secret(sent.call_args_list)
