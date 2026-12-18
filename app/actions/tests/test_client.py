"""Tests for the NAVSAT feed client.

Cases follow cdip-integrations/navsat/navsat_v2_migration.feature. The vehicle is the sample in the v1 code
(cdip-integrations/navsat/navsat_main.py); the bad entries are the ones that crashed v1.
"""
import json
import logging
import traceback
from datetime import datetime, timezone

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    BAD_POSITION,
    BAD_TIME,
    NO_UNIT_ID,
    NOT_AN_OBJECT,
    NavsatBadResponseError,
    NavsatConnectionError,
    NavsatError,
    NavsatRateLimitedError,
    NavsatRefusedError,
    NavsatRequestRejectedError,
    NavsatServerError,
    Unreadable,
    Vehicle,
)

# Like the real one, its credentials are path segments: account, key, client number.
FEED_URL = "https://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos"
SECRETS = ("ACCOUNT0", "K3Y0", "/ws/feed/")

SAMPLE = {
    "plateNumber": "M761160",
    "deviceName": "M761160",
    "year": "2018",
    "marca": "Suzuki Kingquad 400",
    "modelo": "Desconocido",
    "unitId": "23603",
    "eventId": "1",
    "gpsDateTime": "2022-03-21 22:00:02",
    "crDateTime": "2022-03-21 16:00:02",
    "serverDateTime": "2022-03-21 23:13:10",
    "latitude": "8.404284",
    "longitude": "-83.3368",
    "odometer": "1337",
    "lugar": "0.913 km de Refugio Nacional de Vida Silvestre Osa,Puerto Jiménez,Golfito,Puntarenas",
}


def assert_no_secret(text: str):
    for secret in SECRETS:
        assert secret not in text


def assert_carries_no_url(error: BaseException):
    """Neither the error, its formatted traceback nor anything the runner reads off it holds the URL."""
    assert_no_secret(str(error))
    assert_no_secret("".join(traceback.format_exception(type(error), error, error.__traceback__)))
    assert error.__cause__ is None
    assert error.__context__ is None or error.__suppress_context__
    assert not hasattr(error, "request") and not hasattr(error, "response")


@pytest.fixture
def feed():
    with respx.mock(assert_all_called=False) as mock:
        yield mock.get(FEED_URL)


# The request

@pytest.mark.asyncio
async def test_reads_the_feed_with_a_plain_get(feed):
    feed.respond(200, json=[SAMPLE])
    result = await client.fetch_feed(FEED_URL)
    request = feed.calls.last.request
    assert request.method == "GET"
    assert str(request.url) == FEED_URL
    assert request.headers["accept"] == "application/json"
    assert "authorization" not in request.headers and "cookie" not in request.headers
    assert len(result.vehicles) == 1 and result.unreadable == [] and result.entries == 1


@pytest.mark.asyncio
async def test_follows_a_redirect_as_v1_did():
    moved = "https://ws2.navsat.example/feed"
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).respond(302, headers={"location": moved})
        target = mock.get(moved).respond(200, json=[SAMPLE])
        assert (await client.fetch_feed(FEED_URL)).entries == 1
    assert target.calls.last.request.headers["accept"] == "application/json"


@pytest.mark.asyncio
@pytest.mark.parametrize("location", ["http://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos",
                                      "http://elsewhere.example/feed"])
async def test_a_redirect_to_http_isnt_followed(location):
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).respond(301, headers={"location": location})
        insecure = mock.get(location).respond(200, json=[])
        with pytest.raises(NavsatBadResponseError) as caught:
            await client.fetch_feed(FEED_URL)
    assert insecure.call_count == 0  # refused before anything is sent to it
    assert str(caught.value) == "NAVSAT redirected the feed to an address that isn't https; it wasn't followed"
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
async def test_an_empty_feed_is_no_vehicles(feed):
    feed.respond(200, json=[])
    assert await client.fetch_feed(FEED_URL) == client.Feed([], [])


# Failures: each its own error, none carrying the URL

@pytest.mark.asyncio
@pytest.mark.parametrize("status, error_type, message", [
    (401, NavsatRefusedError, "NAVSAT refused the feed URL (HTTP 401)"),
    (403, NavsatRefusedError, "NAVSAT refused the feed URL (HTTP 403)"),
    (404, NavsatRefusedError, "NAVSAT refused the feed URL (HTTP 404)"),
    (429, NavsatRateLimitedError, "NAVSAT is limiting requests (HTTP 429)"),
    (500, NavsatServerError, "NAVSAT answered with a server error (HTTP 500)"),
    (503, NavsatServerError, "NAVSAT answered with a server error (HTTP 503)"),
    (418, NavsatRequestRejectedError, "NAVSAT didn't accept the request (HTTP 418)"),
])
async def test_a_status_that_isnt_success_is_its_own_error(feed, status, error_type, message):
    # The body echoes the URL, as an error page might: it isn't quoted either.
    feed.respond(status, text=f"error for {FEED_URL}")
    with pytest.raises(error_type) as caught:
        await client.fetch_feed(FEED_URL)
    assert str(caught.value) == message
    assert caught.value.status_code == status
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("exception, reason, message", [
    (httpx.ConnectError, NavsatConnectionError.UNREACHABLE, "NAVSAT couldn't be reached"),
    (httpx.ConnectTimeout, NavsatConnectionError.UNREACHABLE, "NAVSAT couldn't be reached"),
    (httpx.ReadTimeout, NavsatConnectionError.TIMED_OUT, "NAVSAT didn't answer in time"),
    (httpx.PoolTimeout, NavsatConnectionError.TIMED_OUT, "NAVSAT didn't answer in time"),
    (httpx.RemoteProtocolError, NavsatConnectionError.FAILED,
     "The connection to NAVSAT failed (RemoteProtocolError)"),
    (httpx.ReadError, NavsatConnectionError.FAILED, "The connection to NAVSAT failed (ReadError)"),
])
async def test_a_connection_failure_is_a_connection_error(feed, exception, reason, message):
    # httpx's own text names the URL, as raise_for_status() does.
    feed.side_effect = exception(f"failed: {FEED_URL}")
    with pytest.raises(NavsatConnectionError) as caught:
        await client.fetch_feed(FEED_URL)
    assert caught.value.reason == reason
    assert str(caught.value) == message
    assert caught.value.status_code is None
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("url", ["ftp://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/todos",
                                 "https://ws.navsat.example:port/ws/feed/ACCOUNT0/K3Y0/todos"])
async def test_a_url_httpx_cant_send_to_is_an_invalid_url(url):
    # Both fail before any connection is tried, so no mock: respx would answer before httpx's checks.
    with pytest.raises(NavsatConnectionError) as caught:
        await client.fetch_feed(url)
    assert caught.value.reason == NavsatConnectionError.INVALID_URL
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("response, message", [
    (httpx.Response(200, text="<html>Mantenimiento</html>"), "it isn't JSON"),
    (httpx.Response(200, content=b"\xff\xfe\xfa"), "it isn't JSON"),
    (httpx.Response(200, content=b'[{"a": "\xe9"}]', headers={"content-type": "application/json; charset=utf-16"}),
     "it isn't JSON"),
    (httpx.Response(200, json={"error": "token"}), "expected a list of vehicles, got a JSON dict"),
    (httpx.Response(200, json="todos"), "expected a list of vehicles, got a JSON str"),
])
async def test_a_body_that_isnt_a_vehicle_list_is_a_bad_response(feed, response, message):
    feed.mock(return_value=response)
    with pytest.raises(NavsatBadResponseError) as caught:
        await client.fetch_feed(FEED_URL)
    assert str(caught.value) == f"NAVSAT sent a response v2 couldn't read: {message}"
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("charset", ["ISO-8859-1", "latin-1", "windows-1252"])
async def test_a_feed_in_the_charset_it_declares_is_read(feed, charset):
    # httpx's json() reads the raw bytes as UTF-8 whatever the header says; v1's requests used the header's charset.
    body = json.dumps([SAMPLE], ensure_ascii=False).encode("latin-1")
    feed.respond(200, content=body, headers={"content-type": f"application/json; charset={charset}"})
    result = await client.fetch_feed(FEED_URL)
    assert [vehicle.additional["lugar"] for vehicle in result.vehicles] == [SAMPLE["lugar"]]


@pytest.mark.asyncio
async def test_a_feed_that_isnt_utf8_and_declares_no_charset_is_still_read(feed):
    # A byte that isn't UTF-8 spoils only its own character, not every pull.
    body = json.dumps([SAMPLE], ensure_ascii=False).encode("latin-1")
    feed.respond(200, content=body, headers={"content-type": "application/json"})
    result = await client.fetch_feed(FEED_URL)
    assert [vehicle.unit_id for vehicle in result.vehicles] == [SAMPLE["unitId"]]
    assert result.vehicles[0].additional["lugar"] == SAMPLE["lugar"].replace("é", "\ufffd")


@pytest.mark.asyncio
async def test_a_utf8_feed_is_read_as_utf8_whatever_the_header_says(feed):
    feed.respond(200, content=json.dumps([SAMPLE], ensure_ascii=False).encode("utf-8"),
                 headers={"content-type": "application/json; charset=ISO-8859-1"})
    result = await client.fetch_feed(FEED_URL)
    assert result.vehicles[0].additional["lugar"] == SAMPLE["lugar"]


@pytest.mark.asyncio
async def test_endless_redirects_are_a_bad_response(feed):
    feed.respond(302, headers={"location": FEED_URL})
    with pytest.raises(NavsatBadResponseError) as caught:
        await client.fetch_feed(FEED_URL)
    assert str(caught.value) == "NAVSAT sent a response v2 couldn't read: too many redirects"
    assert feed.call_count == client.MAX_REDIRECTS + 1
    assert_carries_no_url(caught.value)


def test_every_error_is_a_navsat_error():
    for error_type in (NavsatConnectionError, NavsatRefusedError, NavsatRateLimitedError, NavsatServerError,
                       NavsatRequestRejectedError, NavsatBadResponseError):
        assert issubclass(error_type, NavsatError)


@pytest.mark.asyncio
async def test_no_log_line_holds_the_url(feed, caplog):
    # httpx logs every request's URL at INFO; the client keeps it above that.
    caplog.set_level(logging.DEBUG)
    feed.side_effect = [httpx.Response(200, json=[SAMPLE]), httpx.Response(403), httpx.ConnectError("x")]
    await client.fetch_feed(FEED_URL)
    for _ in range(2):
        with pytest.raises(NavsatError):
            await client.fetch_feed(FEED_URL)
    assert logging.getLogger("httpx").getEffectiveLevel() >= logging.WARNING
    for record in caplog.records:
        assert_no_secret(record.getMessage())
        assert_no_secret(repr(record.__dict__))


# Reading a vehicle

def test_the_v1_sample_reads_as_v1_sent_it():
    assert client.parse_vehicle(SAMPLE) == Vehicle(
        unit_id="23603",
        plate="M761160",
        recorded_at=datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc),
        latitude=8.404284,
        longitude=-83.3368,
        # deviceName, crDateTime and serverDateTime aren't sent (parity)
        additional={"marca": "Suzuki Kingquad 400", "modelo": "Desconocido", "year": "2018", "unitId": "23603",
                    "eventId": "1", "odometer": 1337,
                    "lugar": "0.913 km de Refugio Nacional de Vida Silvestre Osa,Puerto Jiménez,Golfito,Puntarenas"},
    )


@pytest.mark.parametrize("text, expected", [
    ("2022-03-21 22:00:02", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),  # no offset: UTC, as v1
    ("2022-03-21T22:00:02", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),
    ("2022-03-21T22:00:02Z", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),
    ("2022-03-21T16:00:02-06:00", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),  # offset kept
    (" 2022-03-21 22:00:02.500 ", datetime(2022, 3, 21, 22, 0, 2, 500000, tzinfo=timezone.utc)),
    # Read as v1 read them, with pydantic's datetime parser:
    ("2022-03-21T22:00:02+0000", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),  # offset with no colon
    ("2022-03-21T22:00:02.12Z", datetime(2022, 3, 21, 22, 0, 2, 120000, tzinfo=timezone.utc)),
    ("2022-03-21T22:00:02z", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),  # lowercase z, as ISO allows
    (1647900002, datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),  # epoch seconds
    ("1647900002", datetime(2022, 3, 21, 22, 0, 2, tzinfo=timezone.utc)),
    ("0000-00-00 00:00:00", None),  # v1: ValidationError, the job crashed
    ("21/03/2022 22:00", None),
    ("0001-01-01T00:00:00+01:00", None),  # before the first representable UTC time: OverflowError if not caught
    ("", None),
    (None, None),
    (True, None),
    ([2022, 3, 21], None),
])
def test_gps_time(text, expected):
    assert client.parse_time(text) == expected


def test_numbers_may_come_as_numbers_or_text():
    vehicle = client.parse_vehicle({**SAMPLE, "unitId": 23603, "latitude": 8.404284, "longitude": " -83.3368 ",
                                    "year": 2018, "odometer": 1337})
    assert vehicle.unit_id == "23603"
    assert (vehicle.latitude, vehicle.longitude) == (8.404284, -83.3368)
    assert vehicle.additional["year"] == "2018" and vehicle.additional["unitId"] == "23603"
    assert vehicle.additional["odometer"] == 1337


@pytest.mark.parametrize("odometer, expected", [
    ("1337", 1337), (1337, 1337), (1337.0, 1337), ("1527.5", 1527.5), (1527.5, 1527.5),  # v1 crashed on decimals
    ("n/d", "n/d"),
])
def test_odometer(odometer, expected):
    additional = client.parse_vehicle({**SAMPLE, "odometer": odometer}).additional
    assert additional["odometer"] == expected and type(additional["odometer"]) is type(expected)


@pytest.mark.parametrize("change", [
    {"lugar": None}, {"lugar": ""}, {"odometer": None}, {"odometer": float("nan")}, {"marca": None},
    {"eventId": {"nested": 1}},
])
def test_an_optional_field_v1_required_is_left_out_not_fatal(change):
    # v1: lugar or odometer null, ValidationError, the job crashed
    (key, _), = change.items()
    vehicle = client.parse_vehicle({**SAMPLE, **change})
    assert isinstance(vehicle, Vehicle) and key not in vehicle.additional


def test_a_missing_optional_field_is_left_out():
    entry = {key: value for key, value in SAMPLE.items() if key != "lugar"}
    assert "lugar" not in client.parse_vehicle(entry).additional


@pytest.mark.parametrize("plate", [None, "", "  "])
def test_a_vehicle_without_a_plate_has_no_name(plate):
    # v1: plateNumber null, ValidationError, the job crashed
    vehicle = client.parse_vehicle({**SAMPLE, "unitId": "23604", "plateNumber": plate})
    assert vehicle.plate is None and vehicle.unit_id == "23604"


@pytest.mark.parametrize("entry, reason, unit_id", [
    ("23603", NOT_AN_OBJECT, None),
    (None, NOT_AN_OBJECT, None),
    ({**SAMPLE, "unitId": None}, NO_UNIT_ID, None),  # v1: sent with device_id null
    ({key: value for key, value in SAMPLE.items() if key != "unitId"}, NO_UNIT_ID, None),
    ({**SAMPLE, "unitId": " "}, NO_UNIT_ID, None),
    ({**SAMPLE, "unitId": True}, NO_UNIT_ID, None),
    ({**SAMPLE, "gpsDateTime": "0000-00-00 00:00:00"}, BAD_TIME, "23603"),
    ({**SAMPLE, "gpsDateTime": None}, BAD_TIME, "23603"),
    ({**SAMPLE, "latitude": ""}, BAD_POSITION, "23603"),  # v1: ValidationError, the job crashed
    ({**SAMPLE, "longitude": None}, BAD_POSITION, "23603"),
    ({**SAMPLE, "latitude": "N 8.4"}, BAD_POSITION, "23603"),
    ({**SAMPLE, "latitude": "inf"}, BAD_POSITION, "23603"),
    ({**SAMPLE, "latitude": False}, BAD_POSITION, "23603"),
])
def test_an_entry_that_cant_be_placed_is_unreadable(entry, reason, unit_id):
    assert client.parse_vehicle(entry) == Unreadable(reason, unit_id)


@pytest.mark.parametrize("entry, reason", [
    ({**SAMPLE, "latitude": 10 ** 400}, BAD_POSITION),  # too large for a float: OverflowError if not caught
    ({**SAMPLE, "gpsDateTime": "0001-01-01T00:00:00+01:00"}, BAD_TIME),
])
def test_a_value_out_of_range_is_unreadable_not_an_error(entry, reason):
    assert client.parse_vehicle(entry) == Unreadable(reason, "23603")


def test_a_huge_odometer_is_left_out():
    assert "odometer" not in client.parse_vehicle({**SAMPLE, "odometer": 10 ** 400}).additional


@pytest.mark.asyncio
async def test_an_entry_that_cant_be_parsed_at_all_is_unreadable_not_fatal(feed, mocker):
    # Not expected from parse_vehicle, which reads each field leniently; a guard so one entry never fails the fetch.
    read = client.parse_vehicle

    def failing_for_unit_1(entry):
        if entry.get("unitId") == "1":
            raise OverflowError("out of range")
        return read(entry)

    mocker.patch.object(client, "parse_vehicle", side_effect=failing_for_unit_1)
    feed.respond(200, json=[{**SAMPLE, "unitId": "1"}, {**SAMPLE, "unitId": "2"}])
    result = await client.fetch_feed(FEED_URL)
    assert [vehicle.unit_id for vehicle in result.vehicles] == ["2"]
    assert result.unreadable == [Unreadable(client.UNPARSEABLE, None)]


@pytest.mark.asyncio
async def test_a_body_nested_too_deep_is_a_bad_response(feed):
    feed.respond(200, text="[" * 100_000 + "]" * 100_000)
    with pytest.raises(NavsatBadResponseError) as caught:
        await client.fetch_feed(FEED_URL)
    assert str(caught.value) == "NAVSAT sent a response v2 couldn't read: it isn't JSON"
    assert_carries_no_url(caught.value)


@pytest.mark.asyncio
async def test_a_number_too_long_to_read_spoils_only_its_entry(feed):
    # Python won't convert an integer longer than 4300 digits: json.loads would refuse the whole body.
    huge = "9" * 5000
    feed.respond(200, text=f'[{{"unitId": "1", "latitude": {huge}, "longitude": 1, "gpsDateTime": "2022-03-21 '
                           f'22:00:02"}}, {{"unitId": "2", "latitude": 1, "longitude": 1, "gpsDateTime": '
                           f'"2022-03-21 22:00:02", "odometer": {huge}}}]')
    result = await client.fetch_feed(FEED_URL)
    assert [vehicle.unit_id for vehicle in result.vehicles] == ["2"]
    assert "odometer" not in result.vehicles[0].additional
    assert result.unreadable == [Unreadable(client.BAD_POSITION, "1")]


@pytest.mark.asyncio
@pytest.mark.parametrize("token", ["NaN", "Infinity", "-Infinity"])
async def test_a_unit_id_that_isnt_a_number_is_no_unit_id(feed, token):
    # JSON parsers accept these tokens; read as text they'd make every such entry source "nan", merged as one.
    feed.respond(200, text=f'[{{"unitId": {token}, "latitude": 1, "longitude": 1, '
                           f'"gpsDateTime": "2022-03-21 22:00:02"}}]')
    result = await client.fetch_feed(FEED_URL)
    assert result.vehicles == [] and result.unreadable == [Unreadable(NO_UNIT_ID, None)]


@pytest.mark.asyncio
async def test_one_bad_entry_doesnt_stop_the_others(feed):
    feed.respond(200, json=[SAMPLE, {**SAMPLE, "unitId": None}, "junk", {**SAMPLE, "unitId": "23604"}])
    result = await client.fetch_feed(FEED_URL)
    assert [vehicle.unit_id for vehicle in result.vehicles] == ["23603", "23604"]
    assert result.unreadable == [Unreadable(NO_UNIT_ID, None), Unreadable(NOT_AN_OBJECT, None)]
    assert result.entries == 4
