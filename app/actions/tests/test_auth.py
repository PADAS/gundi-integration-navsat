"""Tests for the Authentication action (the portal's connection test) and the auth settings."""
import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pydantic
import pytest
import respx

from app import settings
from app.actions import handlers
from app.actions.configurations import AuthenticateConfig
from app.services.activity_logger import ephemeral_run
from app.services.errors import IntegrationBadResponseError, IntegrationConnectionError, IntegrationRateLimitError

FEED_URL = "https://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos"
SECRETS = ("ACCOUNT0", "K3Y0", "/ws/feed/")
VEHICLE = {"unitId": "23603", "plateNumber": "M761160", "gpsDateTime": "2022-03-21 22:00:02",
           "latitude": "8.404284", "longitude": "-83.3368"}


def assert_no_secret(text):
    for secret in SECRETS:
        assert secret not in str(text)


@pytest.fixture
def feed():
    with respx.mock(assert_all_called=False) as mock:
        yield mock.get(FEED_URL)


async def auth(feed_url=FEED_URL):
    integration = SimpleNamespace(id=uuid.uuid4(), base_url="", configurations=[])
    return await handlers.action_auth(integration=integration,
                                      action_config=AuthenticateConfig(feed_url=feed_url))


@pytest.mark.asyncio
async def test_a_feed_that_answers_with_vehicles_is_valid(feed):
    feed.respond(200, json=[VEHICLE, {**VEHICLE, "unitId": None}])
    assert await auth() == {"valid_credentials": True, "vehicles": 2}


@pytest.mark.asyncio
async def test_an_empty_feed_is_valid(feed):
    feed.respond(200, json=[])
    assert await auth() == {"valid_credentials": True, "vehicles": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("response, error", [
    (httpx.Response(403), "NAVSAT refused the feed URL (HTTP 403)"),
    (httpx.Response(404), "NAVSAT refused the feed URL (HTTP 404)"),
    (httpx.Response(200, text="<html>login</html>"), "NAVSAT sent a response v2 couldn't read: it isn't JSON"),
    (httpx.Response(200, json={"error": "invalid key"}), "NAVSAT sent a response v2 couldn't read"),
    (httpx.Response(400), "NAVSAT didn't accept the request (HTTP 400)"),
])
async def test_a_refused_or_unreadable_feed_is_invalid(feed, response, error):
    feed.mock(return_value=response)
    result = await auth()
    assert result["valid_credentials"] is False
    assert result["error"].startswith(error)
    assert_no_secret(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("response, error_type", [
    (httpx.ConnectError("down"), IntegrationConnectionError),
    (httpx.ReadTimeout("slow"), IntegrationConnectionError),
    (httpx.Response(500), IntegrationBadResponseError),
    (httpx.Response(429), IntegrationRateLimitError),
])
async def test_when_navsat_cant_say_the_test_fails_rather_than_call_the_url_invalid(feed, response, error_type):
    feed.side_effect = [response]
    with pytest.raises(error_type) as caught:
        await auth()
    assert feed.call_count == 1  # no retries in a connection test
    assert_no_secret(caught.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("url, error", [
    ("http://ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos", "must be a full address starting with https://"),
    ("ws.navsat.example/ws/feed/ACCOUNT0/K3Y0/12345/0/todos", "must be a full address starting with https://"),
    ("https:///ws/feed/ACCOUNT0/K3Y0", "must be a full address starting with https://"),
    ("https://user:pw@ws.navsat.example/ws/feed/ACCOUNT0/K3Y0", "must not contain a username or password"),
    ("https://ws.navsat.example:port/ws/feed/ACCOUNT0/K3Y0", "has an invalid host or port"),
    ("https://ws.navsat.example:0/ws/feed/ACCOUNT0/K3Y0", "has an invalid host or port"),
    ("https://[ws.navsat/ws/feed/ACCOUNT0/K3Y0", "must be a full address starting with https://"),
])
async def test_a_url_that_cant_be_used_is_invalid_without_a_request(feed, url, error):
    result = await auth(url)
    assert result["valid_credentials"] is False
    assert error in result["error"]
    assert_no_secret(result)
    assert feed.call_count == 0


# The settings

def test_the_feed_url_is_a_masked_secret():
    config = AuthenticateConfig(feed_url=f"  {FEED_URL}\n")
    assert config.feed_url.get_secret_value() == FEED_URL  # trimmed
    assert_no_secret(repr(config))
    assert_no_secret(config.json())
    field = AuthenticateConfig.schema()["properties"]["feed_url"]
    assert field["format"] == "password" and field["writeOnly"] is True
    assert field["title"] == "NAVSAT feed URL"


@pytest.mark.parametrize("value", ["", "   ", None])
def test_the_feed_url_is_required(value):
    with pytest.raises(pydantic.ValidationError):
        AuthenticateConfig(feed_url=value)


@pytest.mark.asyncio
async def test_settings_that_dont_parse_name_the_field_not_the_value():
    integration = SimpleNamespace(id=uuid.uuid4(), configurations=[
        SimpleNamespace(action=SimpleNamespace(value="auth"), data={"feed_url": ["ACCOUNT0", "K3Y0"]})])
    with pytest.raises(handlers.IntegrationConfigurationError) as caught:
        handlers._get_feed_url(integration)
    assert "(feed_url)" in caught.value.message
    assert_no_secret(caught.value)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


def test_a_connection_without_auth_settings_says_so():
    integration = SimpleNamespace(id=uuid.uuid4(), configurations=[])
    with pytest.raises(handlers.IntegrationConfigurationError, match="has no NAVSAT feed URL"):
        handlers._get_feed_url(integration)


# Test Connection: the feed URL gets the runner's outbound URL policy for drafts (as Bidtrack, Mireo, Wells Fargo)

@pytest.fixture
def draft_run():
    """Run the handler as the runner does for a draft (ephemeral) integration."""
    token = ephemeral_run.set(True)
    yield
    ephemeral_run.reset(token)


@pytest.fixture
def url_policy_on(mocker):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", True)
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", [])


def resolve(mocker, addresses):
    """Resolve each host to its address: {host: address}."""
    async def lookup(host):
        return [addresses[host]]
    return mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(side_effect=lookup))


@pytest.mark.asyncio
async def test_draft_auth_refuses_a_feed_url_on_a_private_address(mocker, draft_run, url_policy_on):
    resolve(mocker, {"ws.navsat.example": "169.254.169.254"})
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().respond(200, json=[VEHICLE])
        result = await auth()
    assert result["valid_credentials"] is False
    assert "NAVSAT feed URL" in result["error"] and "private or reserved" in result["error"]
    assert_no_secret(result)  # the host only, never the path
    assert not anything.called


@pytest.mark.asyncio
async def test_draft_auth_refuses_a_feed_url_outside_the_allowlist(mocker, draft_run, url_policy_on):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_ALLOWLIST", ["ws.navsat.co.cr"])
    resolve(mocker, {"ws.navsat.example": "93.184.216.34"})
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().respond(200, json=[VEHICLE])
        result = await auth()
    assert result["valid_credentials"] is False and "allowlist" in result["error"]
    assert not anything.called


@pytest.mark.asyncio
async def test_draft_auth_reads_a_feed_url_the_policy_allows(mocker, draft_run, url_policy_on, feed):
    resolve(mocker, {"ws.navsat.example": "93.184.216.34"})
    feed.respond(200, json=[VEHICLE])
    assert await auth() == {"valid_credentials": True, "vehicles": 1}


@pytest.mark.asyncio
async def test_draft_auth_checks_each_redirect_before_following_it(mocker, draft_run, url_policy_on):
    resolve(mocker, {"ws.navsat.example": "93.184.216.34", "internal.example": "10.0.0.5"})
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).respond(302, headers={"location": "https://internal.example/ws/feed/ACCOUNT0/K3Y0"})
        internal = mock.route(host="internal.example").respond(200, json=[VEHICLE])
        result = await auth()
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert_no_secret(result)
    assert not internal.called


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [OSError("Name or service not known"), asyncio.TimeoutError()])
@pytest.mark.parametrize("hop", ["feed URL", "redirect"])
async def test_a_host_that_cant_be_resolved_is_unreachable_not_an_invalid_url(mocker, draft_run, url_policy_on,
                                                                              failure, hop):
    # A DNS lookup that fails or times out says nothing about the URL: reported as NAVSAT unreachable, as when
    # httpx's own lookup fails and as the pull does, not as invalid credentials (/code-review on #1).
    hosts = {"ws.navsat.example": failure} if hop == "feed URL" else {"ws.navsat.example": "93.184.216.34",
                                                                      "other.example": failure}

    async def lookup(host):
        if isinstance(hosts[host], BaseException):
            raise hosts[host]
        return [hosts[host]]
    mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(side_effect=lookup))
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).respond(302, headers={"location": "https://other.example/ws/feed/ACCOUNT0/K3Y0"})
        other = mock.route(host="other.example").respond(200, json=[VEHICLE])
        with pytest.raises(IntegrationConnectionError) as caught:
            await auth()
    assert caught.value.message == "NAVSAT couldn't be reached"
    assert not other.called


@pytest.mark.asyncio
@pytest.mark.parametrize("is_draft", [True, False])
async def test_the_feed_url_isnt_checked_with_the_policy_off(mocker, feed, is_draft):
    mocker.patch.object(settings, "EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES", False)
    resolver = resolve(mocker, {"ws.navsat.example": "169.254.169.254"})
    feed.respond(200, json=[VEHICLE])
    token = ephemeral_run.set(is_draft)
    try:
        result = await auth()
    finally:
        ephemeral_run.reset(token)
    assert result == {"valid_credentials": True, "vehicles": 1}
    assert not resolver.called


# A saved connection's Test Connection can carry a feed URL in the request too (the runner merges the request's
# config_overrides into the auth settings), so it gets the same policy (Chris's review on #1).

@pytest.mark.asyncio
async def test_a_saved_connections_test_refuses_a_feed_url_on_a_private_address(mocker, url_policy_on):
    resolve(mocker, {"kubernetes.default.svc": "10.96.0.1"})
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().respond(200, json=[VEHICLE])
        result = await auth("https://kubernetes.default.svc/ws/feed/ACCOUNT0/K3Y0/12345/0/todos")
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert_no_secret(result)
    assert not anything.called


@pytest.mark.asyncio
async def test_a_saved_connections_test_checks_each_redirect_before_following_it(mocker, url_policy_on):
    resolve(mocker, {"ws.navsat.example": "93.184.216.34", "internal.example": "10.0.0.5"})
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).respond(302, headers={"location": "https://internal.example/ws/feed/ACCOUNT0/K3Y0"})
        internal = mock.route(host="internal.example").respond(200, json=[VEHICLE])
        result = await auth()
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert not internal.called


@pytest.mark.asyncio
async def test_a_saved_connections_test_reads_a_feed_url_the_policy_allows(mocker, url_policy_on, feed):
    resolve(mocker, {"ws.navsat.example": "93.184.216.34"})
    feed.respond(200, json=[VEHICLE])
    assert await auth() == {"valid_credentials": True, "vehicles": 1}


@pytest.mark.asyncio
async def test_saved_test_connection_through_the_runner_refuses_an_overridden_private_feed_url(mocker, url_policy_on):
    """End to end through the runner's saved-connection path, with the feed URL in config_overrides."""
    from app.services import action_runner
    resolve(mocker, {"kubernetes.default.svc": "10.96.0.1"})
    mocker.patch.object(action_runner, "publish_event", AsyncMock())
    saved = SimpleNamespace(id=uuid.uuid4(), base_url="", type=SimpleNamespace(value="navsat"),
                            configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"),
                                                            data={"feed_url": FEED_URL})])
    mocker.patch.object(action_runner, "config_manager", SimpleNamespace(
        get_integration_details=AsyncMock(return_value=saved),
        get_action_configuration=AsyncMock(return_value=saved.configurations[0])))
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().respond(200, json=[VEHICLE])
        result = await action_runner.execute_action(
            integration_id=str(saved.id), action_id="auth",
            config_overrides={"feed_url": "https://kubernetes.default.svc/x"})
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert not anything.called


@pytest.mark.asyncio
async def test_draft_test_connection_through_the_runner_refuses_a_private_feed_url(mocker, url_policy_on):
    """End to end through the runner's draft path, so a template change in how the draft flag reaches the action
    is caught."""
    from app.api_schemas import IntegrationState
    from app.services import action_runner
    resolve(mocker, {"ws.navsat.example": "169.254.169.254"})
    mocker.patch.object(action_runner, "publish_event", AsyncMock())
    draft = IntegrationState(type_value="navsat", configurations=[
        {"action_value": "auth", "data": {"feed_url": FEED_URL}}])
    with respx.mock(assert_all_called=False) as mock:
        anything = mock.route().respond(200, json=[VEHICLE])
        result = await action_runner.execute_action(integration_id=None, action_id="auth", integration_state=draft)
    assert result["valid_credentials"] is False and "private or reserved" in result["error"]
    assert_no_secret(result)
    assert not anything.called


@pytest.mark.asyncio
async def test_a_feed_that_trickles_is_cut_off(mocker):
    # httpx's read timeout is per read: a draft URL serving a byte at a time would hold the action to its limit.
    import asyncio
    mocker.patch.object(handlers, "FETCH_TIMEOUT_SECONDS", 0.05)

    async def trickle(*args, **kwargs):
        await asyncio.sleep(5)

    mocker.patch.object(handlers.client, "fetch_feed", side_effect=trickle)
    with pytest.raises(IntegrationConnectionError) as caught:
        await asyncio.wait_for(auth(), 1)
    assert "NAVSAT didn't answer in time" in str(caught.value)
