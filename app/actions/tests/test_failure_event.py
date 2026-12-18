"""The runner's failure event for a failing pull holds no part of the feed URL.

The template masks userinfo and secret-looking query parameters only (app/services/redaction.py), while the
feed URL's credentials are path segments. The runner adds request_url, request_data and the traceback to the
IntegrationActionFailed event, which the portal's activity log shows (plan.md section 0).
"""
import copy
import json
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
import stamina
from gundi_core.events import IntegrationActionFailed
from gundi_core.schemas.v2 import Integration

from app.actions import handlers
from app.services import action_runner
from .test_pull import FEED_URL, InMemoryState, SECRETS


@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def navsat_integration(integration_v2_as_dict):
    data = copy.deepcopy(integration_v2_as_dict)
    for configuration in data["configurations"]:
        if configuration["action"]["value"] == "auth":
            configuration["data"] = {"feed_url": FEED_URL}
        if configuration["action"]["value"] == "pull_observations":
            configuration["data"] = {"subject_type": "truck"}
    return Integration.parse_obj(data)


@pytest.fixture
def published(mocker, navsat_integration):
    manager = mocker.MagicMock()
    manager.get_integration_details = AsyncMock(return_value=navsat_integration)
    manager.get_action_configuration = AsyncMock(return_value=next(
        c for c in navsat_integration.configurations if c.action.value == "pull_observations"))
    mocker.patch.object(action_runner, "config_manager", manager)
    mocker.patch.object(handlers, "state_manager", InMemoryState())
    publish = AsyncMock()
    mocker.patch.object(action_runner, "publish_event", publish)
    mocker.patch("app.services.activity_logger.publish_event", publish)
    return publish


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    httpx.Response(403, text=f"denied: {FEED_URL}"),
    httpx.Response(500, text=f"error at {FEED_URL}"),
    httpx.ConnectError(f"can't connect to {FEED_URL}"),
    httpx.ReadTimeout(f"timed out reading {FEED_URL}"),
    httpx.Response(200, text=f"<html>{FEED_URL}</html>"),
])
async def test_a_failure_doesnt_publish_the_feed_url(published, navsat_integration, answer):
    with respx.mock(assert_all_called=False) as mock:
        mock.get(FEED_URL).mock(side_effect=lambda request: _raise_or_return(answer))
        await action_runner.execute_action(integration_id=str(navsat_integration.id),
                                           action_id="pull_observations", triggered_by="manual")
    failed = [call.kwargs["event"] for call in published.call_args_list
              if isinstance(call.kwargs.get("event"), IntegrationActionFailed)]
    # The @activity_logger decorator and the runner each publish one (template behaviour).
    assert failed
    assert any(event.payload.error_traceback for event in failed)  # the runner's
    for event in failed:
        assert event.payload.error
        # The client's errors carry no request, so the runner has none to attach.
        assert not event.payload.request_url and not event.payload.request_data
    every_event = json.dumps([call.kwargs["event"].dict() for call in published.call_args_list], default=str)
    for secret in SECRETS:
        assert secret not in every_event


def _raise_or_return(answer):
    if isinstance(answer, Exception):
        raise answer
    return answer
