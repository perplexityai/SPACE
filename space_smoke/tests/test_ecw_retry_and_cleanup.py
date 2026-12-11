"""Unit tests for ECW create/fork 429 retry, Retry-After parsing, and 4xx cleanup disarming."""

from __future__ import annotations

import io
import unittest
from datetime import UTC, datetime, timedelta
from email.message import Message
from email.utils import format_datetime
from typing import Any, Mapping, cast
from unittest import mock
from urllib.error import HTTPError

import e2b

from space_smoke.adapters import (
    EcwConfig,
    EcwControlPlaneHttpError,
    EcwControlPlaneTransportError,
    _ecw_control_plane_json,
    ecw_error_http_status,
    ecw_error_retry_after,
    parse_retry_after_seconds,
)
from space_smoke.capabilities import EcwCreateAttempt, EcwSandbox, EcwSandboxes, EcwSandboxPages
from space_smoke.runtime import ResourceScope, ScenarioContext, ScenarioTimedOut
from space_smoke.services import (
    SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS,
    SANDBOX_RATE_LIMIT_MAX_RETRIES,
    _ScenarioSandboxes,
)


def _http_error(status: int, *, retry_after: str | None = None, body: bytes = b"") -> HTTPError:
    headers = Message()
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return HTTPError("https://api.example.test/sandboxes", status, "err", headers, io.BytesIO(body))


class _FakeSandbox:
    def __init__(
        self,
        sandbox_id: str,
        trace: list[str],
        fork_outcomes: list[Any] | None = None,
    ) -> None:
        self.sandbox_id = sandbox_id
        self._trace = trace
        self._fork_outcomes = list(fork_outcomes or [])

    def kill(self) -> None:
        self._trace.append(f"kill:{self.sandbox_id}")

    def fork_response(
        self, *, timeout: int, idempotency_key: str | None = None
    ) -> Mapping[str, Any]:
        self._trace.append(f"fork:{idempotency_key}")
        if not self._fork_outcomes:
            return {"sandboxID": "child-default"}
        outcome = self._fork_outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def delete_forked(self, child_id: str) -> None:
        self._trace.append(f"delete_forked:{child_id}")


class _FakeEcw:
    def __init__(self, trace: list[str], create_outcomes: list[Any]) -> None:
        self._trace = trace
        self._create_outcomes = list(create_outcomes)

    def create(self, **kwargs: Any) -> EcwSandbox:
        self._trace.append("ecw.create")
        outcome = self._create_outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def attempt_create(self, **kwargs: Any) -> EcwCreateAttempt:
        self._trace.append("ecw.attempt_create")
        return EcwCreateAttempt(429, "rate limited", None)

    def attach_fork(self, response: Mapping[str, Any]) -> EcwSandbox:
        child_id = str(response["sandboxID"])
        self._trace.append(f"ecw.attach_fork:{child_id}")
        return cast(EcwSandbox, _FakeSandbox(child_id, self._trace))

    def kill_matching(self, metadata: Mapping[str, str]) -> None:
        self._trace.append(f"ecw.kill_matching:{metadata['space_smoke_instance']}")

    def list_pages(self, metadata: Mapping[str, str], *, limit: int, max_pages: int) -> EcwSandboxPages:
        return EcwSandboxPages((), False)


def _make_sandboxes(
    trace: list[str],
    create_outcomes: list[Any],
) -> tuple[_ScenarioSandboxes, ScenarioContext]:
    context = ScenarioContext(ResourceScope(), {})
    sandboxes = _ScenarioSandboxes(
        context=context,
        ecw=cast(EcwSandboxes, _FakeEcw(trace, create_outcomes)),
        scenario_id="ecw.test",
        template="base",
        timeout=300,
        lifecycle=None,
        allow_internet_access=None,
        network=None,
    )
    return sandboxes, context


class EcwErrorMetadataTests(unittest.TestCase):
    def test_status_extraction_covers_sdk_and_control_plane_errors(self) -> None:
        cases = [
            (EcwControlPlaneHttpError("POST", "/sandboxes/x/fork", 412, "precondition"), 412),
            (_http_error(429, retry_after="3"), 429),
            (e2b.RateLimitException("try again"), 429),
            (e2b.AuthenticationException("bad key"), 401),
            (e2b.NotFoundException("missing"), 404),
            (e2b.InvalidArgumentException("bad arg"), 400),
            (e2b.SandboxException("409: conflict"), 409),
            (e2b.SandboxException("503: unavailable"), 503),
            (e2b.TimeoutException("408: timed out"), None),
            (TimeoutError("timed out"), None),
            (RuntimeError("boom"), None),
        ]
        for error, expected in cases:
            with self.subTest(error=error):
                self.assertEqual(ecw_error_http_status(error), expected)

    def test_retry_after_parsing_handles_delta_http_date_and_invalid_values(self) -> None:
        future = format_datetime(datetime.now(UTC) + timedelta(seconds=12), usegmt=True)
        self.assertEqual(parse_retry_after_seconds("5"), 5.0)
        self.assertEqual(parse_retry_after_seconds(" 2.5 "), 2.5)
        self.assertEqual(parse_retry_after_seconds("-3"), 0.0)
        self.assertIsNone(parse_retry_after_seconds("not-a-date"))
        self.assertIsNone(parse_retry_after_seconds("nan"))
        self.assertIsNone(parse_retry_after_seconds("inf"))
        parsed_date = parse_retry_after_seconds(future)
        self.assertIsNotNone(parsed_date)
        assert parsed_date is not None
        self.assertGreater(parsed_date, 0.0)
        self.assertLessEqual(parsed_date, 15.0)

    def test_control_plane_json_attaches_retry_after_header_to_http_error(self) -> None:
        config = EcwConfig(api_url="https://api.example.test", api_key="key", domain=None)
        with (
            mock.patch(
                "space_smoke.adapters.urlopen",
                side_effect=_http_error(429, retry_after="7", body=b"rate limited"),
            ),
            self.assertRaises(EcwControlPlaneHttpError) as caught,
        ):
            _ecw_control_plane_json(
                config,
                "POST",
                "/sandboxes/sbx-1/fork",
                body={"count": 1},
                idempotency_key="k1",
                expected_status=201,
                timeout=5.0,
            )
        self.assertEqual(caught.exception.status, 429)
        self.assertEqual(caught.exception.retry_after, "7")
        self.assertEqual(ecw_error_retry_after(caught.exception), 7.0)


class EcwCreateRetryAndCleanupTests(unittest.TestCase):
    def test_create_retries_429_with_bounded_backoff_and_succeeds(self) -> None:
        trace: list[str] = []
        created = _FakeSandbox("sbx-1", trace)
        sandboxes, context = _make_sandboxes(
            trace,
            [
                e2b.RateLimitException("429: Rate limit exceeded"),
                _http_error(429, retry_after="4"),
                _http_error(429, retry_after="999"),
                created,
            ],
        )

        with (
            mock.patch("space_smoke.services.random.uniform", return_value=0.0),
            mock.patch("space_smoke.services.time.sleep") as sleep,
        ):
            sandbox = sandboxes.create()

        self.assertIs(sandbox, created)
        self.assertEqual(
            [call.args[0] for call in sleep.call_args_list],
            [1.0, 4.0, SANDBOX_RATE_LIMIT_MAX_DELAY_SECONDS],
        )
        failures = context.scope.close()
        self.assertEqual(failures, ())
        self.assertIn("kill:sbx-1", trace)
        self.assertFalse(any(item.startswith("ecw.kill_matching:") for item in trace))

    def test_create_exhausted_429_disarms_orphan_cleanup(self) -> None:
        trace: list[str] = []
        outcomes = [
            e2b.RateLimitException("429: Rate limit exceeded")
            for _ in range(SANDBOX_RATE_LIMIT_MAX_RETRIES + 1)
        ]
        sandboxes, context = _make_sandboxes(trace, outcomes)

        with (
            mock.patch("space_smoke.services.random.uniform", return_value=0.0),
            mock.patch("space_smoke.services.time.sleep") as sleep,
            self.assertRaises(e2b.RateLimitException),
        ):
            sandboxes.create()

        self.assertEqual(trace.count("ecw.create"), SANDBOX_RATE_LIMIT_MAX_RETRIES + 1)
        self.assertEqual(sleep.call_count, SANDBOX_RATE_LIMIT_MAX_RETRIES)
        self.assertEqual(context.scope.close(), ())
        self.assertFalse(any(item.startswith("ecw.kill_matching:") for item in trace))

    def test_create_opt_out_does_not_retry_429_and_disarms_cleanup(self) -> None:
        trace: list[str] = []
        sandboxes, context = _make_sandboxes(trace, [e2b.RateLimitException("429: limited")])

        with (
            mock.patch("space_smoke.services.time.sleep") as sleep,
            self.assertRaises(e2b.RateLimitException),
        ):
            sandboxes.create(retry_rate_limit=False)

        sleep.assert_not_called()
        self.assertEqual(trace.count("ecw.create"), 1)
        self.assertEqual(context.scope.close(), ())
        self.assertFalse(any(item.startswith("ecw.kill_matching:") for item in trace))

    def test_attempt_create_preserves_429_without_retry_and_disarms_cleanup(self) -> None:
        trace: list[str] = []
        sandboxes, context = _make_sandboxes(trace, [])

        with mock.patch("space_smoke.services.time.sleep") as sleep:
            observed = sandboxes.attempt_create()

        self.assertEqual(observed.status_code, 429)
        sleep.assert_not_called()
        self.assertEqual(context.scope.close(), ())
        self.assertFalse(any(item.startswith("ecw.kill_matching:") for item in trace))

    def test_create_cleanup_disarming_matrix_4xx_vs_5xx_and_timeouts(self) -> None:
        cases: list[tuple[Exception, bool]] = [
            (e2b.InvalidArgumentException("400: invalid"), False),
            (e2b.AuthenticationException("401: unauthorized"), False),
            (e2b.SandboxException("403: forbidden"), False),
            (e2b.NotFoundException("404: missing"), False),
            (e2b.SandboxException("409: conflict"), False),
            (e2b.SandboxException("412: precondition"), False),
            (e2b.SandboxException("422: unprocessable"), False),
            (e2b.SandboxException("408: request timeout"), True),
            (e2b.SandboxException("500: internal"), True),
            (e2b.SandboxException("503: unavailable"), True),
            (e2b.TimeoutException("timed out"), True),
            (TimeoutError("socket timeout"), True),
        ]
        for error, expect_kill_matching in cases:
            with self.subTest(error=error, expect_kill_matching=expect_kill_matching):
                trace: list[str] = []
                sandboxes, context = _make_sandboxes(trace, [error])
                with self.assertRaises(type(error)):
                    sandboxes.create()
                self.assertEqual(context.scope.close(), ())
                ran_reconcile = any(item.startswith("ecw.kill_matching:") for item in trace)
                self.assertEqual(ran_reconcile, expect_kill_matching)


class EcwForkRetryAndCleanupTests(unittest.TestCase):
    def _create_source(
        self, trace: list[str], fork_outcomes: list[Any]
    ) -> tuple[_ScenarioSandboxes, ScenarioContext, EcwSandbox]:
        source = _FakeSandbox("src-1", trace, fork_outcomes=fork_outcomes)
        sandboxes, context = _make_sandboxes(trace, [source])
        return sandboxes, context, sandboxes.create()

    def test_fork_retries_429_with_retry_after_and_cleans_up_child(self) -> None:
        trace: list[str] = []
        sandboxes, context, source = self._create_source(
            trace,
            [
                EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 429, "limit", retry_after="3"),
                EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 429, "limit"),
                {"sandboxID": "child-1"},
            ],
        )

        with (
            mock.patch("space_smoke.services.random.uniform", return_value=0.0),
            mock.patch("space_smoke.services.time.sleep") as sleep,
        ):
            result = sandboxes.fork(source, idempotency_key="fork-key-1")

        self.assertEqual(result.sandbox.sandbox_id, "child-1")
        self.assertEqual(trace.count("fork:fork-key-1"), 3)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [3.0, 2.0])
        self.assertEqual(context.scope.close(), ())
        self.assertIn("delete_forked:child-1", trace)

    def test_fork_exhausted_429_and_opt_out_disarm_cleanup_without_replay(self) -> None:
        for retry_rate_limit, expected_attempts in ((True, SANDBOX_RATE_LIMIT_MAX_RETRIES + 1), (False, 1)):
            with self.subTest(retry_rate_limit=retry_rate_limit):
                trace: list[str] = []
                outcomes = [
                    EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 429, "limit")
                    for _ in range(expected_attempts)
                ]
                sandboxes, context, source = self._create_source(trace, outcomes)
                with (
                    mock.patch("space_smoke.services.random.uniform", return_value=0.0),
                    mock.patch("space_smoke.services.time.sleep") as sleep,
                    self.assertRaises(EcwControlPlaneHttpError),
                ):
                    sandboxes.fork(source, idempotency_key="fork-429", retry_rate_limit=retry_rate_limit)
                self.assertEqual(sleep.call_count, expected_attempts - 1)
                self.assertEqual(context.scope.close(), ())
                # Teardown must not issue an extra replay POST /fork.
                self.assertEqual(trace.count("fork:fork-429"), expected_attempts)

    def test_fork_cleanup_disarming_matrix_4xx_vs_5xx_and_timeouts(self) -> None:
        cases: list[tuple[Exception, bool]] = [
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 400, "bad"), False),
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 409, "conflict"), False),
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 412, "precondition"), False),
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 408, "timeout"), True),
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 500, "internal"), True),
            (EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 503, "unavailable"), True),
            (EcwControlPlaneTransportError("connection reset"), True),
            (TimeoutError("read timed out"), True),
        ]
        for error, expect_replay in cases:
            with self.subTest(error=error, expect_replay=expect_replay):
                trace: list[str] = []
                outcomes: list[Any] = [error, {"sandboxID": "recovered-child"}]
                sandboxes, context, source = self._create_source(trace, outcomes)
                with self.assertRaises(type(error)):
                    sandboxes.fork(source, idempotency_key="fork-key")
                self.assertEqual(context.scope.close(), ())
                self.assertEqual(trace.count("fork:fork-key"), 2 if expect_replay else 1)
                if expect_replay:
                    self.assertIn("delete_forked:recovered-child", trace)
                else:
                    self.assertNotIn("delete_forked:recovered-child", trace)

    def test_timeout_during_429_retry_sleep_disarms_cleanup_for_create_and_fork(self) -> None:
        trace: list[str] = []
        sandboxes, context = _make_sandboxes(trace, [e2b.RateLimitException("429: limited")])
        with (
            mock.patch("space_smoke.services.time.sleep", side_effect=ScenarioTimedOut("deadline")),
            self.assertRaises(ScenarioTimedOut),
        ):
            sandboxes.create()
        self.assertEqual(context.scope.close(), ())
        self.assertFalse(any(item.startswith("ecw.kill_matching:") for item in trace))

        fork_trace: list[str] = []
        fork_sandboxes, fork_context, source = self._create_source(
            fork_trace,
            [EcwControlPlaneHttpError("POST", "/sandboxes/src-1/fork", 429, "limit")],
        )
        with (
            mock.patch("space_smoke.services.time.sleep", side_effect=ScenarioTimedOut("deadline")),
            self.assertRaises(ScenarioTimedOut),
        ):
            fork_sandboxes.fork(source, idempotency_key="fork-sleep-timeout")
        self.assertEqual(fork_context.scope.close(), ())
        self.assertEqual(fork_trace.count("fork:fork-sleep-timeout"), 1)


if __name__ == "__main__":
    unittest.main()
