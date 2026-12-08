#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2026 The Synapse Patch Project contributors
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from twisted.internet.defer import ensureDeferred
from twisted.trial import unittest

from synapse.api.auth.base import BaseAuth
from synapse.api.auth.internal import InternalAuth
from synapse.api.auth.mas import MasDelegatedAuth
from synapse.api.errors import (
    AuthError,
    Codes,
    InvalidClientTokenError,
    UserLockedError,
)
from synapse.http.site import parse_query_args_for_upload_preflight


class _PreflightAuth:
    get_user_by_req_for_upload_preflight = (
        BaseAuth.get_user_by_req_for_upload_preflight
    )
    get_access_token_from_request = staticmethod(
        BaseAuth.get_access_token_from_request
    )

    def __init__(self, appservice_requester=None):
        self.appservice_requester = appservice_requester
        self.resolved_token = None

    async def get_appservice_user(self, request, access_token):
        self.resolved_token = access_token
        return self.appservice_requester

    async def get_user_by_access_token_for_upload_preflight(self, token):
        self.resolved_token = token
        return SimpleNamespace(user="resolved-user")


class TestUploadAuthPreflight(unittest.TestCase):
    def test_query_parser_matches_twisted_byte_semantics(self):
        self.assertEqual(
            parse_query_args_for_upload_preflight(
                b"/_matrix/media/v3/upload?access_token=a%2Bb&"
                b"user_id=%40alice%3Aexample.org&empty="
            ),
            {
                b"access_token": [b"a+b"],
                b"user_id": [b"@alice:example.org"],
                b"empty": [b""],
            },
        )

    def test_query_parser_without_query(self):
        self.assertEqual(
            parse_query_args_for_upload_preflight(b"/_matrix/media/v3/upload"),
            {},
        )

    def _request(self, headers):
        request = Mock()
        request.args = None
        request.requestHeaders.getRawHeaders.return_value = headers
        return request

    def test_resolves_appservice_without_mutating_request(self):
        requester = SimpleNamespace(user="puppeted-user")
        auth = _PreflightAuth(appservice_requester=requester)
        request = self._request([b"Bearer appservice-token"])

        result = self.successResultOf(
            ensureDeferred(
                auth.get_user_by_req_for_upload_preflight(
                    request, {b"user_id": [b"@puppet:example.org"]}
                )
            )
        )

        self.assertIs(result, requester)
        self.assertEqual(auth.resolved_token, "appservice-token")
        self.assertIsNone(request.args)
        self.assertNotIn("requester", request.__dict__)

    def test_falls_back_to_read_only_user_token_lookup(self):
        auth = _PreflightAuth()
        request = self._request([b"Bearer user-token"])

        result = self.successResultOf(
            ensureDeferred(
                auth.get_user_by_req_for_upload_preflight(request, {})
            )
        )

        self.assertEqual(result.user, "resolved-user")
        self.assertEqual(auth.resolved_token, "user-token")
        self.assertIsNone(request.args)

    def test_restores_request_args_after_authentication_error(self):
        auth = _PreflightAuth()
        request = self._request([b"Bearer one", b"Bearer two"])

        deferred = ensureDeferred(
            auth.get_user_by_req_for_upload_preflight(request, {})
        )
        self.failureResultOf(deferred)

        self.assertIsNone(request.args)

    def test_authorization_header_and_query_token_conflict_is_rejected(self):
        auth = _PreflightAuth()
        request = self._request([b"Bearer header-token"])

        deferred = ensureDeferred(
            auth.get_user_by_req_for_upload_preflight(
                request, {b"access_token": [b"query-token"]}
            )
        )
        failure = self.failureResultOf(deferred)
        self.assertEqual(failure.type.__name__, "MissingClientTokenError")
        self.assertIsNone(request.args)

    def _run_internal_request_preflight(
        self, requester, *, locked=False, expired=False
    ):
        auth = object.__new__(InternalAuth)
        auth.store = Mock()
        auth.store.get_user_locked_status = AsyncMock(return_value=locked)
        auth._account_validity_handler = Mock()
        auth._account_validity_handler.is_user_expired = AsyncMock(
            return_value=expired
        )
        auth.get_appservice_user = AsyncMock(return_value=None)
        auth.get_user_by_access_token_for_upload_preflight = AsyncMock(
            return_value=requester
        )

        request = Mock()
        request.args = None
        request.requestHeaders.getRawHeaders.return_value = [b"Bearer token"]

        deferred = ensureDeferred(
            auth.get_user_by_req_for_upload_preflight(request, {})
        )
        return auth, request, deferred

    def test_internal_preflight_rejects_locked_account(self):
        requester = SimpleNamespace(
            user=SimpleNamespace(to_string=lambda: "@alice:example.org"),
            app_service_id=None,
            is_guest=False,
        )
        auth, request, deferred = self._run_internal_request_preflight(
            requester, locked=True
        )

        failure = self.failureResultOf(deferred)
        self.assertIs(failure.type, UserLockedError)
        auth._account_validity_handler.is_user_expired.assert_not_awaited()
        self.assertIsNone(request.args)

    def test_internal_preflight_rejects_expired_account(self):
        requester = SimpleNamespace(
            user=SimpleNamespace(to_string=lambda: "@alice:example.org"),
            app_service_id=None,
            is_guest=False,
        )
        auth, request, deferred = self._run_internal_request_preflight(
            requester, expired=True
        )

        failure = self.failureResultOf(deferred)
        self.assertIs(failure.type, AuthError)
        self.assertEqual(failure.value.errcode, Codes.EXPIRED_ACCOUNT)
        self.assertIsNone(request.args)

    def test_internal_preflight_rejects_guest(self):
        requester = SimpleNamespace(
            user=SimpleNamespace(to_string=lambda: "@guest:example.org"),
            app_service_id=None,
            is_guest=True,
        )
        auth, request, deferred = self._run_internal_request_preflight(requester)

        failure = self.failureResultOf(deferred)
        self.assertIs(failure.type, AuthError)
        self.assertEqual(failure.value.errcode, Codes.GUEST_ACCESS_FORBIDDEN)
        self.assertIsNone(request.args)

    def test_internal_preflight_preserves_appservice_account_exemptions(self):
        requester = SimpleNamespace(
            user=SimpleNamespace(to_string=lambda: "@puppet:example.org"),
            app_service_id="appservice",
            is_guest=False,
        )
        auth, request, deferred = self._run_internal_request_preflight(
            requester, locked=True, expired=True
        )

        self.assertIs(self.successResultOf(deferred), requester)
        auth.store.get_user_locked_status.assert_not_awaited()
        auth._account_validity_handler.is_user_expired.assert_not_awaited()
        self.assertIsNone(request.args)

    def test_internal_preflight_does_not_mark_token_used(self):
        auth = object.__new__(InternalAuth)
        auth.store = Mock()
        auth.store.get_user_by_access_token = AsyncMock(
            return_value=SimpleNamespace(
                valid_until_ms=None,
                user_id="@alice:example.org",
                token_id=17,
                is_guest=False,
                shadow_banned=False,
                device_id="DEVICE",
                token_owner="@alice:example.org",
            )
        )
        auth.store.mark_access_token_as_used = AsyncMock()
        auth.clock = Mock()
        auth.clock.time_msec.return_value = 1000

        requester = self.successResultOf(
            ensureDeferred(
                auth.get_user_by_access_token_for_upload_preflight("opaque-token")
            )
        )

        self.assertEqual(requester.user.to_string(), "@alice:example.org")
        auth.store.get_user_by_access_token.assert_awaited_once_with("opaque-token")
        auth.store.mark_access_token_as_used.assert_not_awaited()

    def test_internal_preflight_rejects_expired_token_without_marking_it(self):
        auth = object.__new__(InternalAuth)
        auth.store = Mock()
        auth.store.get_user_by_access_token = AsyncMock(
            return_value=SimpleNamespace(
                valid_until_ms=999,
                user_id="@alice:example.org",
                token_id=19,
                is_guest=False,
                shadow_banned=False,
                device_id="DEVICE",
                token_owner="@alice:example.org",
            )
        )
        auth.store.mark_access_token_as_used = AsyncMock()
        auth.clock = Mock()
        auth.clock.time_msec.return_value = 1000

        deferred = ensureDeferred(
            auth.get_user_by_access_token_for_upload_preflight("expired-token")
        )
        failure = self.failureResultOf(deferred)
        self.assertIs(failure.type, InvalidClientTokenError)
        auth.store.mark_access_token_as_used.assert_not_awaited()

    def test_guest_macaroon_preflight_does_not_mark_token_used(self):
        auth = object.__new__(InternalAuth)
        auth.store = Mock()
        auth.store.get_user_by_access_token = AsyncMock(return_value=None)
        auth.store.get_user_by_id = AsyncMock(
            return_value=SimpleNamespace(is_guest=True)
        )
        auth.store.mark_access_token_as_used = AsyncMock()
        auth._macaroon_generator = Mock()
        auth._macaroon_generator.verify_guest_token.return_value = (
            "@guest:example.org"
        )

        requester = self.successResultOf(
            ensureDeferred(
                auth.get_user_by_access_token_for_upload_preflight("guest-token")
            )
        )

        self.assertTrue(requester.is_guest)
        self.assertEqual(requester.user.to_string(), "@guest:example.org")
        auth.store.mark_access_token_as_used.assert_not_awaited()

    def test_mas_preflight_uses_normal_introspection_path(self):
        auth = object.__new__(MasDelegatedAuth)
        requester = object()
        auth.get_user_by_access_token = AsyncMock(return_value=requester)

        result = self.successResultOf(
            ensureDeferred(
                auth.get_user_by_access_token_for_upload_preflight("mas-token")
            )
        )

        self.assertIs(result, requester)
        auth.get_user_by_access_token.assert_awaited_once_with(
            token="mas-token", allow_expired=False
        )

    def test_normal_internal_auth_still_marks_token_used(self):
        auth = object.__new__(InternalAuth)
        auth.store = Mock()
        auth.store.get_user_by_access_token = AsyncMock(
            return_value=SimpleNamespace(
                valid_until_ms=None,
                user_id="@alice:example.org",
                token_id=18,
                is_guest=False,
                shadow_banned=False,
                device_id="DEVICE",
                token_owner="@alice:example.org",
            )
        )
        auth.store.mark_access_token_as_used = AsyncMock()
        auth.clock = Mock()
        auth.clock.time_msec.return_value = 1000

        self.successResultOf(
            ensureDeferred(auth.get_user_by_access_token("opaque-token"))
        )

        auth.store.mark_access_token_as_used.assert_awaited_once_with(18)
