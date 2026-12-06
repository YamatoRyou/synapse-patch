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

from unittest.mock import AsyncMock, patch

from twisted.internet.address import IPv6Address
from twisted.internet.defer import Deferred
from twisted.internet.error import ConnectionDone
from twisted.internet.testing import MemoryReactor, StringTransport
from twisted.python.failure import Failure

from synapse.app.homeserver import SynapseHomeServer
from synapse.config.repository import MediaUploadLimit
from synapse.http.site import StagedUploadFile
from synapse.server import HomeServer
from synapse.types import UserID, create_requester
from synapse.util.clock import Clock

from tests.unittest import HomeserverTestCase


class _UploadAdmissionTestCaseBase(HomeserverTestCase):
    """Shared homeserver and wire helpers for upload admission tests."""

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        return self.setup_test_homeserver(homeserver_to_use=SynapseHomeServer)

    def default_config(self):
        config = super().default_config()

        # The default HomeserverTestCase listener has no named resources.
        # Upload admission tests need the real client resource tree, which
        # also registers the media upload endpoints.
        listeners = config.get("listeners", [])
        if len(listeners) != 1 or listeners[0].get("type") != "http":
            raise AssertionError(
                f"Unexpected test listener configuration: {listeners!r}"
            )

        listener = dict(listeners[0])
        listener["resources"] = [{"names": ["client"]}]
        config["listeners"] = [listener]

        return config

    def _response_statuses(self, response: bytes) -> list[int]:
        statuses = []
        for line in response.splitlines():
            if line.startswith(b"HTTP/1."):
                fields = line.split(b" ", 2)
                if len(fields) >= 2 and fields[1].isdigit():
                    statuses.append(int(fields[1]))
            elif line.startswith(b"(no clientproto yet) "):
                fields = line.split(b" ", 4)
                if len(fields) >= 4 and fields[3].isdigit():
                    statuses.append(int(fields[3]))
        return statuses

    def _assert_response_status(self, response: bytes, expected: int) -> None:
        self.assertIn(expected, self._response_statuses(response), repr(response))

    def _connect(self):
        self.hs.start_listening()
        _port, factory, _backlog, _interface = self.reactor.tcpServers[0]
        protocol = factory.buildProtocol(IPv6Address("TCP", "::1", 2345))
        assert protocol is not None
        transport = StringTransport()
        protocol.makeConnection(transport)
        self._last_test_transport = transport
        return protocol, transport

    def _send(self, wire: bytes):
        protocol, transport = self._connect()
        protocol.dataReceived(wire)
        return protocol, transport

    def assertTrue(self, expr, msg=None):
        if not expr:
            transport = getattr(self, "_last_test_transport", None)
            if transport is not None:
                response = transport.value()
                diagnostic = f"Actual HTTP response: {response!r}"
                msg = f"{msg}; {diagnostic}" if msg else diagnostic
        return super().assertTrue(expr, msg)

    def _assert_no_staged_body(self, request) -> None:
        # Twisted creates a default content file for every Request, so checking
        # hasattr(request, "content") does not tell us whether upload staging
        # was enabled or whether body bytes were stored.
        self.assertNotIsInstance(
            request.content,
            StagedUploadFile,
        )
        if request.content is not None:
            self.assertEqual(request.content.tell(), 0)


class UploadAdmissionHTTPTestCase(_UploadAdmissionTestCaseBase):
    """Wire-level checks that rejected uploads never reach request-body storage."""

    def test_missing_token_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 401)
        request = protocol.requests[-1]
        self._assert_no_staged_body(request)

    def test_expect_continue_is_not_sent_before_authentication(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Expect: 100-continue\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self.assertNotIn(b"100 Continue", response)
        self._assert_response_status(response, 401)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_missing_content_length_is_rejected_before_authentication(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self._assert_response_status(response, 411)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_chunked_upload_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self._assert_response_status(response, 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_duplicate_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 4\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_invalid_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: four\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_signed_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: +4\r\n"
            b"\r\n"
            b"body"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_negative_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: -1\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_comma_separated_content_length_is_rejected(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 1, 1\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_content_length_with_transfer_encoding_is_rejected(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 4\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 400)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_unsupported_expect_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Expect: 100-continue, something-else\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self._assert_response_status(response, 417)
        self.assertNotIn(b"100 Continue", response)
        self._assert_no_staged_body(protocol.requests[-1])


    def test_single_file_limit_is_checked_before_authentication(self) -> None:
        too_large = self.hs.config.media.max_upload_size + 1
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: "
            + str(too_large).encode("ascii")
            + b"\r\n\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self._assert_response_status(response, 413)
        self._assert_no_staged_body(protocol.requests[-1])

class UploadAdmissionAcceptedHTTPTestCase(_UploadAdmissionTestCaseBase):
    """An authenticated request is resumed only after the admission succeeds."""

    hijack_auth = False

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        # MAS owns registration and login in the target deployment, and the
        # public Synapse registration endpoint is intentionally unavailable.
        # Create only the local database identity needed by media storage, then
        # stub the token-resolution boundary with a MAS-introspected requester.
        self.user_id = f"@upload-user:{hs.hostname}"
        self.get_success(
            hs.get_datastores().main.register_user(
                user_id=self.user_id,
                create_profile_with_displayname="upload-user",
                approved=True,
            )
        )
        self.access_token = "test-mas-access-token"
        self.requester = create_requester(UserID.from_string(self.user_id))
        auth = hs.get_auth()
        auth.get_user_by_access_token_for_upload_preflight = AsyncMock(
            return_value=self.requester
        )
        auth.get_user_by_req = AsyncMock(return_value=self.requester)

    def _begin_upload_with_pending_reservation(self, failure=None):
        store = self.hs.get_datastores().main
        started = Deferred()
        finish = Deferred()
        captured = {}
        original_reserve = store.reserve_local_media_upload

        async def delayed_reserve(**kwargs):
            captured.update(kwargs)
            if not started.called:
                started.callback(None)
            await finish
            if failure is not None:
                raise failure
            return await original_reserve(**kwargs)

        patcher = patch.object(
            store,
            "reserve_local_media_upload",
            new=delayed_reserve,
        )
        patcher.start()

        protocol, _transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1"
            + bytes((13, 10))
            + b"Connection: close"
            + bytes((13, 10))
            + b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + bytes((13, 10))
            + b"Content-Type: text/plain"
            + bytes((13, 10))
            + b"Content-Length: 4"
            + bytes((13, 10, 13, 10))
        )

        self.reactor.pump([0.01] * 100)
        self.assertTrue(started.called)
        self.assertIsNotNone(protocol._upload_admission_deferred)
        self.assertIn("reservation_id", captured)

        return protocol, finish, captured, store, patcher

    def test_reservation_success_after_disconnect_is_released(self) -> None:
        protocol, finish, captured, store, patcher = (
            self._begin_upload_with_pending_reservation()
        )
        admission = protocol._upload_admission_deferred

        try:
            protocol.connectionLost(Failure(ConnectionDone()))
            admission.cancel()
            finish.callback(None)
            self.reactor.pump([0.01] * 100)

            state = self.get_success(
                store.db_pool.simple_select_one_onecol(
                    "local_media_upload_reservations",
                    {"reservation_id": captured["reservation_id"]},
                    "state",
                )
            )
            self.assertEqual(state, "released")
        finally:
            patcher.stop()

    def test_reservation_failure_after_disconnect_creates_no_row(self) -> None:
        protocol, finish, captured, store, patcher = (
            self._begin_upload_with_pending_reservation(
                RuntimeError("simulated reservation failure")
            )
        )
        release_calls = []
        protocol._release_upload_reservation_background = (
            lambda reservation_id, user_id: release_calls.append(
                (reservation_id, user_id)
            )
        )

        try:
            protocol.connectionLost(Failure(ConnectionDone()))
            finish.callback(None)
            self.reactor.pump([0.01] * 100)

            self.assertEqual(release_calls, [])
            rows = self.get_success(
                store.db_pool.simple_select_list(
                    "local_media_upload_reservations",
                    {"reservation_id": captured["reservation_id"]},
                    ["state"],
                )
            )
            self.assertEqual(rows, [])
        finally:
            patcher.stop()

    def test_reservation_without_cancellation_is_admitted(self) -> None:
        protocol, finish, captured, store, patcher = (
            self._begin_upload_with_pending_reservation()
        )

        try:
            finish.callback(None)
            self.reactor.pump([0.01] * 100)

            self.assertEqual(protocol._upload_admission_state, "GRANTED")
            state = self.get_success(
                store.db_pool.simple_select_one_onecol(
                    "local_media_upload_reservations",
                    {"reservation_id": captured["reservation_id"]},
                    "state",
                )
            )
            self.assertEqual(state, "reserved")

            protocol.connectionLost(Failure(ConnectionDone()))
            self.reactor.pump([0.01] * 100)

            state = self.get_success(
                store.db_pool.simple_select_one_onecol(
                    "local_media_upload_reservations",
                    {"reservation_id": captured["reservation_id"]},
                    "state",
                )
            )
            self.assertEqual(state, "released")
        finally:
            patcher.stop()

    def test_quota_exceeded_is_rejected_before_body_storage(self) -> None:
        self.hs.get_media_repository().default_media_upload_limits = [
            MediaUploadLimit(max_bytes=3, time_period_ms=60 * 60 * 1000)
        ]
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )

        self.reactor.pump([0.01] * 100)
        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self._assert_response_status(response, 403)
        self._assert_no_staged_body(protocol.requests[-1])
        self.assertEqual(
            self.get_success(
                self.hs.get_datastores().main.get_media_uploaded_size_for_user(
                    self.user_id, 60 * 60 * 1000
                )
            ),
            0,
        )

    def test_zero_length_upload_completes_after_admission(self) -> None:
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 0\r\n"
            b"\r\n"
        )

        self.reactor.pump([0.01] * 100)

        self.assertIn(200, self._response_statuses(transport.value()))
        self.assertTrue(transport.disconnecting)

    def test_zero_length_upload_does_not_stall_pipelined_request(self) -> None:
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 0\r\n"
            b"\r\n"
            b"GET /_matrix/client/versions HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )
        self.reactor.pump([0.01] * 100)

        response = transport.value()
        self.assertGreaterEqual(self._response_statuses(response).count(200), 2)
        self.assertTrue(transport.disconnecting)

    def test_body_buffered_with_headers_is_processed_after_admission(self) -> None:
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )

        # The body is in the same dataReceived() buffer as the headers. It must
        # remain buffered until the asynchronous admission callback grants access.
        self.assertFalse(transport.disconnecting)
        self.assertNotIn(200, self._response_statuses(transport.value()))
        self.reactor.pump([0.01] * 100)

        self.assertIn(200, self._response_statuses(transport.value()))
        self.assertTrue(transport.disconnecting)
        self.assertEqual(
            self.get_success(
                self.hs.get_datastores().main.get_media_uploaded_size_for_user(
                    self.user_id, 60 * 60 * 1000
                )
            ),
            4,
        )

    def test_query_access_token_is_accepted_by_header_preflight(self) -> None:
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload?access_token="
            + self.access_token.encode("ascii")
            + b" HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )
        self.reactor.pump([0.01] * 100)

        self.assertIn(200, self._response_statuses(transport.value()))
        self.assertTrue(transport.disconnecting)

    def test_header_and_query_access_tokens_are_rejected(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload?access_token=query-token HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer header-token\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 401)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_disconnect_before_body_completion_releases_reservation(self) -> None:
        protocol, _transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
        )
        self.reactor.pump([0.01] * 100)

        request = protocol.requests[-1]
        reservation_id = request.media_upload_reservation_id
        self.assertIsNotNone(reservation_id)
        state = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "state",
            )
        )
        self.assertEqual(state, "reserved")

        protocol.connectionLost(Failure(ConnectionDone()))
        self.reactor.pump([0.01] * 100)

        state = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "state",
            )
        )
        self.assertEqual(state, "released")

    def test_reservation_renews_until_media_storage_finishes(self) -> None:
        media_repository = self.hs.get_media_repository()
        storage_finished = Deferred()

        async def delayed_store(*args, **kwargs):
            await storage_finished
            return "mxc://test/aaaaaaaaaaaaaaaaaaaaaaaa"

        media_repository.create_or_update_content = delayed_store
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
        )
        self.reactor.pump([0.01] * 100)
        protocol.dataReceived(b"body")
        self.reactor.pump([0.01] * 100)

        request = protocol.requests[-1]
        reservation_id = request.media_upload_reservation_id
        self.assertIsNotNone(reservation_id)
        self.assertEqual(protocol._upload_admission_state, "BODY_COMPLETE")
        old_expiry = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "expires_ts",
            )
        )

        # Advance beyond the five-minute renewal interval while media storage
        # remains pending. The reservation must still be extended.
        self.reactor.advance(5 * 60)
        self.reactor.advance(0.1)
        new_expiry = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "expires_ts",
            )
        )
        self.assertGreater(new_expiry, old_expiry)
        self.assertFalse(transport.disconnecting)

        storage_finished.callback(None)
        self.reactor.advance(0.1)
        self.assertIn(200, self._response_statuses(transport.value()))
        self.assertTrue(transport.disconnecting)

    def test_async_put_upload_is_admitted_and_committed(self) -> None:
        media_id = "a" * 24
        self.get_success(
            self.hs.get_datastores().main.store_local_media_id(
                media_id,
                self.clock.time_msec(),
                UserID.from_string(self.user_id),
            )
        )
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"PUT /_matrix/media/v3/upload/"
            + self.hs.hostname.encode("ascii")
            + b"/"
            + media_id.encode("ascii")
            + b" HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )
        self.reactor.pump([0.01] * 100)

        self.assertIn(200, self._response_statuses(transport.value()))
        self.assertTrue(transport.disconnecting)
        media = self.get_success(
            self.hs.get_datastores().main.get_local_media(media_id)
        )
        self.assertEqual(media.media_length, 4)

    def test_async_put_for_another_server_is_rejected_before_body(self) -> None:
        protocol, transport = self._send(
            b"PUT /_matrix/media/v3/upload/other.example/"
            b"aaaaaaaaaaaaaaaaaaaaaaaa HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )
        self.reactor.pump([0.01] * 100)

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 404)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_async_put_for_unknown_media_id_is_rejected_before_body(self) -> None:
        protocol, transport = self._send(
            b"PUT /_matrix/media/v3/upload/"
            + self.hs.hostname.encode("ascii")
            + b"/aaaaaaaaaaaaaaaaaaaaaaaa HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
            b"body"
        )
        self.reactor.pump([0.01] * 100)

        self.assertTrue(transport.disconnecting)
        self._assert_response_status(transport.value(), 404)
        self._assert_no_staged_body(protocol.requests[-1])

    def test_expect_continue_is_sent_after_successful_admission(self) -> None:
        protocol, transport = self._connect()
        protocol.dataReceived(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Expect: 100-continue\r\n"
            b"Authorization: Bearer "
            + self.access_token.encode("ascii")
            + b"\r\n"
            b"Content-Type: text/plain\r\n"
            b"Content-Length: 4\r\n"
            b"\r\n"
        )

        # Let the header-only authentication and reservation Deferreds complete.
        self.reactor.pump([0.01] * 100)
        self.assertIn(100, self._response_statuses(transport.value()))
        self.assertFalse(transport.disconnecting)

        protocol.dataReceived(b"body")
        self.reactor.pump([0.01] * 100)

        response = transport.value()
        self.assertIn(200, self._response_statuses(response))
        self.assertTrue(transport.disconnecting)
        self.assertEqual(
            self.get_success(
                self.hs.get_datastores().main.get_media_uploaded_size_for_user(
                    self.user_id, 60 * 60 * 1000
                )
            ),
            4,
        )
