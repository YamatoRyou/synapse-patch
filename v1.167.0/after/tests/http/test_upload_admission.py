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

import os
from unittest.mock import AsyncMock, patch

from twisted.internet.address import IPv6Address
from twisted.internet.defer import Deferred
from twisted.internet.error import ConnectionDone
from twisted.internet.testing import MemoryReactor, StringTransport
from twisted.python.failure import Failure

from synapse.app.homeserver import SynapseHomeServer
from synapse.config.repository import MediaUploadLimit
from synapse.http.site import StagedUploadFile
from synapse.logging.context import PreserveLoggingContext
from synapse.server import HomeServer
from synapse.types import UserID, create_requester
from synapse.util.clock import Clock

from tests.unittest import HomeserverTestCase


class _UploadAdmissionTestCaseBase(HomeserverTestCase):
    """Shared homeserver and wire helpers for upload admission tests."""

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["listeners"][0]["resources"] = [{"names": ["client"]}]
        return self.setup_test_homeserver(
            config=config,
            homeserver_to_use=SynapseHomeServer,
        )

    def _connect(self):
        self.hs.start_listening()
        _port, factory, _backlog, _interface = self.reactor.tcpServers[0]
        protocol = factory.buildProtocol(IPv6Address("TCP", "::1", 2345))
        assert protocol is not None
        transport = StringTransport()
        protocol.makeConnection(transport)
        return protocol, transport

    def _send(self, wire: bytes):
        protocol, transport = self._connect()
        protocol.dataReceived(wire)
        return protocol, transport

    def _assert_no_staged_body(self, request) -> None:
        # Twisted clears request.content when the request is finished, so it
        # cannot be used as the sole assertion after a wire-level response.
        content = getattr(request, "content", None)
        if content is not None:
            self.assertNotIsInstance(content, StagedUploadFile)
            self.assertEqual(content.tell(), 0)

        # The staging directory is the authoritative check that no request
        # body was written to a staged upload file.
        staging_directory = os.path.join(
            self.hs.config.media.media_store_path, ".incoming"
        )
        if os.path.isdir(staging_directory):
            self.assertEqual(os.listdir(staging_directory), [])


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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 401 "))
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
        self.assertTrue(response.startswith(b"HTTP/1.1 401 "))
        self._assert_no_staged_body(protocol.requests[-1])

    def test_missing_content_length_is_rejected_before_authentication(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )

        response = transport.value()
        self.assertTrue(transport.disconnecting)
        self.assertTrue(response.startswith(b"HTTP/1.1 411 "))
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
        self.assertTrue(response.startswith(b"HTTP/1.1 400 "))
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
        self._assert_no_staged_body(protocol.requests[-1])

    def test_invalid_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: four\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
        self._assert_no_staged_body(protocol.requests[-1])

    def test_negative_content_length_is_rejected_before_body_storage(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: -1\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
        self._assert_no_staged_body(protocol.requests[-1])

    def test_comma_separated_content_length_is_rejected(self) -> None:
        protocol, transport = self._send(
            b"POST /_matrix/media/v3/upload HTTP/1.1\r\n"
            b"Connection: close\r\n"
            b"Content-Length: 1, 1\r\n"
            b"\r\n"
        )

        self.assertTrue(transport.disconnecting)
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 400 "))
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
        self.assertTrue(response.startswith(b"HTTP/1.1 417 "))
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
        self.assertTrue(response.startswith(b"HTTP/1.1 413 "))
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
        self.assertTrue(response.startswith(b"HTTP/1.1 403 "))
        self._assert_no_staged_body(protocol.requests[-1])
        self.assertEqual(
            self.get_success(
                self.hs.get_datastores().main.get_media_uploaded_size_for_user(
                    self.user_id, 60 * 60 * 1000
                )
            ),
            0,
        )

    def test_unclaimed_staged_upload_is_removed_when_handler_fails(self) -> None:
        async def fail_before_claim(*args, **kwargs):
            raise RuntimeError("simulated failure before staged upload claim")

        self.hs.get_media_repository().create_or_update_content = fail_before_claim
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

        request = protocol.requests[-1]
        self.assertIsInstance(request.content, StagedUploadFile)
        staged_path = request.content.path
        protocol.dataReceived(b"body")
        self.reactor.pump([0.01] * 100)

        self.assertIn(b"HTTP/1.1 500", transport.value())
        self.assertTrue(transport.disconnecting)
        self.assertFalse(os.path.exists(staged_path))

    def test_disconnect_during_handler_failure_releases_reservation(self) -> None:
        failure_gate = Deferred()

        async def fail_after_disconnect(*args, **kwargs):
            await failure_gate
            raise RuntimeError("simulated failure after client disconnect")

        self.hs.get_media_repository().create_or_update_content = (
            fail_after_disconnect
        )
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
        assert reservation_id is not None

        protocol.dataReceived(b"body")
        self.reactor.pump([0.01] * 100)
        self.assertTrue(request._is_processing)
        staged_upload = request._staged_upload_file
        self.assertIsNotNone(staged_upload)
        assert staged_upload is not None
        staged_path = staged_upload.path

        protocol.connectionLost(Failure(ConnectionDone()))
        self.reactor.pump([0.01] * 100)
        self.assertTrue(os.path.exists(staged_path))

        failure_gate.callback(None)
        self.reactor.pump([0.01] * 100)

        self.assertFalse(os.path.exists(staged_path))
        reservation_state = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "state",
            )
        )
        self.assertEqual(reservation_state, "released")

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

        self.assertIn(b"HTTP/1.1 200", transport.value())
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
        self.assertGreaterEqual(response.count(b"HTTP/1.1 200 "), 2)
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
        self.assertNotIn(b"HTTP/1.1 200", transport.value())
        self.reactor.pump([0.01] * 100)

        self.assertIn(b"HTTP/1.1 200", transport.value())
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

        self.assertIn(b"HTTP/1.1 200", transport.value())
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 401 "))
        self._assert_no_staged_body(protocol.requests[-1])

    def test_staging_file_is_removed_if_connection_lost_close_fails(self) -> None:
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
        staged_upload = request._staged_upload_file
        self.assertIsInstance(staged_upload, StagedUploadFile)
        assert staged_upload is not None
        staged_path = staged_upload.path
        self.assertTrue(os.path.exists(staged_path))

        # Twisted closes request.content before our subclass cleanup hook.
        # Simulate the buffered flush/close failure and ensure the independent
        # staging-file reference still lets us remove the abandoned path.
        with patch.object(
            staged_upload,
            "close",
            side_effect=OSError("simulated staging-file close failure"),
        ):
            request.connectionLost(Failure(ConnectionDone()))

        self.assertFalse(os.path.exists(staged_path))
        self.assertIsNone(request._staged_upload_file)
        # The mocked close failure leaves the real descriptor open.
        staged_upload._file.close()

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
        self.assertIn(b"HTTP/1.1 200", transport.value())
        self.assertTrue(transport.disconnecting)

    def test_disconnect_during_staged_upload_commit_does_not_cancel_storage(
        self,
    ) -> None:
        media_id = "b" * 24
        self.get_success(
            self.hs.get_datastores().main.store_local_media_id(
                media_id,
                self.clock.time_msec(),
                UserID.from_string(self.user_id),
            )
        )

        commit_started = Deferred()
        commit_finished = Deferred()
        commit_jobs = []

        def defer_to_thread(_reactor, function, *args, **kwargs):
            commit_jobs.append(lambda: function(*args, **kwargs))
            commit_started.callback(None)
            return commit_finished

        reservation_id = None
        staged_path = None
        commit_job_ran = False

        with patch(
            "synapse.media.media_storage.defer_to_thread",
            side_effect=defer_to_thread,
        ):
            try:
                protocol, _transport = self._connect()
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
                )
                self.reactor.pump([0.01] * 100)
                protocol.dataReceived(b"body")
                self.reactor.pump([0.01] * 100)
                self.get_success(commit_started)

                request = protocol.requests[-1]
                staged_upload = request._staged_upload_file
                self.assertIsNotNone(staged_upload)
                assert staged_upload is not None
                self.assertFalse(request.is_render_cancellable)
                self.assertTrue(staged_upload._claimed)
                self.assertTrue(request._is_processing)
                self.assertIsNotNone(request.logcontext)
                staged_path = staged_upload.path
                self.assertTrue(os.path.exists(staged_path))

                # A disconnected client must not cancel the upload while the
                # storage thread still owns the staging file.
                protocol.connectionLost(Failure(ConnectionDone()))
                self.assertTrue(request._is_processing)
                self.assertIs(protocol._upload_admission_request, request)
                self.assertEqual(protocol._upload_admission_state, "CLOSED")
                renewal_call = protocol._upload_reservation_renewal_call
                self.assertIsNotNone(renewal_call)
                assert renewal_call is not None
                self.assertTrue(renewal_call.active())
                self.reactor.pump([0.01] * 100)
                self.assertTrue(os.path.exists(staged_path))

                # Reactor callbacks must run outside the request's logcontext.
                # Advancing the clock exercises multiple reservation renewals.
                reservation_id = request.media_upload_reservation_id
                self.assertIsNotNone(reservation_id)
                assert reservation_id is not None
                # Renewal performs an asynchronous database interaction. Advance
                # one interval at a time and wait for each renewal to complete;
                # a single large Clock.advance() would run the clock ahead of the
                # database callback and can trigger the reservation expiry job.
                for _ in range(11):
                    with PreserveLoggingContext():
                        self.reactor.advance(5 * 60)

                    reservation = self.get_success(
                        self.hs.get_datastores().main.db_pool.simple_select_one(
                            "local_media_upload_reservations",
                            {"reservation_id": reservation_id},
                            ("state", "expires_ts"),
                        )
                    )
                    self.assertEqual(reservation[0], "reserved")
                    self.assertGreater(reservation[1], self.clock.time_msec())

                with PreserveLoggingContext():
                    self.reactor.advance(6 * 60)

                reservation = self.get_success(
                    self.hs.get_datastores().main.db_pool.simple_select_one(
                        "local_media_upload_reservations",
                        {"reservation_id": reservation_id},
                        ("state", "expires_ts"),
                    )
                )
                self.assertEqual(reservation[0], "reserved")
                self.assertGreater(reservation[1], self.clock.time_msec())

                self.assertEqual(len(commit_jobs), 1)
                commit_job_ran = True
                try:
                    commit_jobs[0]()
                except Exception as e:
                    commit_finished.errback(Failure(e))
                    raise
                else:
                    commit_finished.callback(None)
                self.reactor.pump([0.01] * 100)
            finally:
                # Do not leave a storage Deferred or a staged file behind if an
                # assertion fails before the simulated worker is completed.
                if commit_jobs and not commit_job_ran and not commit_finished.called:
                    commit_job_ran = True
                    try:
                        commit_jobs[0]()
                    except Exception as e:
                        commit_finished.errback(Failure(e))
                    else:
                        commit_finished.callback(None)
                with PreserveLoggingContext():
                    self.reactor.pump([0.01] * 100)

        assert staged_path is not None
        assert reservation_id is not None
        self.assertFalse(os.path.exists(staged_path))
        media = self.get_success(
            self.hs.get_datastores().main.get_local_media(media_id)
        )
        self.assertEqual(media.media_length, 4)
        reservation_state = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": reservation_id},
                "state",
            )
        )
        self.assertEqual(reservation_state, "committed")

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

        self.assertIn(b"HTTP/1.1 200", transport.value())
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 404 "))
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
        self.assertTrue(transport.value().startswith(b"HTTP/1.1 404 "))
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
        self.assertIn(b"HTTP/1.1 100 Continue", transport.value())
        self.assertFalse(transport.disconnecting)

        protocol.dataReceived(b"body")
        self.reactor.pump([0.01] * 100)

        response = transport.value()
        self.assertIn(b"HTTP/1.1 200", response)
        self.assertTrue(transport.disconnecting)
        self.assertEqual(
            self.get_success(
                self.hs.get_datastores().main.get_media_uploaded_size_for_user(
                    self.user_id, 60 * 60 * 1000
                )
            ),
            4,
        )
