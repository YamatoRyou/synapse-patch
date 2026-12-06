from types import SimpleNamespace

from twisted.internet.task import Clock
from twisted.python.failure import Failure
from twisted.trial.unittest import TestCase

from synapse.http.site import SynapseProtocol


class FakeTransport:
    def __init__(self):
        self.abort_count = 0
        self.lose_count = 0

    def abortConnection(self):
        self.abort_count += 1

    def loseConnection(self):
        self.lose_count += 1


class UploadReservationLifecycleReviewTestCase(TestCase):
    def make_protocol(self, request=None):
        protocol = SynapseProtocol.__new__(SynapseProtocol)

        protocol._upload_admission_closed = False
        protocol._upload_admission_state = "BODY_COMPLETE"
        protocol._upload_admission_request = (
            request if request is not None else object()
        )
        protocol._upload_reservation_renewal_call = None
        protocol.transport = FakeTransport()

        return protocol

    def test_renewal_returning_false_aborts_connection(self):
        request = object()
        protocol = self.make_protocol(request)

        protocol._upload_reservation_renewed(
            request,
            "reservation-1",
            "@upload:test",
            False,
        )

        self.assertEqual(protocol.transport.abort_count, 1)
        self.assertEqual(protocol.transport.lose_count, 0)

    def test_renewal_failure_aborts_connection(self):
        request = object()
        protocol = self.make_protocol(request)

        protocol._upload_reservation_renewal_failed(
            request,
            Failure(RuntimeError("database unavailable")),
        )

        self.assertEqual(protocol.transport.abort_count, 1)
        self.assertEqual(protocol.transport.lose_count, 0)

    def test_successful_renewal_schedules_next_renewal(self):
        request = object()
        protocol = self.make_protocol(request)

        reactor = Clock()
        protocol.factory = SimpleNamespace(reactor=reactor)

        protocol._upload_reservation_renewed(
            request,
            "reservation-2",
            "@upload:test",
            True,
        )

        call = protocol._upload_reservation_renewal_call

        self.assertIsNotNone(call)
        self.assertTrue(call.active())
        self.assertEqual(call.getTime(), reactor.seconds() + 300)

        call.cancel()

    def test_stale_request_renewal_callback_is_ignored(self):
        current_request = object()
        stale_request = object()
        protocol = self.make_protocol(current_request)

        protocol._upload_reservation_renewed(
            stale_request,
            "reservation-old",
            "@upload:test",
            False,
        )

        self.assertEqual(protocol.transport.abort_count, 0)
        self.assertEqual(protocol.transport.lose_count, 0)

    def test_renewal_callback_after_connection_close_is_ignored(self):
        request = object()
        protocol = self.make_protocol(request)

        protocol._upload_admission_closed = True
        protocol._upload_admission_state = "CLOSED"
        protocol._upload_admission_request = None

        protocol._upload_reservation_renewed(
            request,
            "reservation-closed",
            "@upload:test",
            False,
        )

        self.assertEqual(protocol.transport.abort_count, 0)
        self.assertEqual(protocol.transport.lose_count, 0)
