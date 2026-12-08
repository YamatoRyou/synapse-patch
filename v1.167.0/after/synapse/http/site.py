#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2016 OpenMarket Ltd
# Copyright (C) 2023 New Vector, Ltd
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#
# Originally licensed under the Apache License, Version 2.0:
# <http://www.apache.org/licenses/LICENSE-2.0>.
#
# [This file includes modifications made by New Vector Limited]
#
#
import contextlib
import hashlib
import json
import logging
import os
import time
import uuid
import tempfile
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, Generator, Optional

import attr
from zope.interface import implementer

from twisted.internet.address import UNIXAddress
from twisted.internet.defer import Deferred
from twisted.internet.defer import Deferred, ensureDeferred
from twisted.internet.interfaces import IAddress
from twisted.internet.protocol import Protocol
from twisted.python.failure import Failure
from twisted.web.http import HTTPChannel
from twisted.web.http import HTTPChannel, datetimeToString, parse_qs
from twisted.web.resource import IResource, Resource
from twisted.web.server import Request

from synapse.api.errors import Codes, SynapseError
from synapse.api.errors import Codes, SynapseError, UserLimitExceededError
from synapse.config.server import ListenerConfig
from synapse.http import get_request_user_agent, redact_uri
from synapse.http.proxy import ProxySite
from synapse.http.request_metrics import RequestMetrics, requests_counter
from synapse.logging.context import (
    ContextRequest,
    LoggingContext,
    PreserveLoggingContext,
)
from synapse.metrics import SERVER_NAME_LABEL
from synapse.types import ISynapseReactor, Requester

if TYPE_CHECKING:
    import opentracing

    from synapse.server import HomeServer


logger = logging.getLogger(__name__)

UPLOAD_RESERVATION_TTL_MS = 60 * 60 * 1000
UPLOAD_RESERVATION_RENEW_INTERVAL_MS = 5 * 60 * 1000

def parse_query_args_for_upload_preflight(
    request_target: bytes,
) -> dict[bytes, list[bytes]]:
    """Parse query arguments exactly as Twisted's Request does.

    Request.requestReceived normally performs this parsing only after the body
    has arrived. Upload admission needs the same byte-oriented arguments earlier.
    """
    _, separator, query = request_target.partition(b"?")
    if not separator:
        return {}
    return parse_qs(query, 1)


_next_request_seq = 0


class ContentLengthError(SynapseError):
    """Raised when content-length validation fails."""


class StagedUploadFile:
    """A request-body file staged on the same filesystem as the media store.

    The request writes each body chunk here. The media repository can then
    atomically move this file into its final location instead of copying the
    complete request body a second time.
    """

    synapse_staged_upload = True

    def __init__(self, media_store_directory: str):
        staging_directory = os.path.join(media_store_directory, ".incoming")
        os.makedirs(staging_directory, mode=0o700, exist_ok=True)
        fd, self.path = tempfile.mkstemp(
            prefix="upload-", suffix=".part", dir=staging_directory
        )
        self._file = os.fdopen(fd, "w+b", buffering=1024 * 1024)
        self._hash = hashlib.sha256()
        self._claimed = False

    def write(self, data: bytes) -> int:
        written = self._file.write(data)
        if written != len(data):
            raise OSError("Short write while receiving media upload")
        self._hash.update(data)
        return written

    def read(self, size: int = -1) -> bytes:
        return self._file.read(size)

    def seek(self, offset: int, whence: int = 0) -> int:
        return self._file.seek(offset, whence)

    def tell(self) -> int:
        return self._file.tell()

    def flush(self) -> None:
        if not self._file.closed:
            self._file.flush()

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()

    @property
    def closed(self) -> bool:
        return self._file.closed

    @property
    def sha256(self) -> str:
        return self._hash.hexdigest()

    def claim(self) -> None:
        """Transfer cleanup responsibility to MediaStorage."""
        self._claimed = True

    def cleanup_if_unclaimed(self) -> None:
        if not self._claimed:
            self.cleanup()

    def cleanup(self) -> None:
        self.close()
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("Unable to remove abandoned media upload staging file %s", self.path, exc_info=True)


class SynapseRequest(Request):
    """Class which encapsulates an HTTP request to synapse.

    All of the requests processed in synapse are of this type.

    It extends twisted's twisted.web.server.Request, and adds:
     * Unique request ID
     * A log context associated with the request
     * Redaction of access_token query-params in __repr__
     * Logging at start and end
     * Metrics to record CPU, wallclock and DB time by endpoint.
     * A limit to the size of request which will be accepted

    It also provides a method `processing`, which returns a context manager. If this
    method is called, the request won't be logged until the context manager is closed;
    this is useful for asynchronous request handlers which may go on processing the
    request even after the client has disconnected.

    Attributes:
        logcontext: the log context for this request
    """

    def __init__(
        self,
        channel: HTTPChannel,
        site: "SynapseSite",
        our_server_name: str,
        *args: Any,
        max_request_body_size: int = 1024,
        request_id_header: str | None = None,
        **kw: Any,
    ):
        super().__init__(channel, *args, **kw)
        self.our_server_name = our_server_name
        self._max_request_body_size = max_request_body_size
        self._staged_upload_directory: str | None = None
        self.media_upload_reservation_id: str | None = None
        self.media_upload_reservation_user_id: str | None = None
        self.media_upload_size_preflight_checked = False
        self._staged_upload_directory: str | None = None
        self.media_upload_reservation_id: str | None = None
        self.media_upload_reservation_user_id: str | None = None
        self.media_upload_size_preflight_checked = False
        self.request_id_header = request_id_header
        self.synapse_site = site
        self.reactor = site.reactor
        self._channel = channel  # this is used by the tests
        self.start_time = 0.0

        # The requester, if authenticated. For federation requests this is the
        # server name, for client requests this is the Requester object.
        self._requester: Requester | str | None = None

        # An opentracing span for this request. Will be closed when the request is
        # completely processed.
        self._opentracing_span: "opentracing.Span | None" = None

        # we can't yet create the logcontext, as we don't know the method.
        self.logcontext: LoggingContext | None = None

        # The `Deferred` to cancel if the client disconnects early and
        # `is_render_cancellable` is set. Expected to be set by `Resource.render`.
        self.render_deferred: "Deferred[None]" | None = None
        # A boolean indicating whether `render_deferred` should be cancelled if the
        # client disconnects early. Expected to be set by the coroutine started by
        # `Resource.render`, if rendering is asynchronous.
        self.is_render_cancellable: bool = False

        global _next_request_seq
        self.request_seq = _next_request_seq
        _next_request_seq += 1

        # whether an asynchronous request handler has called processing()
        self._is_processing = False

        # the time when the asynchronous request handler completed its processing
        self._processing_finished_time: float | None = None

        # what time we finished sending the response to the client (or the connection
        # dropped)
        self.finish_time: float | None = None

    def __repr__(self) -> str:
        # We overwrite this so that we don't log ``access_token``
        return "<%s at 0x%x method=%r uri=%r clientproto=%r site=%r>" % (
            self.__class__.__name__,
            id(self),
            self.get_method(),
            self.get_redacted_uri(),
            self.clientproto.decode("ascii", errors="replace"),
            self.synapse_site.site_tag,
        )

    def enable_staged_upload(self, media_store_directory: str | None) -> None:
        """Enable same-filesystem staging for a supported media upload request."""
        self._staged_upload_directory = media_store_directory

    def gotLength(self, length: int | None) -> None:
        """Use a media-store staging file for supported uploads, if available."""
        if self._staged_upload_directory is not None:
            try:
                self.content = StagedUploadFile(self._staged_upload_directory)
                return
            except OSError:
                logger.exception(
                    "Unable to create media upload staging file; falling back to "
                    "Twisted's normal request-body storage"
                )

        super().gotLength(length)

    async def release_media_upload_reservation(self) -> None:
        """Release an uncommitted reservation after request processing."""
        reservation_id = self.media_upload_reservation_id
        user_id = self.media_upload_reservation_user_id
        self.media_upload_reservation_id = None
        self.media_upload_reservation_user_id = None
        if reservation_id is None or user_id is None:
            return

        try:
            await self.synapse_site.store.release_local_media_upload_reservation(
                reservation_id,
                user_id,
                self.synapse_site.media_repository.clock.time_msec(),
            )
        except Exception:
            logger.exception(
                "Failed to release media upload reservation %s", reservation_id
            )

    def _release_media_upload_reservation_background(self) -> None:
        reservation_id = self.media_upload_reservation_id
        user_id = self.media_upload_reservation_user_id
        self.media_upload_reservation_id = None
        self.media_upload_reservation_user_id = None
        if reservation_id is None or user_id is None:
            return

        try:
            self.synapse_site.hs.run_as_background_process(
                "release_media_upload_reservation",
                self.synapse_site.store.release_local_media_upload_reservation,
                reservation_id,
                user_id,
                self.synapse_site.media_repository.clock.time_msec(),
            )
        except Exception:
            logger.exception(
                "Unable to schedule release of media upload reservation %s",
                reservation_id,
            )

    def _cleanup_staged_upload(self) -> None:
        content = getattr(self, "content", None)
        if isinstance(content, StagedUploadFile):
            content.cleanup_if_unclaimed()

    def enable_staged_upload(self, media_store_directory: str | None) -> None:
        """Enable same-filesystem staging for a supported media upload request."""
        self._staged_upload_directory = media_store_directory

    def gotLength(self, length: int | None) -> None:
        """Use a media-store staging file for supported uploads, if available."""
        if self._staged_upload_directory is not None:
            try:
                self.content = StagedUploadFile(self._staged_upload_directory)
                return
            except OSError:
                logger.exception(
                    "Unable to create media upload staging file; falling back to "
                    "Twisted's normal request-body storage"
                )

        super().gotLength(length)

    async def release_media_upload_reservation(self) -> None:
        """Release an uncommitted reservation after request processing."""
        reservation_id = self.media_upload_reservation_id
        user_id = self.media_upload_reservation_user_id
        self.media_upload_reservation_id = None
        self.media_upload_reservation_user_id = None
        if reservation_id is None or user_id is None:
            return

        try:
            await self.synapse_site.store.release_local_media_upload_reservation(
                reservation_id,
                user_id,
                self.synapse_site.media_repository.clock.time_msec(),
            )
        except Exception:
            logger.exception(
                "Failed to release media upload reservation %s", reservation_id
            )

    def _release_media_upload_reservation_background(self) -> None:
        reservation_id = self.media_upload_reservation_id
        user_id = self.media_upload_reservation_user_id
        self.media_upload_reservation_id = None
        self.media_upload_reservation_user_id = None
        if reservation_id is None or user_id is None:
            return

        try:
            self.synapse_site.hs.run_as_background_process(
                "release_media_upload_reservation",
                self.synapse_site.store.release_local_media_upload_reservation,
                reservation_id,
                user_id,
                self.synapse_site.media_repository.clock.time_msec(),
            )
        except Exception:
            logger.exception(
                "Unable to schedule release of media upload reservation %s",
                reservation_id,
            )

    def _cleanup_staged_upload(self) -> None:
        content = getattr(self, "content", None)
        if isinstance(content, StagedUploadFile):
            content.cleanup_if_unclaimed()

    def _respond_with_error(self, synapse_error: SynapseError) -> None:
        """Send a complete early error response and close the connection."""
        self.setResponseCode(synapse_error.code)
        error_response_bytes = json.dumps(synapse_error.error_dict(None)).encode()

        # Preserve the legacy upload-quota notification log consumers.
        # This is deliberately limited to the actual quota-specific error.
        if (
            synapse_error.code == 403
            and synapse_error.errcode == Codes.USER_LIMIT_EXCEEDED
            and synapse_error.msg == "Media upload limit exceeded"
        ):
            try:
                user_id = getattr(self, "media_upload_admission_user_id", None)

                if user_id is None:
                    logger.error(
                        "Quota rejection is missing its authenticated user ID: "
                        "request_seq=%s",
                        self.request_seq,
                    )
                else:
                    request_id = self.get_request_id()

                    # Admission can reject before render() creates self.logcontext.
                    with LoggingContext(
                        name=request_id,
                        server_name=self.our_server_name,
                    ):
                        # P1: preserve the original SynapseError log shape and POST ID.
                        logging.getLogger("synapse.http.server").info(
                            "%s SynapseError: %s - %s",
                            self,
                            synapse_error.code,
                            synapse_error.msg,
                        )

                        # P3: preserve the original access-log field layout and request line.
                        self.synapse_site.access_logger.info(
                            '%s - %s - {%s} Early rejected request: %sB %s "%s %s %s" "%s"',
                            self.get_client_ip_if_available(),
                            self.synapse_site.site_tag,
                            user_id,
                            len(error_response_bytes),
                            synapse_error.code,
                            self.get_method(),
                            self.get_redacted_uri(),
                            self.clientproto.decode("ascii", errors="replace"),
                            get_request_user_agent(self, "-"),
                        )
            except Exception:
                # Logging failure must never prevent the HTTP error response.
                try:
                    logger.exception(
                        "Failed to emit legacy quota rejection logs: request_seq=%s",
                        self.request_seq,
                    )
                except Exception:
                    pass

        self.setHeader("Server", self.synapse_site.server_version_string)
        self.setHeader("Date", datetimeToString().decode("ascii"))
        self.setHeader("Content-Type", "application/json")
        self.setHeader("Content-Length", str(len(error_response_bytes)))

        # An early rejection leaves the request body unread. Do not reuse this
        # HTTP/1.1 connection for another request.
        if self.clientproto == b"HTTP/1.1":
            self.setHeader("Connection", "close")

        logger.info(
            "Sending early HTTP error response: request_seq=%s protocol=%s "
            "status=%s errcode=%s response_bytes=%s",
            self.request_seq,
            self.clientproto.decode("ascii", errors="replace"),
            synapse_error.code,
            getattr(synapse_error, "errcode", None),
            len(error_response_bytes),
        )

        # Do not call finish(): it would run Twisted's request cleanup while
        # this request body has deliberately not been consumed.
        self.write(error_response_bytes)
        self.loseConnection()

    def _get_content_length_from_headers(self) -> int | None:
        """Attempts to obtain the `Content-Length` value from the request's headers.

        Returns:
            Content length as `int` if present. Otherwise `None`.

        Raises:
            ContentLengthError: if multiple `Content-Length` headers are present or the
                value is not an `int`.
        """
        content_length_headers = self.requestHeaders.getRawHeaders(b"Content-Length")
        if content_length_headers is None:
            return None

        # If there are multiple `Content-Length` headers return an error.
        # We don't want to even try to pick the right one if there are multiple
        # as we could run into problems similar to request smuggling vulnerabilities
        # which rely on the mismatch of how different systems interpret information.
        if len(content_length_headers) != 1:
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                "Multiple Content-Length headers received",
                Codes.UNKNOWN,
            )

        try:
            return int(content_length_headers[0])
        except (ValueError, TypeError):
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                "Content-Length header value is not a valid integer",
                Codes.UNKNOWN,
            )

    def _validate_content_length(self) -> None:
        """Validate Content-Length header and actual content size.

        Raises:
            ContentLengthError: If validation fails.
        """
        # we should have a `content` by now.
        assert self.content, "_validate_content_length() called before gotLength()"
        content_length = self._get_content_length_from_headers()

        if content_length is None:
            return

        actual_content_length = self.content.tell()

        if content_length > self._max_request_body_size:
            logger.info(
                "Rejecting request from %s because Content-Length %d exceeds maximum size %d: %s %s",
                self.client,
                content_length,
                self._max_request_body_size,
                self.get_method(),
                self.get_redacted_uri(),
            )
            raise ContentLengthError(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                f"Request content is too large (>{self._max_request_body_size})",
                Codes.TOO_LARGE,
            )

        if content_length != actual_content_length:
            comparison = (
                "smaller" if content_length < actual_content_length else "larger"
            )
            logger.info(
                "Rejecting request from %s because Content-Length %d is %s than the request content size %d: %s %s",
                self.client,
                content_length,
                comparison,
                actual_content_length,
                self.get_method(),
                self.get_redacted_uri(),
            )
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                f"Rejecting request as the Content-Length header value {content_length} "
                f"is {comparison} than the actual request content size {actual_content_length}",
                Codes.UNKNOWN,
            )

    # Twisted machinery: this method is called by the Channel once the full request has
    # been received, to dispatch the request to a resource.
    def requestReceived(self, command: bytes, path: bytes, version: bytes) -> None:
        # In the case of a Content-Length header being present, and it's value being too
        # large, throw a proper error to make debugging issues due to overly large requests much
        # easier. Currently we handle such cases in `handleContentChunk` and abort the
        # connection without providing a proper HTTP response.
        #
        # Attempting to write an HTTP response from within `handleContentChunk` does not
        # work, so the code here has been added to at least provide a response in the
        # case of the Content-Length header being present.
        self.method, self.uri = command, path
        self.clientproto = version

        try:
            self._validate_content_length()
        except ContentLengthError as e:
            self._respond_with_error(e)
            return

        # We're patching Twisted to bail/abort early when we see someone trying to upload
        # `multipart/form-data` so we can avoid Twisted parsing the entire request body into
        # in-memory (specific problem of this specific `Content-Type`). This protects us
        # from an attacker uploading something bigger than the available RAM and crashing
        # the server with a `MemoryError`, or carefully block just enough resources to cause
        # all other requests to fail.
        #
        # FIXME: This can be removed once Twisted releases a fix and we update to a
        # version that is patched
        # See: https://github.com/element-hq/synapse/security/advisories/GHSA-rfq8-j7rh-8hf2
        if command == b"POST":
            ctype = self.requestHeaders.getRawHeaders(b"content-type")
            if ctype and b"multipart/form-data" in ctype[0].lower():
                logger.warning(
                    "Aborting connection from %s because `content-type: multipart/form-data` is unsupported: %s %s",
                    self.client,
                    self.get_method(),
                    self.get_redacted_uri(),
                )

                self.code = HTTPStatus.UNSUPPORTED_MEDIA_TYPE.value
                self.code_message = bytes(
                    HTTPStatus.UNSUPPORTED_MEDIA_TYPE.phrase, "ascii"
                )

                # FIXME: Return a better error response here similar to the
                # `error_response_json` returned in other code paths here.
                self.responseHeaders.setRawHeaders(b"Content-Length", [b"0"])
                self.write(b"")
                self.loseConnection()
                return
        return super().requestReceived(command, path, version)

    def handleContentChunk(self, data: bytes) -> None:
        # we should have a `content` by now.
        assert self.content, "handleContentChunk() called before gotLength()"
        if self.content.tell() + len(data) > self._max_request_body_size:
            logger.warning(
                "Aborting connection from %s because the request exceeds maximum size: %s %s",
                self.client,
                self.get_method(),
                self.get_redacted_uri(),
            )
            if self.channel:
                self.channel.forceAbortClient()
            return
        super().handleContentChunk(data)

    @property
    def requester(self) -> Requester | str | None:
        return self._requester

    @requester.setter
    def requester(self, value: Requester | str) -> None:
        # Store the requester, and update some properties based on it.

        # This should only be called once.
        assert self._requester is None

        self._requester = value

        # A logging context should exist by now (and have a ContextRequest).
        assert self.logcontext is not None
        assert self.logcontext.request is not None

        (
            requester,
            authenticated_entity,
        ) = self.get_authenticated_entity()
        self.logcontext.request.requester = requester
        # If there's no authenticated entity, it was the requester.
        self.logcontext.request.authenticated_entity = authenticated_entity or requester

    def set_opentracing_span(self, span: "opentracing.Span") -> None:
        """attach an opentracing span to this request

        Doing so will cause the span to be closed when we finish processing the request
        """
        self._opentracing_span = span

    def get_request_id(self) -> str:
        request_id_value = None
        if self.request_id_header:
            request_id_value = self.getHeader(self.request_id_header)

        if request_id_value is None:
            request_id_value = str(self.request_seq)

        return "%s-%s" % (self.get_method(), request_id_value)

    def get_redacted_uri(self) -> str:
        """Gets the redacted URI associated with the request (or placeholder if the URI
        has not yet been received).

        Note: This is necessary as the placeholder value in twisted is str
        rather than bytes, so we need to sanitise `self.uri`.

        Returns:
            The redacted URI as a string.
        """
        uri: bytes | str = self.uri
        if isinstance(uri, bytes):
            uri = uri.decode("ascii", errors="replace")
        return redact_uri(uri)

    def get_method(self) -> str:
        """Gets the method associated with the request (or placeholder if method
        has not yet been received).

        Note: This is necessary as the placeholder value in twisted is str
        rather than bytes, so we need to sanitise `self.method`.

        Returns:
            The request method as a string.
        """
        method: bytes | str = self.method
        if isinstance(method, bytes):
            return self.method.decode("ascii")
        return method

    def get_authenticated_entity(self) -> tuple[str | None, str | None]:
        """
        Get the "authenticated" entity of the request, which might be the user
        performing the action, or a user being puppeted by a server admin.

        Returns:
            A tuple:
                The first item is a string representing the user making the request.

                The second item is a string or None representing the user who
                authenticated when making this request. See
                Requester.authenticated_entity.
        """
        # Convert the requester into a string that we can log
        if isinstance(self._requester, str):
            return self._requester, None
        elif isinstance(self._requester, Requester):
            requester = self._requester.user.to_string()
            authenticated_entity = self._requester.authenticated_entity

            # If this is a request where the target user doesn't match the user who
            # authenticated (e.g. and admin is puppetting a user) then we return both.
            if requester != authenticated_entity:
                return requester, authenticated_entity

            return requester, None
        elif self._requester is not None:
            # This shouldn't happen, but we log it so we don't lose information
            # and can see that we're doing something wrong.
            return repr(self._requester), None  # type: ignore[unreachable]

        return None, None

    def render(self, resrc: Resource) -> None:
        # this is called once a Resource has been found to serve the request; in our
        # case the Resource in question will normally be a JsonResource.

        # Create a LogContext for this request
        #
        # We only care about associating logs and tallying up metrics at the per-request
        # level so we don't worry about setting the `parent_context`; preventing us from
        # unnecessarily piling up metrics on the main process's context.
        request_id = self.get_request_id()
        self.logcontext = LoggingContext(
            name=request_id,
            server_name=self.our_server_name,
            request=ContextRequest(
                request_id=request_id,
                ip_address=self.get_client_ip_if_available(),
                site_tag=self.synapse_site.site_tag,
                # The requester is going to be unknown at this point.
                requester=None,
                authenticated_entity=None,
                method=self.get_method(),
                url=self.get_redacted_uri(),
                protocol=self.clientproto.decode("ascii", errors="replace"),
                user_agent=get_request_user_agent(self),
            ),
        )

        # override the Server header which is set by twisted
        self.setHeader("Server", self.synapse_site.server_version_string)

        with PreserveLoggingContext(self.logcontext):
            # we start the request metrics timer here with an initial stab
            # at the servlet name. For most requests that name will be
            # JsonResource (or a subclass), and JsonResource._async_render
            # will update it once it picks a servlet.
            servlet_name = resrc.__class__.__name__
            self._started_processing(servlet_name)

            Request.render(self, resrc)

            # record the arrival of the request *after*
            # dispatching to the handler, so that the handler
            # can update the servlet name in the request
            # metrics
            requests_counter.labels(
                method=self.get_method(),
                servlet=self.request_metrics.name,
                **{SERVER_NAME_LABEL: self.our_server_name},
            ).inc()

    @contextlib.contextmanager
    def processing(self) -> Generator[None, None, None]:
        """Record the fact that we are processing this request.

        Returns a context manager; the correct way to use this is:

        async def handle_request(request):
            with request.processing("FooServlet"):
                await really_handle_the_request()

        Once the context manager is closed, the completion of the request will be logged,
        and the various metrics will be updated.
        """
        if self._is_processing:
            raise RuntimeError("Request is already processing")
        self._is_processing = True

        try:
            yield
        except Exception:
            # this should already have been caught, and sent back to the client as a 500.
            logger.exception(
                "Asynchronous message handler raised an uncaught exception"
            )
        finally:
            # the request handler has finished its work and either sent the whole response
            # back, or handed over responsibility to a Producer.

            self._processing_finished_time = time.time()
            self._is_processing = False

            if self._opentracing_span:
                self._opentracing_span.log_kv({"event": "finished processing"})

            # if we've already sent the response, log it now; otherwise, we wait for the
            # response to be sent.
            if self.finish_time is not None:
                self._finished_processing()

    def finish(self) -> None:
        """Called when all response data has been written to this Request.

        Overrides twisted.web.server.Request.finish to record the finish time and do
        logging.
        """
        self.finish_time = time.time()
        # Keep the protocol-level reservation lease alive through media storage
        # and database settlement. Stop renewing only when request processing ends.
        upload_request_finished = getattr(
            self._channel, "_upload_request_finished", None
        )
        if upload_request_finished is not None:
            upload_request_finished(self)
        # Also cover requests which passed admission but did not reach an upload
        # servlet (for example, a listener with a different resource tree).
        self._release_media_upload_reservation_background()
        Request.finish(self)
        if self._opentracing_span:
            self._opentracing_span.log_kv({"event": "response sent"})
        if not self._is_processing:
            assert self.logcontext is not None
            with PreserveLoggingContext(self.logcontext):
                self._finished_processing()

    def connectionLost(self, reason: Failure | Exception) -> None:
        """Called when the client connection is closed before the response is written.

        Overrides twisted.web.server.Request.connectionLost to record the finish time and
        do logging.
        """
        # There is a bug in Twisted where reason is not wrapped in a Failure object
        # Detect this and wrap it manually as a workaround
        # More information: https://github.com/matrix-org/synapse/issues/7441
        if not isinstance(reason, Failure):
            reason = Failure(reason)

        self.finish_time = time.time()
        if self.logcontext is None:
            self._release_media_upload_reservation_background()
        Request.connectionLost(self, reason)

        # If request processing has started, defer cleanup until its processing
        # context exits. The upload handler may still be about to claim the file.
        if not self._is_processing or self.logcontext is None:
            self._cleanup_staged_upload()

        if self.logcontext is None:
            logger.info(
                "Connection from %s lost before request headers were read", self.client
            )
            return

        # we only get here if the connection to the client drops before we send
        # the response.
        #
        # It's useful to log it here so that we can get an idea of when
        # the client disconnects.
        with PreserveLoggingContext(self.logcontext):
            logger.info("Connection from client lost before response was sent")

            if self._opentracing_span:
                self._opentracing_span.log_kv(
                    {"event": "client connection lost", "reason": str(reason.value)}
                )

            if self._is_processing:
                if self.is_render_cancellable:
                    if self.render_deferred is not None:
                        # Throw a cancellation into the request processing, in the hope
                        # that it will finish up sooner than it normally would.
                        # The `self.processing()` context manager will call
                        # `_finished_processing()` when done.
                        with PreserveLoggingContext():
                            self.render_deferred.cancel()
                    else:
                        logger.error(
                            "Connection from client lost, but have no Deferred to "
                            "cancel even though the request is marked as cancellable."
                        )
            else:
                self._finished_processing()

    def _started_processing(self, servlet_name: str) -> None:
        """Record the fact that we are processing this request.

        This will log the request's arrival. Once the request completes,
        be sure to call finished_processing.

        Args:
            servlet_name: the name of the servlet which will be
                processing this request. This is used in the metrics.

                It is possible to update this afterwards by updating
                self.request_metrics.name.
        """
        self.start_time = time.time()
        self.request_metrics = RequestMetrics(our_server_name=self.our_server_name)
        self.request_metrics.start(
            self.start_time, name=servlet_name, method=self.get_method()
        )

        self.synapse_site.access_logger.debug(
            "%s - %s - Received request: %s %s",
            self.get_client_ip_if_available(),
            self.synapse_site.site_tag,
            self.get_method(),
            self.get_redacted_uri(),
        )

    def _finished_processing(self) -> None:
        """Log the completion of this request and update the metrics"""
        self._cleanup_staged_upload()
        assert self.logcontext is not None
        assert self.finish_time is not None

        usage = self.logcontext.get_resource_usage()

        if self._processing_finished_time is None:
            # we completed the request without anything calling processing()
            self._processing_finished_time = time.time()

        # the time between receiving the request and the request handler finishing
        processing_time = self._processing_finished_time - self.start_time

        # the time between the request handler finishing and the response being sent
        # to the client (nb may be negative)
        response_send_time = self.finish_time - self._processing_finished_time

        user_agent = get_request_user_agent(self, "-")

        # int(self.code) looks redundant, because self.code is already an int.
        # But self.code might be an HTTPStatus (which inherits from int)---which has
        # a different string representation. So ensure we really have an integer.
        code = str(int(self.code))
        if not self.finished:
            # we didn't send the full response before we gave up (presumably because
            # the connection dropped)
            code += "!"

        log_level = logging.INFO if self._should_log_request() else logging.DEBUG

        # If this is a request where the target user doesn't match the user who
        # authenticated (e.g. and admin is puppetting a user) then we log both.
        requester, authenticated_entity = self.get_authenticated_entity()
        if authenticated_entity:
            requester = f"{authenticated_entity}|{requester}"

        # Updates to this log line should also be reflected in our docs,
        # `docs/usage/administration/request_log.md`
        self.synapse_site.access_logger.log(
            log_level,
            "%s - %s - {%s}"
            " Processed request: %.3fsec/%.3fsec ru=(%.3fsec, %.3fsec) db=(%.3fsec/%.3fsec/%d)"
            ' %sB %s "%s %s %s" "%s" [%d dbevts]',
            self.get_client_ip_if_available(),
            self.synapse_site.site_tag,
            requester,
            processing_time,
            response_send_time,
            usage.ru_utime,
            usage.ru_stime,
            usage.db_sched_duration_sec,
            usage.db_txn_duration_sec,
            int(usage.db_txn_count),
            self.sentLength,
            code,
            self.get_method(),
            self.get_redacted_uri(),
            self.clientproto.decode("ascii", errors="replace"),
            user_agent,
            usage.evt_db_fetch_count,
        )

        # complete the opentracing span, if any.
        if self._opentracing_span:
            self._opentracing_span.finish()

        try:
            self.request_metrics.stop(self.finish_time, self.code, self.sentLength)
        except Exception as e:
            logger.warning("Failed to stop metrics: %r", e)

    def _should_log_request(self) -> bool:
        """Whether we should log at INFO that we processed the request."""
        if self.path == b"/health":
            return False

        if self.method == b"OPTIONS":
            return False

        return True

    def get_client_ip_if_available(self) -> str:
        """Logging helper. Return something useful when a client IP is not retrievable
        from a unix socket.

        In practice, this returns the socket file path on a SynapseRequest if using a
        unix socket and the normal IP address for TCP sockets.

        """
        # getClientAddress().host returns a proper IP address for a TCP socket. But
        # unix sockets have no concept of IP addresses or ports and return a
        # UNIXAddress containing a 'None' value. In order to get something usable for
        # logs(where this is used) get the unix socket file. getHost() returns a
        # UNIXAddress containing a value of the socket file and has an instance
        # variable of 'name' encoded as a byte string containing the path we want.
        # Decode to utf-8 so it looks nice.
        if isinstance(self.getClientAddress(), UNIXAddress):
            return self.getHost().name.decode("utf-8")
        else:
            return self.getClientAddress().host

    def request_info(self) -> "RequestInfo":
        h = self.getHeader(b"User-Agent")
        user_agent = h.decode("ascii", "replace") if h else None
        return RequestInfo(user_agent=user_agent, ip=self.get_client_ip_if_available())


class XForwardedForRequest(SynapseRequest):
    """Request object which honours proxy headers

    Extends SynapseRequest to replace getClientIP, getClientAddress, and isSecure with
    information from request headers.
    """

    # the client IP and ssl flag, as extracted from the headers.
    _forwarded_for: "_XForwardedForAddress | None" = None
    _forwarded_https: bool = False

    def requestReceived(self, command: bytes, path: bytes, version: bytes) -> None:
        # this method is called by the Channel once the full request has been
        # received, to dispatch the request to a resource.
        # We can use it to set the IP address and protocol according to the
        # headers.
        self._process_forwarded_headers()
        return super().requestReceived(command, path, version)

    def _process_forwarded_headers(self) -> None:
        headers = self.requestHeaders.getRawHeaders(b"x-forwarded-for")
        if not headers:
            return

        # for now, we just use the first x-forwarded-for header. Really, we ought
        # to start from the client IP address, and check whether it is trusted; if it
        # is, work backwards through the headers until we find an untrusted address.
        # see https://github.com/matrix-org/synapse/issues/9471
        self._forwarded_for = _XForwardedForAddress(
            headers[0].split(b",")[0].strip().decode("ascii")
        )

        # if we got an x-forwarded-for header, also look for an x-forwarded-proto header
        header = self.getHeader(b"x-forwarded-proto")
        if header is not None:
            self._forwarded_https = header.lower() == b"https"
        else:
            # this is done largely for backwards-compatibility so that people that
            # haven't set an x-forwarded-proto header don't get a redirect loop.
            logger.warning(
                "forwarded request lacks an x-forwarded-proto header: assuming https"
            )
            self._forwarded_https = True

    def isSecure(self) -> bool:
        if self._forwarded_https:
            return True
        return super().isSecure()

    def getClientIP(self) -> str:
        """
        Return the IP address of the client who submitted this request.

        This method is deprecated.  Use getClientAddress() instead.
        """
        if self._forwarded_for is not None:
            return self._forwarded_for.host
        return super().getClientIP()

    def getClientAddress(self) -> IAddress:
        """
        Return the address of the client who submitted this request.
        """
        if self._forwarded_for is not None:
            return self._forwarded_for
        return super().getClientAddress()


@implementer(IAddress)
@attr.s(frozen=True, slots=True, auto_attribs=True)
class _XForwardedForAddress:
    host: str


class SynapseProtocol(HTTPChannel):
    """
    Synapse-specific twisted http Protocol.

    This is a small wrapper around the twisted HTTPChannel so we can track active
    connections in order to close any outstanding connections on shutdown.
    """

    def __init__(
        self,
        site: "SynapseSite",
        our_server_name: str,
        max_request_body_size: int,
        request_id_header: str | None,
        request_class: type,
    ):
        super().__init__()
        self.factory: SynapseSite = site
        self.site = site
        self.our_server_name = our_server_name
        self.max_request_body_size = max_request_body_size
        self.request_id_header = request_id_header
        self.request_class = request_class
        self._upload_admission_state: str | None = None
        self._upload_admission_request: SynapseRequest | None = None
        self._upload_admission_deferred: Deferred | None = None
        self._upload_admission_closed = False
        self._upload_reservation_id: str | None = None
        self._upload_reservation_user_id: str | None = None
        self._upload_reservation_renewal_call = None

    def _get_upload_request(self) -> SynapseRequest | None:
        path = self._path.split(b"?", 1)[0]
        is_post_upload = self._command == b"POST" and path in (
            b"/_matrix/media/r0/upload",
            b"/_matrix/media/v1/upload",
            b"/_matrix/media/v3/upload",
        )
        is_put_upload = (
            self._command == b"PUT"
            and path.startswith(b"/_matrix/media/v3/upload/")
            and path.count(b"/") == 6
        )
        if is_post_upload or is_put_upload:
            return self.requests[-1]
        return None

    def allHeadersReceived(self) -> None:
        """Hold upload bodies until authentication and quota reservation succeed."""
        request = self._get_upload_request()
        if request is None:
            super().allHeadersReceived()
            return

        # Initialize the response protocol before any early admission rejection.
        # Do not call super().allHeadersReceived() here: it may send 100 Continue.
        request.uri = self._path
        request.method = self._command
        request.clientproto = self._version

        if self._upload_admission_state is not None:
            request._respond_with_error(
                SynapseError(400, "Pipelined uploads are not supported")
            )
            return

        self._upload_admission_state = "PENDING"
        self._upload_admission_request = request
        self.paused = True
        try:
            if self.transport is None:
                raise RuntimeError("HTTP transport is unavailable")
            self.transport.pauseProducing()
        except Exception:
            logger.exception("Unable to pause transport for upload admission")
            self._upload_admission_state = "REJECTED"
            request._respond_with_error(
                SynapseError(503, "Unable to safely pause upload request")
            )
            return

        deferred = ensureDeferred(self._perform_upload_admission(request))
        self._upload_admission_deferred = deferred
        deferred.addCallbacks(
            lambda result: self._upload_admission_succeeded(request, result),
            lambda failure: self._upload_admission_failed(request, failure),
        )

    async def _perform_upload_admission(
        self, request: SynapseRequest
    ) -> tuple[str, str]:
        """Authenticate and reserve quota without accepting any request body."""
        transfer_encoding = request.requestHeaders.getRawHeaders(
            b"Transfer-Encoding"
        )
        if transfer_encoding:
            raise SynapseError(
                400,
                "Transfer-Encoding uploads are not supported; Content-Length is required",
                errcode=Codes.UNKNOWN,
            )

        content_length_headers = request.requestHeaders.getRawHeaders(
            b"Content-Length"
        )
        if content_length_headers is None:
            raise SynapseError(
                411,
                "Upload request must specify a Content-Length",
                errcode=Codes.UNKNOWN,
            )
        if (
            len(content_length_headers) != 1
            or not content_length_headers[0].strip().isdigit()
        ):
            raise SynapseError(
                400,
                "Content-Length must contain only decimal digits",
                errcode=Codes.UNKNOWN,
            )
        content_length = request._get_content_length_from_headers()
        assert content_length is not None

        if content_length > self.factory.media_repository.max_upload_size:
            raise SynapseError(
                413,
                "Upload request body is too large",
                errcode=Codes.TOO_LARGE,
            )
        if content_length > self.max_request_body_size:
            raise SynapseError(
                413,
                "Upload request body is too large",
                errcode=Codes.TOO_LARGE,
            )

        expect_headers = request.requestHeaders.getRawHeaders(b"Expect")
        if expect_headers and (
            len(expect_headers) != 1
            or expect_headers[0].lower() != b"100-continue"
            or self._version != b"HTTP/1.1"
        ):
            raise SynapseError(
                417, "Unsupported Expect header", errcode=Codes.UNKNOWN
            )

        query_args = parse_query_args_for_upload_preflight(self._path)
        requester = await self.factory.auth.get_user_by_req_for_upload_preflight(
            request, query_args
        )
        user_id = requester.user.to_string()
        request.media_upload_admission_user_id = user_id

        media_repository = self.factory.media_repository
        callbacks = media_repository.media_repository_callbacks

        if self._command == b"PUT":
            path = self._path.split(b"?", 1)[0]
            path_parts = path.split(b"/")
            if len(path_parts) != 7:
                raise SynapseError(404, "Invalid async upload path")
            try:
                server_name = path_parts[5].decode("ascii")
                media_id = path_parts[6].decode("ascii")
            except UnicodeDecodeError:
                raise SynapseError(400, "Invalid async upload path")
            if server_name != media_repository.server_name:
                raise SynapseError(
                    404,
                    "Non-local server name specified",
                    errcode=Codes.NOT_FOUND,
                )
            await media_repository.verify_can_upload(media_id, requester.user)

        if not await callbacks.is_user_allowed_to_upload_media_of_size(
            user_id, content_length
        ):
            raise SynapseError(
                413,
                "Upload request body is too large",
                errcode=Codes.TOO_LARGE,
            )

        limits = await callbacks.get_media_upload_limits_for_user(user_id)
        if limits is None:
            limits = media_repository.default_media_upload_limits

        normalized_limits = [
            (limit.max_bytes, limit.time_period_ms) for limit in limits
        ]
        now_ms = media_repository.clock.time_msec()
        reservation_id = uuid.uuid4().hex
        accepted = await self.factory.store.reserve_local_media_upload(
            reservation_id=reservation_id,
            user_id=user_id,
            media_bytes=content_length,
            limits=normalized_limits,
            now_ms=now_ms,
            expires_ts=now_ms + UPLOAD_RESERVATION_TTL_MS,
        )
        if not accepted:
            selected_limit = None
            sent_bytes = 0
            for limit in limits:
                used_bytes = await self.factory.store.get_media_uploaded_size_for_user(
                    user_id=user_id,
                    time_period_ms=limit.time_period_ms,
                )
                if selected_limit is None:
                    selected_limit = limit
                    sent_bytes = used_bytes
                if used_bytes + content_length > limit.max_bytes:
                    selected_limit = limit
                    sent_bytes = used_bytes
                    break

            if selected_limit is not None:
                await callbacks.on_media_upload_limit_exceeded(
                    user_id=user_id,
                    limit=selected_limit,
                    sent_bytes=sent_bytes,
                    attempted_bytes=content_length,
                )
                info_uri = (
                    selected_limit.info_uri
                    or self.factory.hs.config.media.media_upload_limit_fallback_info_uri
                )
                raise UserLimitExceededError(
                    403,
                    "Media upload limit exceeded",
                    info_uri=info_uri,
                    can_upgrade=selected_limit.can_upgrade,
                )

            raise SynapseError(
                403,
                "Media upload limit exceeded",
                errcode=Codes.USER_LIMIT_EXCEEDED,
            )

        return reservation_id, user_id

    def _upload_admission_succeeded(
        self,
        request: SynapseRequest,
        result: tuple[str, str],
    ) -> None:
        reservation_id, user_id = result
        if (
            self._upload_admission_closed
            or self._upload_admission_state != "PENDING"
            or self._upload_admission_request is not request
            or not self.requests
            or self.requests[-1] is not request
        ):
            self._release_upload_reservation_background(reservation_id, user_id)
            return

        request.media_upload_reservation_id = reservation_id
        request.media_upload_reservation_user_id = user_id
        request.media_upload_size_preflight_checked = True
        request.enable_staged_upload(self.factory.media_store_directory)
        self._upload_reservation_id = reservation_id
        self._upload_reservation_user_id = user_id
        self._upload_admission_state = "GRANTED"
        self._upload_admission_deferred = None

        try:
            # Twisted sends 100 Continue from here, but only after admission.
            super().allHeadersReceived()
            # Twisted's lineReceived() already called allContentReceived() for a
            # zero-length request. That call was held while admission was pending.
            if self.length == 0:
                self.allContentReceived()
        except Exception:
            logger.exception("Failed to initialize admitted upload request")
            request._release_media_upload_reservation_background()
            self._upload_admission_state = "REJECTED"
            self.loseConnection()
            return

        if (
            self._upload_admission_state in ("GRANTED", "BODY_COMPLETE")
            and self._upload_admission_request is request
        ):
            self._schedule_upload_reservation_renewal(request, reservation_id, user_id)
        self.factory.reactor.callLater(
            0, self._resume_after_upload_admission, request
        )

    def _upload_admission_failed(self, request: SynapseRequest, failure: Failure) -> None:
        if (
            self._upload_admission_closed
            or self._upload_admission_state != "PENDING"
            or self._upload_admission_request is not request
        ):
            return None

        self._upload_admission_deferred = None
        self._upload_admission_state = "REJECTED"
        error = failure.value
        if not isinstance(error, SynapseError):
            logger.error(
                "Upload admission failed unexpectedly",
                exc_info=(failure.type, failure.value, failure.getTracebackObject()),
            )
            error = SynapseError(
                503, "Unable to validate upload request", errcode=Codes.UNKNOWN
            )
        request._respond_with_error(error)
        return None

    def _resume_after_upload_admission(self, request: SynapseRequest) -> None:
        # The request may finish synchronously while processing a zero-length body,
        # which clears the reservation state before this scheduled parser resume.
        # The parser is still paused for this admission, so resume based on the
        # connection/parser state rather than the request's reservation state.
        if self._upload_admission_closed or not self.paused:
            return

        self.paused = False
        # Process bytes already buffered in the same dataReceived call before
        # allowing the transport to deliver additional body bytes.
        self.dataReceived(b"")
        if self.transport is not None:
            self.transport.resumeProducing()

    def allContentReceived(self) -> None:
        if self._upload_admission_state in ("PENDING", "REJECTED", "CLOSED"):
            # Twisted calls allContentReceived() immediately for a request with
            # no Content-Length (treated as zero length), even if admission
            # failed synchronously inside allHeadersReceived(). Never dispatch
            # a request whose admission was rejected or whose connection closed.
            return

        if self._upload_admission_state == "GRANTED":
            # The request body is complete, but media storage and the atomic
            # metadata/reservation commit have not necessarily completed yet.
            self._upload_admission_state = "BODY_COMPLETE"

        super().allContentReceived()

    def _upload_request_finished(self, request: SynapseRequest) -> None:
        """Stop the reservation lease when the admitted request is fully handled."""
        if self._upload_admission_request is not request:
            return

        self._cancel_upload_reservation_renewal()
        self._upload_admission_state = None
        self._upload_admission_request = None
        self._upload_reservation_id = None
        self._upload_reservation_user_id = None

    def _release_upload_reservation_background(
        self, reservation_id: str, user_id: str
    ) -> None:
        try:
            self.factory.hs.run_as_background_process(
                "release_media_upload_reservation",
                self.factory.store.release_local_media_upload_reservation,
                reservation_id,
                user_id,
                self.factory.media_repository.clock.time_msec(),
            )
        except Exception:
            logger.exception(
                "Unable to schedule release of media upload reservation %s",
                reservation_id,
            )

    def _schedule_upload_reservation_renewal(
        self, request: SynapseRequest, reservation_id: str, user_id: str
    ) -> None:
        self._cancel_upload_reservation_renewal()
        self._upload_reservation_renewal_call = self.factory.reactor.callLater(
            UPLOAD_RESERVATION_RENEW_INTERVAL_MS / 1000,
            self._renew_upload_reservation,
            request,
            reservation_id,
            user_id,
        )

    def _cancel_upload_reservation_renewal(self) -> None:
        call = self._upload_reservation_renewal_call
        self._upload_reservation_renewal_call = None
        if call is not None and call.active():
            call.cancel()

    def _renew_upload_reservation(
        self, request: SynapseRequest, reservation_id: str, user_id: str
    ) -> None:
        if (
            self._upload_admission_closed
            or self._upload_admission_state not in ("GRANTED", "BODY_COMPLETE")
            or self._upload_admission_request is not request
        ):
            return

        now_ms = self.factory.media_repository.clock.time_msec()
        deferred = ensureDeferred(
            self.factory.store.renew_local_media_upload_reservation(
                reservation_id,
                user_id,
                now_ms,
                now_ms + UPLOAD_RESERVATION_TTL_MS,
            )
        )
        deferred.addCallbacks(
            lambda renewed: self._upload_reservation_renewed(
                request, reservation_id, user_id, renewed
            ),
            lambda failure: self._upload_reservation_renewal_failed(
                request, failure
            ),
        )

    def _upload_reservation_renewed(
        self,
        request: SynapseRequest,
        reservation_id: str,
        user_id: str,
        renewed: bool,
    ) -> None:
        if (
            self._upload_admission_closed
            or self._upload_admission_state not in ("GRANTED", "BODY_COMPLETE")
            or self._upload_admission_request is not request
        ):
            return
        if not renewed:
            self._abort_upload_after_reservation_loss()
            return
        self._schedule_upload_reservation_renewal(request, reservation_id, user_id)

    def _upload_reservation_renewal_failed(
        self, request: SynapseRequest, failure: Failure
    ) -> None:
        if (
            self._upload_admission_closed
            or self._upload_admission_state not in ("GRANTED", "BODY_COMPLETE")
            or self._upload_admission_request is not request
        ):
            return None
        logger.error(
            "Failed to renew upload quota reservation",
            exc_info=(failure.type, failure.value, failure.getTracebackObject()),
        )
        self._abort_upload_after_reservation_loss()
        return None

    def _abort_upload_after_reservation_loss(self) -> None:
        logger.error("Aborting upload because its quota reservation was lost")
        transport = self.transport
        if transport is not None:
            abort = getattr(transport, "abortConnection", None)
            if abort is not None:
                abort()
            else:
                self.loseConnection()

    def connectionLost(self, reason: Failure) -> None:  # type: ignore[override]
        self._upload_admission_closed = True
        self._upload_admission_state = "CLOSED"
        self._upload_admission_request = None
        self._cancel_upload_reservation_renewal()
        deferred = self._upload_admission_deferred
        self._upload_admission_deferred = None
        if deferred is not None and not deferred.called:
            deferred.cancel()
        super().connectionLost(reason)
        self.factory.removeConnection(self)

    def connectionMade(self) -> None:
        """
        Called when a connection is made.

        This may be considered the initializer of the protocol, because
        it is called when the connection is completed.

        Add the connection to the factory's connection list when it's established.
        """
        super().connectionMade()
        self.factory.addConnection(self)

    def requestFactory(self, http_channel: HTTPChannel, queued: bool) -> SynapseRequest:  # type: ignore[override]
        """
        A callable used to build `twisted.web.iweb.IRequest` objects.

        Use our own custom SynapseRequest type instead of the regular
        twisted.web.server.Request.
        """
        return self.request_class(
            self,
            self.factory,
            our_server_name=self.our_server_name,
            max_request_body_size=self.max_request_body_size,
            queued=queued,
            request_id_header=self.request_id_header,
        )


class SynapseSite(ProxySite):
    """
    Synapse-specific twisted http Site

    This does two main things.

    First, it replaces the requestFactory in use so that we build SynapseRequests
    instead of regular t.w.server.Requests. All of the  constructor params are really
    just parameters for SynapseRequest.

    Second, it inhibits the log() method called by Request.finish, since SynapseRequest
    does its own logging.
    """

    def __init__(
        self,
        *,
        logger_name: str,
        site_tag: str,
        config: ListenerConfig,
        resource: IResource,
        server_version_string: str,
        max_request_body_size: int,
        reactor: ISynapseReactor,
        hs: "HomeServer",
    ):
        """

        Args:
            logger_name:  The name of the logger to use for access logs.
            site_tag:  A tag to use for this site - mostly in access logs.
            config:  Configuration for the HTTP listener corresponding to this site
            resource:  The base of the resource tree to be used for serving requests on
                this site
            server_version_string: A string to present for the Server header
            max_request_body_size: Maximum request body length to allow before
                dropping the connection
            reactor: reactor to be used to manage connection timeouts
        """
        super().__init__(
            resource=resource,
            reactor=reactor,
            hs=hs,
        )

        self.site_tag = site_tag
        self.reactor: ISynapseReactor = reactor
        self.hs = hs
        self.auth = hs.get_auth()
        self.store = hs.get_datastores().main
        self.media_repository = hs.get_media_repository()
        self.media_store_directory = (
            hs.get_media_repository().media_storage.local_media_directory
        )
        self.hs = hs
        self.auth = hs.get_auth()
        self.store = hs.get_datastores().main
        self.media_repository = hs.get_media_repository()
        self.server_name = hs.hostname
        self.media_store_directory = (
            hs.get_media_repository().media_storage.local_media_directory
        )

        assert config.http_options is not None
        proxied = config.http_options.x_forwarded
        self.request_class = XForwardedForRequest if proxied else SynapseRequest

        self.request_id_header = config.http_options.request_id_header
        self.max_request_body_size = max_request_body_size

        self.access_logger = logging.getLogger(logger_name)
        self.server_version_string = server_version_string.encode("ascii")
        self.connections: list[Protocol] = []

    # Twisted 26.4.0 types HTTPFactory.buildProtocol as returning its concrete
    # `_GenericHTTPChannelProtocol` wrapper. We intentionally return our own HTTPChannel
    # subclass instead. Thus we add a type-ignore.
    def buildProtocol(self, addr: Optional[IAddress]) -> SynapseProtocol:  # type: ignore[override]
        protocol = SynapseProtocol(
            self,
            self.server_name,
            self.max_request_body_size,
            self.request_id_header,
            self.request_class,
        )
        return protocol

    def addConnection(self, protocol: Protocol) -> None:
        self.connections.append(protocol)

    def removeConnection(self, protocol: Protocol) -> None:
        if protocol in self.connections:
            self.connections.remove(protocol)

    def stopFactory(self) -> None:
        super().stopFactory()

        # Shutdown any connections which are still active.
        # These can be long lived HTTP connections which wouldn't normally be closed
        # when calling `shutdown` on the respective `Port`.
        # Closing the connections here is required for us to fully shutdown the
        # `SynapseHomeServer` in order for it to be garbage collected.
        for protocol in self.connections[:]:
            if protocol.transport is not None:
                protocol.transport.loseConnection()
        self.connections.clear()

        # Replace the resource tree with an empty resource to break circular references
        # to the resource tree which holds a bunch of homeserver references. This is
        # important if we try to call `hs.shutdown()` after `start` fails. For some
        # reason, this doesn't seem to be necessary in the normal case where `start`
        # succeeds and we call `hs.shutdown()` later.
        self.resource = Resource()

    def log(self, request: SynapseRequest) -> None:  # type: ignore[override]
        pass


@attr.s(auto_attribs=True, frozen=True, slots=True)
class RequestInfo:
    user_agent: str | None
    ip: str

class StagedUploadFile:
    """A request-body file staged on the same filesystem as the media store.

    The request writes each body chunk here. The media repository can then
    atomically move this file into its final location instead of copying the
    complete request body a second time.
    """

    synapse_staged_upload = True

    def __init__(self, media_store_directory: str):
        staging_directory = os.path.join(media_store_directory, ".incoming")
        os.makedirs(staging_directory, mode=0o700, exist_ok=True)
        fd, self.path = tempfile.mkstemp(
            prefix="upload-", suffix=".part", dir=staging_directory
        )
        self._file = os.fdopen(fd, "w+b", buffering=1024 * 1024)
        self._hash = hashlib.sha256()
        self._claimed = False

    def write(self, data: bytes) -> int:
        written = self._file.write(data)
        if written != len(data):
            raise OSError("Short write while receiving media upload")
        self._hash.update(data)
        return written

    def read(self, size: int = -1) -> bytes:
        return self._file.read(size)

    def seek(self, offset: int, whence: int = 0) -> int:
        return self._file.seek(offset, whence)

    def tell(self) -> int:
        return self._file.tell()

    def flush(self) -> None:
        if not self._file.closed:
            self._file.flush()

    def close(self) -> None:
        if not self._file.closed:
            self._file.close()

    @property
    def closed(self) -> bool:
        return self._file.closed

    @property
    def sha256(self) -> str:
        return self._hash.hexdigest()

    def claim(self) -> None:
        """Transfer cleanup responsibility to MediaStorage."""
        self._claimed = True

    def cleanup_if_unclaimed(self) -> None:
        if not self._claimed:
            self.cleanup()

    def cleanup(self) -> None:
        self.close()
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("Unable to remove abandoned media upload staging file %s", self.path, exc_info=True)

_next_request_seq = 0


class ContentLengthError(SynapseError):
    """Raised when content-length validation fails."""


class SynapseRequest(Request):
    """Class which encapsulates an HTTP request to synapse.

    All of the requests processed in synapse are of this type.

    It extends twisted's twisted.web.server.Request, and adds:
     * Unique request ID
     * A log context associated with the request
     * Redaction of access_token query-params in __repr__
     * Logging at start and end
     * Metrics to record CPU, wallclock and DB time by endpoint.
     * A limit to the size of request which will be accepted

    It also provides a method `processing`, which returns a context manager. If this
    method is called, the request won't be logged until the context manager is closed;
    this is useful for asynchronous request handlers which may go on processing the
    request even after the client has disconnected.

    Attributes:
        logcontext: the log context for this request
    """

    def __init__(
        self,
        channel: HTTPChannel,
        site: "SynapseSite",
        our_server_name: str,
        *args: Any,
        max_request_body_size: int = 1024,
        request_id_header: str | None = None,
        **kw: Any,
    ):
        super().__init__(channel, *args, **kw)
        self.our_server_name = our_server_name
        self._max_request_body_size = max_request_body_size
        self.request_id_header = request_id_header
        self.synapse_site = site
        self.reactor = site.reactor
        self._channel = channel  # this is used by the tests
        self.start_time = 0.0

        # The requester, if authenticated. For federation requests this is the
        # server name, for client requests this is the Requester object.
        self._requester: Requester | str | None = None

        # An opentracing span for this request. Will be closed when the request is
        # completely processed.
        self._opentracing_span: "opentracing.Span | None" = None

        # we can't yet create the logcontext, as we don't know the method.
        self.logcontext: LoggingContext | None = None

        # The `Deferred` to cancel if the client disconnects early and
        # `is_render_cancellable` is set. Expected to be set by `Resource.render`.
        self.render_deferred: "Deferred[None]" | None = None
        # A boolean indicating whether `render_deferred` should be cancelled if the
        # client disconnects early. Expected to be set by the coroutine started by
        # `Resource.render`, if rendering is asynchronous.
        self.is_render_cancellable: bool = False

        global _next_request_seq
        self.request_seq = _next_request_seq
        _next_request_seq += 1

        # whether an asynchronous request handler has called processing()
        self._is_processing = False

        # the time when the asynchronous request handler completed its processing
        self._processing_finished_time: float | None = None

        # what time we finished sending the response to the client (or the connection
        # dropped)
        self.finish_time: float | None = None

    def __repr__(self) -> str:
        # We overwrite this so that we don't log ``access_token``
        return "<%s at 0x%x method=%r uri=%r clientproto=%r site=%r>" % (
            self.__class__.__name__,
            id(self),
            self.get_method(),
            self.get_redacted_uri(),
            self.clientproto.decode("ascii", errors="replace"),
            self.synapse_site.site_tag,
        )

    def _respond_with_error(self, synapse_error: SynapseError) -> None:
        """Send an error response and close the connection."""
        self.setResponseCode(synapse_error.code)
        error_response_bytes = json.dumps(synapse_error.error_dict(None)).encode()

        self.responseHeaders.setRawHeaders(b"Content-Type", [b"application/json"])
        self.responseHeaders.setRawHeaders(
            b"Content-Length", [f"{len(error_response_bytes)}"]
        )
        self.write(error_response_bytes)
        self.loseConnection()

    def _get_content_length_from_headers(self) -> int | None:
        """Attempts to obtain the `Content-Length` value from the request's headers.

        Returns:
            Content length as `int` if present. Otherwise `None`.

        Raises:
            ContentLengthError: if multiple `Content-Length` headers are present or the
                value is not an `int`.
        """
        content_length_headers = self.requestHeaders.getRawHeaders(b"Content-Length")
        if content_length_headers is None:
            return None

        # If there are multiple `Content-Length` headers return an error.
        # We don't want to even try to pick the right one if there are multiple
        # as we could run into problems similar to request smuggling vulnerabilities
        # which rely on the mismatch of how different systems interpret information.
        if len(content_length_headers) != 1:
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                "Multiple Content-Length headers received",
                Codes.UNKNOWN,
            )

        try:
            return int(content_length_headers[0])
        except (ValueError, TypeError):
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                "Content-Length header value is not a valid integer",
                Codes.UNKNOWN,
            )

    def _validate_content_length(self) -> None:
        """Validate Content-Length header and actual content size.

        Raises:
            ContentLengthError: If validation fails.
        """
        # we should have a `content` by now.
        assert self.content, "_validate_content_length() called before gotLength()"
        content_length = self._get_content_length_from_headers()

        if content_length is None:
            return

        actual_content_length = self.content.tell()

        if content_length > self._max_request_body_size:
            logger.info(
                "Rejecting request from %s because Content-Length %d exceeds maximum size %d: %s %s",
                self.client,
                content_length,
                self._max_request_body_size,
                self.get_method(),
                self.get_redacted_uri(),
            )
            raise ContentLengthError(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                f"Request content is too large (>{self._max_request_body_size})",
                Codes.TOO_LARGE,
            )

        if content_length != actual_content_length:
            comparison = (
                "smaller" if content_length < actual_content_length else "larger"
            )
            logger.info(
                "Rejecting request from %s because Content-Length %d is %s than the request content size %d: %s %s",
                self.client,
                content_length,
                comparison,
                actual_content_length,
                self.get_method(),
                self.get_redacted_uri(),
            )
            raise ContentLengthError(
                HTTPStatus.BAD_REQUEST,
                f"Rejecting request as the Content-Length header value {content_length} "
                f"is {comparison} than the actual request content size {actual_content_length}",
                Codes.UNKNOWN,
            )

    # Twisted machinery: this method is called by the Channel once the full request has
    # been received, to dispatch the request to a resource.
    def requestReceived(self, command: bytes, path: bytes, version: bytes) -> None:
        # In the case of a Content-Length header being present, and it's value being too
        # large, throw a proper error to make debugging issues due to overly large requests much
        # easier. Currently we handle such cases in `handleContentChunk` and abort the
        # connection without providing a proper HTTP response.
        #
        # Attempting to write an HTTP response from within `handleContentChunk` does not
        # work, so the code here has been added to at least provide a response in the
        # case of the Content-Length header being present.
        self.method, self.uri = command, path
        self.clientproto = version

        try:
            self._validate_content_length()
        except ContentLengthError as e:
            self._respond_with_error(e)
            return

        # We're patching Twisted to bail/abort early when we see someone trying to upload
        # `multipart/form-data` so we can avoid Twisted parsing the entire request body into
        # in-memory (specific problem of this specific `Content-Type`). This protects us
        # from an attacker uploading something bigger than the available RAM and crashing
        # the server with a `MemoryError`, or carefully block just enough resources to cause
        # all other requests to fail.
        #
        # FIXME: This can be removed once Twisted releases a fix and we update to a
        # version that is patched
        # See: https://github.com/element-hq/synapse/security/advisories/GHSA-rfq8-j7rh-8hf2
        if command == b"POST":
            ctype = self.requestHeaders.getRawHeaders(b"content-type")
            if ctype and b"multipart/form-data" in ctype[0].lower():
                logger.warning(
                    "Aborting connection from %s because `content-type: multipart/form-data` is unsupported: %s %s",
                    self.client,
                    self.get_method(),
                    self.get_redacted_uri(),
                )

                self.code = HTTPStatus.UNSUPPORTED_MEDIA_TYPE.value
                self.code_message = bytes(
                    HTTPStatus.UNSUPPORTED_MEDIA_TYPE.phrase, "ascii"
                )

                # FIXME: Return a better error response here similar to the
                # `error_response_json` returned in other code paths here.
                self.responseHeaders.setRawHeaders(b"Content-Length", [b"0"])
                self.write(b"")
                self.loseConnection()
                return
        return super().requestReceived(command, path, version)

    def handleContentChunk(self, data: bytes) -> None:
        # we should have a `content` by now.
        assert self.content, "handleContentChunk() called before gotLength()"
        if self.content.tell() + len(data) > self._max_request_body_size:
            logger.warning(
                "Aborting connection from %s because the request exceeds maximum size: %s %s",
                self.client,
                self.get_method(),
                self.get_redacted_uri(),
            )
            if self.channel:
                self.channel.forceAbortClient()
            return
        super().handleContentChunk(data)

    @property
    def requester(self) -> Requester | str | None:
        return self._requester

    @requester.setter
    def requester(self, value: Requester | str) -> None:
        # Store the requester, and update some properties based on it.

        # This should only be called once.
        assert self._requester is None

        self._requester = value

        # A logging context should exist by now (and have a ContextRequest).
        assert self.logcontext is not None
        assert self.logcontext.request is not None

        (
            requester,
            authenticated_entity,
        ) = self.get_authenticated_entity()
        self.logcontext.request.requester = requester
        # If there's no authenticated entity, it was the requester.
        self.logcontext.request.authenticated_entity = authenticated_entity or requester

    def set_opentracing_span(self, span: "opentracing.Span") -> None:
        """attach an opentracing span to this request

        Doing so will cause the span to be closed when we finish processing the request
        """
        self._opentracing_span = span

    def get_request_id(self) -> str:
        request_id_value = None
        if self.request_id_header:
            request_id_value = self.getHeader(self.request_id_header)

        if request_id_value is None:
            request_id_value = str(self.request_seq)

        return "%s-%s" % (self.get_method(), request_id_value)

    def get_redacted_uri(self) -> str:
        """Gets the redacted URI associated with the request (or placeholder if the URI
        has not yet been received).

        Note: This is necessary as the placeholder value in twisted is str
        rather than bytes, so we need to sanitise `self.uri`.

        Returns:
            The redacted URI as a string.
        """
        uri: bytes | str = self.uri
        if isinstance(uri, bytes):
            uri = uri.decode("ascii", errors="replace")
        return redact_uri(uri)

    def get_method(self) -> str:
        """Gets the method associated with the request (or placeholder if method
        has not yet been received).

        Note: This is necessary as the placeholder value in twisted is str
        rather than bytes, so we need to sanitise `self.method`.

        Returns:
            The request method as a string.
        """
        method: bytes | str = self.method
        if isinstance(method, bytes):
            return self.method.decode("ascii")
        return method

    def get_authenticated_entity(self) -> tuple[str | None, str | None]:
        """
        Get the "authenticated" entity of the request, which might be the user
        performing the action, or a user being puppeted by a server admin.

        Returns:
            A tuple:
                The first item is a string representing the user making the request.

                The second item is a string or None representing the user who
                authenticated when making this request. See
                Requester.authenticated_entity.
        """
        # Convert the requester into a string that we can log
        if isinstance(self._requester, str):
            return self._requester, None
        elif isinstance(self._requester, Requester):
            requester = self._requester.user.to_string()
            authenticated_entity = self._requester.authenticated_entity

            # If this is a request where the target user doesn't match the user who
            # authenticated (e.g. and admin is puppetting a user) then we return both.
            if requester != authenticated_entity:
                return requester, authenticated_entity

            return requester, None
        elif self._requester is not None:
            # This shouldn't happen, but we log it so we don't lose information
            # and can see that we're doing something wrong.
            return repr(self._requester), None  # type: ignore[unreachable]

        return None, None

    def render(self, resrc: Resource) -> None:
        # this is called once a Resource has been found to serve the request; in our
        # case the Resource in question will normally be a JsonResource.

        # Create a LogContext for this request
        #
        # We only care about associating logs and tallying up metrics at the per-request
        # level so we don't worry about setting the `parent_context`; preventing us from
        # unnecessarily piling up metrics on the main process's context.
        request_id = self.get_request_id()
        self.logcontext = LoggingContext(
            name=request_id,
            server_name=self.our_server_name,
            request=ContextRequest(
                request_id=request_id,
                ip_address=self.get_client_ip_if_available(),
                site_tag=self.synapse_site.site_tag,
                # The requester is going to be unknown at this point.
                requester=None,
                authenticated_entity=None,
                method=self.get_method(),
                url=self.get_redacted_uri(),
                protocol=self.clientproto.decode("ascii", errors="replace"),
                user_agent=get_request_user_agent(self),
            ),
        )

        # override the Server header which is set by twisted
        self.setHeader("Server", self.synapse_site.server_version_string)

        with PreserveLoggingContext(self.logcontext):
            # we start the request metrics timer here with an initial stab
            # at the servlet name. For most requests that name will be
            # JsonResource (or a subclass), and JsonResource._async_render
            # will update it once it picks a servlet.
            servlet_name = resrc.__class__.__name__
            self._started_processing(servlet_name)

            Request.render(self, resrc)

            # record the arrival of the request *after*
            # dispatching to the handler, so that the handler
            # can update the servlet name in the request
            # metrics
            requests_counter.labels(
                method=self.get_method(),
                servlet=self.request_metrics.name,
                **{SERVER_NAME_LABEL: self.our_server_name},
            ).inc()

    @contextlib.contextmanager
    def processing(self) -> Generator[None, None, None]:
        """Record the fact that we are processing this request.

        Returns a context manager; the correct way to use this is:

        async def handle_request(request):
            with request.processing("FooServlet"):
                await really_handle_the_request()

        Once the context manager is closed, the completion of the request will be logged,
        and the various metrics will be updated.
        """
        if self._is_processing:
            raise RuntimeError("Request is already processing")
        self._is_processing = True

        try:
            yield
        except Exception:
            # this should already have been caught, and sent back to the client as a 500.
            logger.exception(
                "Asynchronous message handler raised an uncaught exception"
            )
        finally:
            # the request handler has finished its work and either sent the whole response
            # back, or handed over responsibility to a Producer.

            self._processing_finished_time = time.time()
            self._is_processing = False

            if self._opentracing_span:
                self._opentracing_span.log_kv({"event": "finished processing"})

            # if we've already sent the response, log it now; otherwise, we wait for the
            # response to be sent.
            if self.finish_time is not None:
                self._finished_processing()

    def finish(self) -> None:
        """Called when all response data has been written to this Request.

        Overrides twisted.web.server.Request.finish to record the finish time and do
        logging.
        """
        self.finish_time = time.time()
        Request.finish(self)
        if self._opentracing_span:
            self._opentracing_span.log_kv({"event": "response sent"})
        if not self._is_processing:
            assert self.logcontext is not None
            with PreserveLoggingContext(self.logcontext):
                self._finished_processing()

    def connectionLost(self, reason: Failure | Exception) -> None:
        """Called when the client connection is closed before the response is written.

        Overrides twisted.web.server.Request.connectionLost to record the finish time and
        do logging.
        """
        # There is a bug in Twisted where reason is not wrapped in a Failure object
        # Detect this and wrap it manually as a workaround
        # More information: https://github.com/matrix-org/synapse/issues/7441
        if not isinstance(reason, Failure):
            reason = Failure(reason)

        self.finish_time = time.time()
        Request.connectionLost(self, reason)

        if self.logcontext is None:
            logger.info(
                "Connection from %s lost before request headers were read", self.client
            )
            return

        # we only get here if the connection to the client drops before we send
        # the response.
        #
        # It's useful to log it here so that we can get an idea of when
        # the client disconnects.
        with PreserveLoggingContext(self.logcontext):
            logger.info("Connection from client lost before response was sent")

            if self._opentracing_span:
                self._opentracing_span.log_kv(
                    {"event": "client connection lost", "reason": str(reason.value)}
                )

            if self._is_processing:
                if self.is_render_cancellable:
                    if self.render_deferred is not None:
                        # Throw a cancellation into the request processing, in the hope
                        # that it will finish up sooner than it normally would.
                        # The `self.processing()` context manager will call
                        # `_finished_processing()` when done.
                        with PreserveLoggingContext():
                            self.render_deferred.cancel()
                    else:
                        logger.error(
                            "Connection from client lost, but have no Deferred to "
                            "cancel even though the request is marked as cancellable."
                        )
            else:
                self._finished_processing()

    def _started_processing(self, servlet_name: str) -> None:
        """Record the fact that we are processing this request.

        This will log the request's arrival. Once the request completes,
        be sure to call finished_processing.

        Args:
            servlet_name: the name of the servlet which will be
                processing this request. This is used in the metrics.

                It is possible to update this afterwards by updating
                self.request_metrics.name.
        """
        self.start_time = time.time()
        self.request_metrics = RequestMetrics(our_server_name=self.our_server_name)
        self.request_metrics.start(
            self.start_time, name=servlet_name, method=self.get_method()
        )

        self.synapse_site.access_logger.debug(
            "%s - %s - Received request: %s %s",
            self.get_client_ip_if_available(),
            self.synapse_site.site_tag,
            self.get_method(),
            self.get_redacted_uri(),
        )

    def _finished_processing(self) -> None:
        """Log the completion of this request and update the metrics"""
        assert self.logcontext is not None
        assert self.finish_time is not None

        usage = self.logcontext.get_resource_usage()

        if self._processing_finished_time is None:
            # we completed the request without anything calling processing()
            self._processing_finished_time = time.time()

        # the time between receiving the request and the request handler finishing
        processing_time = self._processing_finished_time - self.start_time

        # the time between the request handler finishing and the response being sent
        # to the client (nb may be negative)
        response_send_time = self.finish_time - self._processing_finished_time

        user_agent = get_request_user_agent(self, "-")

        # int(self.code) looks redundant, because self.code is already an int.
        # But self.code might be an HTTPStatus (which inherits from int)---which has
        # a different string representation. So ensure we really have an integer.
        code = str(int(self.code))
        if not self.finished:
            # we didn't send the full response before we gave up (presumably because
            # the connection dropped)
            code += "!"

        log_level = logging.INFO if self._should_log_request() else logging.DEBUG

        # If this is a request where the target user doesn't match the user who
        # authenticated (e.g. and admin is puppetting a user) then we log both.
        requester, authenticated_entity = self.get_authenticated_entity()
        if authenticated_entity:
            requester = f"{authenticated_entity}|{requester}"

        # Updates to this log line should also be reflected in our docs,
        # `docs/usage/administration/request_log.md`
        self.synapse_site.access_logger.log(
            log_level,
            "%s - %s - {%s}"
            " Processed request: %.3fsec/%.3fsec ru=(%.3fsec, %.3fsec) db=(%.3fsec/%.3fsec/%d)"
            ' %sB %s "%s %s %s" "%s" [%d dbevts]',
            self.get_client_ip_if_available(),
            self.synapse_site.site_tag,
            requester,
            processing_time,
            response_send_time,
            usage.ru_utime,
            usage.ru_stime,
            usage.db_sched_duration_sec,
            usage.db_txn_duration_sec,
            int(usage.db_txn_count),
            self.sentLength,
            code,
            self.get_method(),
            self.get_redacted_uri(),
            self.clientproto.decode("ascii", errors="replace"),
            user_agent,
            usage.evt_db_fetch_count,
        )

        # complete the opentracing span, if any.
        if self._opentracing_span:
            self._opentracing_span.finish()

        try:
            self.request_metrics.stop(self.finish_time, self.code, self.sentLength)
        except Exception as e:
            logger.warning("Failed to stop metrics: %r", e)

    def _should_log_request(self) -> bool:
        """Whether we should log at INFO that we processed the request."""
        if self.path == b"/health":
            return False

        if self.method == b"OPTIONS":
            return False

        return True

    def get_client_ip_if_available(self) -> str:
        """Logging helper. Return something useful when a client IP is not retrievable
        from a unix socket.

        In practice, this returns the socket file path on a SynapseRequest if using a
        unix socket and the normal IP address for TCP sockets.

        """
        # getClientAddress().host returns a proper IP address for a TCP socket. But
        # unix sockets have no concept of IP addresses or ports and return a
        # UNIXAddress containing a 'None' value. In order to get something usable for
        # logs(where this is used) get the unix socket file. getHost() returns a
        # UNIXAddress containing a value of the socket file and has an instance
        # variable of 'name' encoded as a byte string containing the path we want.
        # Decode to utf-8 so it looks nice.
        if isinstance(self.getClientAddress(), UNIXAddress):
            return self.getHost().name.decode("utf-8")
        else:
            return self.getClientAddress().host

    def request_info(self) -> "RequestInfo":
        h = self.getHeader(b"User-Agent")
        user_agent = h.decode("ascii", "replace") if h else None
        return RequestInfo(user_agent=user_agent, ip=self.get_client_ip_if_available())


class XForwardedForRequest(SynapseRequest):
    """Request object which honours proxy headers

    Extends SynapseRequest to replace getClientIP, getClientAddress, and isSecure with
    information from request headers.
    """

    # the client IP and ssl flag, as extracted from the headers.
    _forwarded_for: "_XForwardedForAddress | None" = None
    _forwarded_https: bool = False

    def requestReceived(self, command: bytes, path: bytes, version: bytes) -> None:
        # this method is called by the Channel once the full request has been
        # received, to dispatch the request to a resource.
        # We can use it to set the IP address and protocol according to the
        # headers.
        self._process_forwarded_headers()
        return super().requestReceived(command, path, version)

    def _process_forwarded_headers(self) -> None:
        headers = self.requestHeaders.getRawHeaders(b"x-forwarded-for")
        if not headers:
            return

        # for now, we just use the first x-forwarded-for header. Really, we ought
        # to start from the client IP address, and check whether it is trusted; if it
        # is, work backwards through the headers until we find an untrusted address.
        # see https://github.com/matrix-org/synapse/issues/9471
        self._forwarded_for = _XForwardedForAddress(
            headers[0].split(b",")[0].strip().decode("ascii")
        )

        # if we got an x-forwarded-for header, also look for an x-forwarded-proto header
        header = self.getHeader(b"x-forwarded-proto")
        if header is not None:
            self._forwarded_https = header.lower() == b"https"
        else:
            # this is done largely for backwards-compatibility so that people that
            # haven't set an x-forwarded-proto header don't get a redirect loop.
            logger.warning(
                "forwarded request lacks an x-forwarded-proto header: assuming https"
            )
            self._forwarded_https = True

    def isSecure(self) -> bool:
        if self._forwarded_https:
            return True
        return super().isSecure()

    def getClientIP(self) -> str:
        """
        Return the IP address of the client who submitted this request.

        This method is deprecated.  Use getClientAddress() instead.
        """
        if self._forwarded_for is not None:
            return self._forwarded_for.host
        return super().getClientIP()

    def getClientAddress(self) -> IAddress:
        """
        Return the address of the client who submitted this request.
        """
        if self._forwarded_for is not None:
            return self._forwarded_for
        return super().getClientAddress()


@implementer(IAddress)
@attr.s(frozen=True, slots=True, auto_attribs=True)
class _XForwardedForAddress:
    host: str


class SynapseProtocol(HTTPChannel):
    """
    Synapse-specific twisted http Protocol.

    This is a small wrapper around the twisted HTTPChannel so we can track active
    connections in order to close any outstanding connections on shutdown.
    """

    def __init__(
        self,
        site: "SynapseSite",
        our_server_name: str,
        max_request_body_size: int,
        request_id_header: str | None,
        request_class: type,
    ):
        super().__init__()
        self.factory: SynapseSite = site
        self.site = site
        self.our_server_name = our_server_name
        self.max_request_body_size = max_request_body_size
        self.request_id_header = request_id_header
        self.request_class = request_class

    def connectionMade(self) -> None:
        """
        Called when a connection is made.

        This may be considered the initializer of the protocol, because
        it is called when the connection is completed.

        Add the connection to the factory's connection list when it's established.
        """
        super().connectionMade()
        self.factory.addConnection(self)

    def connectionLost(self, reason: Failure) -> None:  # type: ignore[override]
        """
        Called when the connection is shut down.

        Clear any circular references here, and any external references to this
        Protocol. The connection has been closed. In our case, we need to remove the
        connection from the factory's connection list, when it's lost.
        """
        super().connectionLost(reason)
        self.factory.removeConnection(self)

    def requestFactory(self, http_channel: HTTPChannel, queued: bool) -> SynapseRequest:  # type: ignore[override]
        """
        A callable used to build `twisted.web.iweb.IRequest` objects.

        Use our own custom SynapseRequest type instead of the regular
        twisted.web.server.Request.
        """
        return self.request_class(
            self,
            self.factory,
            our_server_name=self.our_server_name,
            max_request_body_size=self.max_request_body_size,
            queued=queued,
            request_id_header=self.request_id_header,
        )


class SynapseSite(ProxySite):
    """
    Synapse-specific twisted http Site

    This does two main things.

    First, it replaces the requestFactory in use so that we build SynapseRequests
    instead of regular t.w.server.Requests. All of the  constructor params are really
    just parameters for SynapseRequest.

    Second, it inhibits the log() method called by Request.finish, since SynapseRequest
    does its own logging.
    """

    def __init__(
        self,
        *,
        logger_name: str,
        site_tag: str,
        config: ListenerConfig,
        resource: IResource,
        server_version_string: str,
        max_request_body_size: int,
        reactor: ISynapseReactor,
        hs: "HomeServer",
    ):
        """

        Args:
            logger_name:  The name of the logger to use for access logs.
            site_tag:  A tag to use for this site - mostly in access logs.
            config:  Configuration for the HTTP listener corresponding to this site
            resource:  The base of the resource tree to be used for serving requests on
                this site
            server_version_string: A string to present for the Server header
            max_request_body_size: Maximum request body length to allow before
                dropping the connection
            reactor: reactor to be used to manage connection timeouts
        """
        super().__init__(
            resource=resource,
            reactor=reactor,
            hs=hs,
        )

        self.site_tag = site_tag
        self.reactor: ISynapseReactor = reactor
        self.server_name = hs.hostname

        assert config.http_options is not None
        proxied = config.http_options.x_forwarded
        self.request_class = XForwardedForRequest if proxied else SynapseRequest

        self.request_id_header = config.http_options.request_id_header
        self.max_request_body_size = max_request_body_size

        self.access_logger = logging.getLogger(logger_name)
        self.server_version_string = server_version_string.encode("ascii")
        self.connections: list[Protocol] = []

    # Twisted 26.4.0 types HTTPFactory.buildProtocol as returning its concrete
    # `_GenericHTTPChannelProtocol` wrapper. We intentionally return our own HTTPChannel
    # subclass instead. Thus we add a type-ignore.
    def buildProtocol(self, addr: Optional[IAddress]) -> SynapseProtocol:  # type: ignore[override]
        protocol = SynapseProtocol(
            self,
            self.server_name,
            self.max_request_body_size,
            self.request_id_header,
            self.request_class,
        )
        return protocol

    def addConnection(self, protocol: Protocol) -> None:
        self.connections.append(protocol)

    def removeConnection(self, protocol: Protocol) -> None:
        if protocol in self.connections:
            self.connections.remove(protocol)

    def stopFactory(self) -> None:
        super().stopFactory()

        # Shutdown any connections which are still active.
        # These can be long lived HTTP connections which wouldn't normally be closed
        # when calling `shutdown` on the respective `Port`.
        # Closing the connections here is required for us to fully shutdown the
        # `SynapseHomeServer` in order for it to be garbage collected.
        for protocol in self.connections[:]:
            if protocol.transport is not None:
                protocol.transport.loseConnection()
        self.connections.clear()

        # Replace the resource tree with an empty resource to break circular references
        # to the resource tree which holds a bunch of homeserver references. This is
        # important if we try to call `hs.shutdown()` after `start` fails. For some
        # reason, this doesn't seem to be necessary in the normal case where `start`
        # succeeds and we call `hs.shutdown()` later.
        self.resource = Resource()

    def log(self, request: SynapseRequest) -> None:  # type: ignore[override]
        pass


@attr.s(auto_attribs=True, frozen=True, slots=True)
class RequestInfo:
    user_agent: str | None
    ip: str
