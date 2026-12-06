#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#
# Copyright 2026 YamatoRyou
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# See the GNU Affero General Public License for more details:
# <https://www.gnu.org/licenses/agpl-3.0.html>.
#

from twisted.internet import defer
from twisted.internet.testing import MemoryReactor

from synapse.server import HomeServer
from synapse.types import UserID
from synapse.util.clock import Clock

from tests import unittest


class MediaUploadReservationStoreTestCase(unittest.HomeserverTestCase):
    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.store = hs.get_datastores().main
        self.clock = clock
        self.user_id = "@upload:test"
        self.user = UserID.from_string(self.user_id)
        self.get_success(
            self.store.db_pool.simple_insert(
                "users", {"name": self.user_id, "is_guest": 0}
            )
        )

    def _reserve(
        self,
        reservation_id: str,
        media_bytes: int,
        limits: list[tuple[int, int]],
        *,
        expires_in_ms: int = 60_000,
    ) -> bool:
        now_ms = self.clock.time_msec()
        return self.get_success(
            self.store.reserve_local_media_upload(
                reservation_id=reservation_id,
                user_id=self.user_id,
                media_bytes=media_bytes,
                limits=limits,
                now_ms=now_ms,
                expires_ts=now_ms + expires_in_ms,
            )
        )

    def test_quota_reservation_and_release_are_idempotent(self) -> None:
        limits = [(1_000, 86_400_000)]
        self.assertTrue(self._reserve("reservation-1", 700, limits))
        self.assertFalse(self._reserve("reservation-2", 400, limits))

        now_ms = self.clock.time_msec()
        self.assertTrue(
            self.get_success(
                self.store.renew_local_media_upload_reservation(
                    "reservation-1",
                    self.user_id,
                    now_ms,
                    now_ms + 120_000,
                )
            )
        )
        self.assertTrue(
            self.get_success(
                self.store.release_local_media_upload_reservation(
                    "reservation-1", self.user_id, now_ms
                )
            )
        )
        self.assertTrue(
            self.get_success(
                self.store.release_local_media_upload_reservation(
                    "reservation-1", self.user_id, now_ms
                )
            )
        )
        self.assertFalse(self._reserve("reservation-1", 700, limits))

        self.assertTrue(self._reserve("reservation-3", 400, limits))

    def test_all_configured_windows_are_enforced(self) -> None:
        now_ms = self.clock.time_msec()
        self.get_success(
            self.store.db_pool.simple_insert(
                "local_media_repository",
                {
                    "media_id": "existing-media",
                    "user_id": self.user_id,
                    "created_ts": now_ms - 10_000,
                    "media_length": 400,
                },
            )
        )

        # The short window is exceeded even though the longer window has room.
        self.assertFalse(
            self._reserve(
                "short-window-limit",
                200,
                [(500, 60_000), (2_000, 86_400_000)],
            )
        )
        # Exactly reaching the short-window limit is permitted.
        self.assertTrue(
            self._reserve(
                "short-window-boundary",
                100,
                [(500, 60_000), (2_000, 86_400_000)],
            )
        )

        self.get_success(
            self.store.db_pool.simple_insert(
                "local_media_repository",
                {
                    "media_id": "older-media",
                    "user_id": self.user_id,
                    "created_ts": now_ms - 120_000,
                    "media_length": 400,
                },
            )
        )
        # The short window has room, but the longer window is exceeded.
        self.assertFalse(
            self._reserve(
                "long-window-limit",
                200,
                [(1_000, 60_000), (500, 86_400_000)],
            )
        )

    def test_live_reservation_counts_after_its_window_start(self) -> None:
        now_ms = self.clock.time_msec()
        self.get_success(
            self.store.db_pool.simple_insert(
                "local_media_upload_reservations",
                {
                    "reservation_id": "long-running-reservation",
                    "user_id": self.user_id,
                    "media_bytes": 400,
                    "created_ts": now_ms - 7_200_000,
                    "expires_ts": now_ms + 60_000,
                    "state": "reserved",
                },
            )
        )

        # A still-running upload will be committed with a new media timestamp,
        # so its reservation must continue to count in the current window.
        self.assertFalse(
            self._reserve(
                "cross-window-attempt",
                200,
                [(500, 3_600_000)],
            )
        )

    def test_concurrent_reservations_cannot_oversubscribe_quota(self) -> None:
        now_ms = self.clock.time_msec()
        expires_ts = now_ms + 60_000
        limits = [(1_000, 86_400_000)]

        results = self.get_success(
            defer.gatherResults(
                [
                    defer.ensureDeferred(
                        self.store.reserve_local_media_upload(
                            reservation_id=f"concurrent-{index}",
                            user_id=self.user_id,
                            media_bytes=700,
                            limits=limits,
                            now_ms=now_ms,
                            expires_ts=expires_ts,
                        )
                    )
                    for index in range(2)
                ]
            )
        )
        self.assertCountEqual(results, [True, False])

    def test_expired_reservations_are_released_and_pruned(self) -> None:
        now_ms = self.clock.time_msec()
        self.get_success(
            self.store.db_pool.simple_insert(
                "local_media_upload_reservations",
                {
                    "reservation_id": "expired-reservation",
                    "user_id": self.user_id,
                    "media_bytes": 50,
                    "created_ts": now_ms - 10_000,
                    "expires_ts": now_ms - 1,
                    "state": "reserved",
                },
            )
        )

        expired_count = self.get_success(
            self.store.expire_local_media_upload_reservations(now_ms, 1_000)
        )
        self.assertEqual(expired_count, 1)
        state = self.get_success(
            self.store.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": "expired-reservation"},
                "state",
            )
        )
        self.assertEqual(state, "released")

        self.assertFalse(
            self.get_success(
                self.store.renew_local_media_upload_reservation(
                    "expired-reservation",
                    self.user_id,
                    now_ms,
                    now_ms + 60_000,
                )
            )
        )

        self.get_success(
            self.store.expire_local_media_upload_reservations(now_ms + 2_000, 1_000)
        )
        row = self.get_success(
            self.store.db_pool.simple_select_one(
                "local_media_upload_reservations",
                {"reservation_id": "expired-reservation"},
                ("reservation_id",),
                allow_none=True,
            )
        )
        self.assertIsNone(row)

    def test_media_insert_and_reservation_commit_are_atomic(self) -> None:
        self.assertTrue(
            self._reserve("commit-success", 123, [])
        )

        self.get_success(
            self.store.store_local_media(
                media_id="committed-media",
                media_type="application/octet-stream",
                time_now_ms=self.clock.time_msec(),
                upload_name="upload.bin",
                media_length=123,
                user_id=self.user,
                reservation_id="commit-success",
            )
        )

        row = self.get_success(
            self.store.db_pool.simple_select_one(
                "local_media_upload_reservations",
                {"reservation_id": "commit-success"},
                ("state", "media_id"),
            )
        )
        self.assertEqual(row, ("committed", "committed-media"))

    def test_media_insert_rolls_back_on_byte_count_mismatch(self) -> None:
        self.assertTrue(self._reserve("commit-mismatch", 123, []))

        self.get_failure(
            self.store.store_local_media(
                media_id="mismatched-media",
                media_type="application/octet-stream",
                time_now_ms=self.clock.time_msec(),
                upload_name="upload.bin",
                media_length=124,
                user_id=self.user,
                reservation_id="commit-mismatch",
            ),
            ValueError,
        )

        media = self.get_success(
            self.store.get_local_media("mismatched-media")
        )
        self.assertIsNone(media)
        state = self.get_success(
            self.store.db_pool.simple_select_one_onecol(
                "local_media_upload_reservations",
                {"reservation_id": "commit-mismatch"},
                "state",
            )
        )
        self.assertEqual(state, "reserved")

    def test_update_placeholder_and_commit_reservation_together(self) -> None:
        now_ms = self.clock.time_msec()
        placeholder_created_ts = now_ms - 2 * 86_400_000
        self.get_success(
            self.store.db_pool.simple_insert(
                "local_media_repository",
                {
                    "media_id": "placeholder-media",
                    "user_id": self.user_id,
                    "created_ts": placeholder_created_ts,
                    "media_length": None,
                },
            )
        )
        self.assertTrue(self._reserve("commit-placeholder", 64, []))

        self.get_success(
            self.store.update_local_media(
                media_id="placeholder-media",
                media_type="application/octet-stream",
                upload_name="placeholder.bin",
                media_length=64,
                user_id=self.user,
                sha256="0" * 64,
                reservation_id="commit-placeholder",
            )
        )

        row = self.get_success(
            self.store.db_pool.simple_select_one(
                "local_media_upload_reservations",
                {"reservation_id": "commit-placeholder"},
                ("state", "media_id"),
            )
        )
        self.assertEqual(row, ("committed", "placeholder-media"))

        media = self.get_success(self.store.get_local_media("placeholder-media"))
        self.assertIsNotNone(media)
        self.assertEqual(media.created_ts, now_ms)
        self.assertEqual(
            self.get_success(
                self.store.get_media_uploaded_size_for_user(
                    self.user_id, 86_400_000
                )
            ),
            64,
        )
