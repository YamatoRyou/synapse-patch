import os
import tempfile
from pathlib import Path
from types import SimpleNamespace
from twisted.trial.unittest import TestCase
from unittest import mock

from twisted.internet import defer

from synapse.api.errors import NotFoundError, SynapseError
from synapse.http.site import StagedUploadFile
from synapse.media._base import FileInfo
from synapse.media.media_repository import MediaRepository
from synapse.media.media_storage import MediaStorage


class FakeClock:
    def time_msec(self):
        return 100000

    def seconds(self):
        return 100.0

class FakeUser:
    def __init__(self, user_id):
        self.user_id = user_id

    def to_string(self):
        return self.user_id


class FakeSpamChecker:
    NOT_SPAM = object()

    def __init__(self, result=None):
        self.result = result

    async def check_media_file_for_spam(self, file_wrapper, file_info):
        if self.result is None:
            return self.NOT_SPAM
        return self.result


class FakeProvider:
    def __init__(self, name, error=None, effects=None):
        self.name = name
        self.error = error
        self.effects = effects if effects is not None else []

    def __str__(self):
        return self.name

    async def store_file(self, path, file_info):
        self.effects.append((self.name, path, file_info.file_id))
        if self.error is not None:
            raise self.error


class FakeMediaStore:
    def __init__(self, media=None, error=None):
        self.media = media
        self.error = error

    async def get_local_media(self, media_id):
        return self.media

    async def get_is_hash_quarantined(self, sha256):
        return False

    async def store_local_media(self, **kwargs):
        if self.error is not None:
            raise self.error

    async def update_local_media(self, **kwargs):
        if self.error is not None:
            raise self.error


class UploadStorageFailureReviewTestCase(TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)

    def make_staged(self, content, directory=None):
        staged = StagedUploadFile(directory or self.tempdir.name)
        staged.write(content)
        staged.flush()
        staged.seek(0)
        return staged

    def make_storage(self, providers=None, spam_result=None):
        storage = object.__new__(MediaStorage)
        storage.reactor = None
        storage.local_provider = object()
        storage.local_media_directory = self.tempdir.name
        storage.storage_providers = providers or []
        storage.clock = FakeClock()
        storage._spam_checker_module_callbacks = FakeSpamChecker(spam_result)
        storage._file_info_to_path = lambda info: info.file_id
        return storage

    def run_storage(self, storage, staged, media_id):
        info = FileInfo(server_name=None, file_id=media_id)

        def run_inline(reactor, function, *args, **kwargs):
            try:
                return defer.succeed(function(*args, **kwargs))
            except Exception as error:
                return defer.fail(error)

        with mock.patch(
            "synapse.media.media_storage.defer_to_thread",
            new=run_inline,
        ):
            result = defer.ensureDeferred(
                storage.store_staged_file(staged, info)
            )
            return result, os.path.join(self.tempdir.name, media_id)

    def run_storage_with_pending_thread(self, storage, staged, media_id):
        info = FileInfo(server_name=None, file_id=media_id)
        worker = defer.Deferred()
        functions = []

        def pending_thread(reactor, function, *args, **kwargs):
            functions.append(lambda: function(*args, **kwargs))
            return worker

        with mock.patch(
            "synapse.media.media_storage.defer_to_thread",
            new=pending_thread,
        ):
            result = defer.ensureDeferred(
                storage.store_staged_file(staged, info)
            )

        return result, worker, functions

    def test_staged_cleanup_is_idempotent(self):
        staged = self.make_staged(b"cleanup-check")
        path = staged.path

        self.assertTrue(os.path.exists(path))
        staged.cleanup()
        staged.cleanup()

        self.assertFalse(os.path.exists(path))
        self.assertTrue(staged.closed)

    def test_claim_prevents_request_side_cleanup(self):
        staged = self.make_staged(b"claimed")
        path = staged.path

        staged.claim()
        staged.cleanup_if_unclaimed()

        self.assertTrue(os.path.exists(path))

        staged.cleanup()
        self.assertFalse(os.path.exists(path))

    def test_staged_sha256_matches_content(self):
        import hashlib

        content = b"staged-hash-check"
        staged = self.make_staged(content)

        self.assertEqual(
            staged.sha256,
            hashlib.sha256(content).hexdigest(),
        )

        staged.cleanup()

    def test_store_staged_file_success(self):
        staged = self.make_staged(b"successful-upload")
        storage = self.make_storage()

        result, final_path = self.run_storage(
            storage, staged, "success-media"
        )
        self.successResultOf(result)

        self.assertTrue(os.path.isfile(final_path))
        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"successful-upload")

        self.assertFalse(os.path.exists(staged.path))

    def test_cancellation_waits_for_worker_before_staged_cleanup(self):
        staged = self.make_staged(b"cancel-before-worker")
        staged_path = staged.path
        storage = self.make_storage()
        result, worker, functions = self.run_storage_with_pending_thread(
            storage, staged, "cancel-before-worker-media"
        )

        self.assertEqual(len(functions), 1)
        result.cancel()

        self.assertFalse(staged.closed)
        self.assertTrue(os.path.exists(staged_path))

        identity = functions[0]()
        worker.callback(identity)

        self.failureResultOf(result, defer.CancelledError)
        self.assertFalse(os.path.exists(staged_path))
        self.assertTrue(staged.closed)
        self.assertFalse(
            os.path.exists(
                os.path.join(self.tempdir.name, "cancel-before-worker-media")
            )
        )

    def test_cancellation_after_link_waits_for_worker_result(self):
        staged = self.make_staged(b"cancel-after-link")
        staged_path = staged.path
        storage = self.make_storage()
        result, worker, functions = self.run_storage_with_pending_thread(
            storage, staged, "cancel-after-link-media"
        )
        final_path = os.path.join(
            self.tempdir.name,
            "cancel-after-link-media",
        )

        self.assertEqual(len(functions), 1)
        identity = functions[0]()

        self.assertTrue(os.path.isfile(final_path))
        self.assertFalse(os.path.exists(staged_path))

        result.cancel()
        worker.callback(identity)

        self.failureResultOf(result, defer.CancelledError)
        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staged_path))
        self.assertTrue(staged.closed)

    def test_worker_failure_after_cancellation_cleans_staging(self):
        staged = self.make_staged(b"cancel-worker-failure")
        staged_path = staged.path
        storage = self.make_storage()
        result, worker, functions = self.run_storage_with_pending_thread(
            storage, staged, "cancel-worker-failure-media"
        )

        self.assertEqual(len(functions), 1)
        result.cancel()

        self.assertTrue(os.path.exists(staged_path))
        worker.errback(RuntimeError("simulated worker failure"))

        self.failureResultOf(result, RuntimeError)
        self.assertFalse(os.path.exists(staged_path))
        self.assertTrue(staged.closed)
        self.assertFalse(
            os.path.exists(
                os.path.join(self.tempdir.name, "cancel-worker-failure-media")
            )
        )

    def test_repeated_cancellation_still_waits_for_worker(self):
        staged = self.make_staged(b"cancel-repeated")
        staged_path = staged.path
        storage = self.make_storage()
        result, worker, functions = self.run_storage_with_pending_thread(
            storage, staged, "cancel-repeated-media"
        )

        self.assertEqual(len(functions), 1)
        result.cancel()
        result.cancel()

        self.assertTrue(os.path.exists(staged_path))
        self.assertFalse(staged.closed)

        identity = functions[0]()
        worker.callback(identity)

        self.failureResultOf(result, defer.CancelledError)
        self.assertFalse(os.path.exists(staged_path))
        self.assertTrue(staged.closed)
        self.assertFalse(
            os.path.exists(
                os.path.join(self.tempdir.name, "cancel-repeated-media")
            )
        )

    def test_worker_result_delivered_before_cancellation_wins(self):
        staged = self.make_staged(b"worker-wins-race")
        storage = self.make_storage()
        result, worker, functions = self.run_storage_with_pending_thread(
            storage, staged, "worker-wins-race-media"
        )
        final_path = os.path.join(
            self.tempdir.name,
            "worker-wins-race-media",
        )

        self.assertEqual(len(functions), 1)
        identity = functions[0]()
        worker.callback(identity)

        self.assertEqual(self.successResultOf(result), "worker-wins-race-media")
        result.cancel()

        self.assertTrue(os.path.isfile(final_path))
        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"worker-wins-race")
        self.assertFalse(os.path.exists(staged.path))

    def test_spam_checker_failure_removes_final_file(self):
        from synapse.media.media_storage import SpamMediaException

        staged = self.make_staged(b"spam-content")
        storage = self.make_storage(
            spam_result=("M_BAD_CONTENT",)
        )

        result, final_path = self.run_storage(
            storage, staged, "spam-media"
        )
        self.failureResultOf(result, SpamMediaException)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staged.path))

    def test_sync_provider_failure_removes_local_file(self):
        staged = self.make_staged(b"provider-failure")
        provider = FakeProvider(
            "failing-provider",
            error=RuntimeError("provider failure"),
        )
        storage = self.make_storage(providers=[provider])

        result, final_path = self.run_storage(
            storage, staged, "provider-failure-media"
        )
        self.failureResultOf(result, RuntimeError)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staged.path))

    def test_earlier_provider_side_effect_survives_later_failure(self):
        staged = self.make_staged(b"partial-provider")
        effects = []
        first = FakeProvider("provider-one", effects=effects)
        second = FakeProvider(
            "provider-two",
            error=RuntimeError("second provider failed"),
            effects=effects,
        )
        storage = self.make_storage(providers=[first, second])

        result, final_path = self.run_storage(
            storage, staged, "partial-provider-media"
        )
        self.failureResultOf(result, RuntimeError)

        self.assertEqual(
            [entry[0] for entry in effects],
            ["provider-one", "provider-two"],
        )
        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staged.path))

    def make_repository(self, store, storage):
        repository = object.__new__(MediaRepository)
        repository.store = store
        repository.media_storage = storage
        repository.clock = FakeClock()
        repository.server_name = "example.test"
        return repository

    def test_database_insert_failure_removes_new_file(self):
        staged = self.make_staged(b"orphan-after-insert-failure")
        storage = self.make_storage()
        store = FakeMediaStore(
            error=RuntimeError("database insert failed")
        )
        repository = self.make_repository(store, storage)

        def run_inline(reactor, function, *args, **kwargs):
            try:
                return defer.succeed(function(*args, **kwargs))
            except Exception as error:
                return defer.fail(error)

        final_path = os.path.join(
            self.tempdir.name,
            "orphan-media",
        )

        with mock.patch(
            "synapse.media.media_storage.defer_to_thread",
            new=run_inline,
        ):
            result = defer.ensureDeferred(
                repository.create_or_update_content(
                    "application/octet-stream",
                    "orphan.bin",
                    staged,
                    len(b"orphan-after-insert-failure"),
                    FakeUser("@alice:example.test"),
                    media_id="orphan-media",
                    reservation_id="reservation-insert-failure",
                )
            )
            self.failureResultOf(result, RuntimeError)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staged.path))

    def test_placeholder_update_failure_restores_old_file_content(self):
        old_content = b"old-placeholder-file"
        new_content = b"new-placeholder-upload"

        final_path = os.path.join(
            self.tempdir.name,
            "placeholder-media",
        )
        with open(final_path, "wb") as handle:
            handle.write(old_content)

        staged = self.make_staged(new_content)
        storage = self.make_storage()
        store = FakeMediaStore(
            error=RuntimeError("database update failed")
        )
        repository = self.make_repository(store, storage)

        def run_inline(reactor, function, *args, **kwargs):
            try:
                return defer.succeed(function(*args, **kwargs))
            except Exception as error:
                return defer.fail(error)

        with mock.patch(
            "synapse.media.media_storage.defer_to_thread",
            new=run_inline,
        ):
            result = defer.ensureDeferred(
                repository.create_or_update_content(
                    "application/octet-stream",
                    "placeholder.bin",
                    staged,
                    len(new_content),
                    FakeUser("@alice:example.test"),
                    media_id="placeholder-media",
                    reservation_id="reservation-update-failure",
                )
            )
            self.failureResultOf(result, RuntimeError)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), old_content)

        self.assertFalse(os.path.exists(staged.path))

    def test_transaction_rollback_atomically_restores_backup(self):
        from synapse.media.media_storage import StagedMediaFileTransaction

        final_path = os.path.join(self.tempdir.name, "transaction-final")
        backup_path = os.path.join(self.tempdir.name, "transaction-backup")

        with open(final_path, "wb") as handle:
            handle.write(b"new-content")

        with open(backup_path, "wb") as handle:
            handle.write(b"old-content")

        identity_info = os.stat(final_path, follow_symlinks=False)
        transaction = StagedMediaFileTransaction(
            final_path,
            backup_path,
            (identity_info.st_dev, identity_info.st_ino),
        )

        transaction.rollback()

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"old-content")

        self.assertFalse(os.path.exists(backup_path))

    def test_prepare_staged_file_does_not_stat_promoted_path(self):
        staged = self.make_staged(b"prepare-identity")
        storage = self.make_storage()
        info = FileInfo(
            server_name=None,
            file_id="prepare-identity-media",
        )
        final_path = os.path.join(
            self.tempdir.name,
            "prepare-identity-media",
        )

        staged_info = os.stat(staged.path, follow_symlinks=False)
        expected_identity = (staged_info.st_dev, staged_info.st_ino)
        original_stat = os.stat

        def reject_final_path_stat(path, *args, **kwargs):
            if os.fspath(path) == final_path:
                raise OSError("unexpected stat of promoted media path")
            return original_stat(path, *args, **kwargs)

        def run_inline(reactor, function, *args, **kwargs):
            try:
                return defer.succeed(function(*args, **kwargs))
            except Exception as error:
                return defer.fail(error)

        with mock.patch(
            "synapse.media.media_storage.defer_to_thread",
            new=run_inline,
        ):
            with mock.patch(
                "synapse.media.media_storage.os.stat",
                side_effect=reject_final_path_stat,
            ):
                result = defer.ensureDeferred(
                    storage.prepare_staged_file(
                        staged,
                        info,
                        replace_existing=False,
                    )
                )
                transaction = self.successResultOf(result)

        self.assertEqual(transaction.file_identity, expected_identity)
        self.assertEqual(transaction.path, final_path)
        self.assertTrue(os.path.exists(final_path))
        transaction.finalize()

    def test_prepare_failure_during_backup_creation_cleans_staging(self):
        staged = self.make_staged(b"prepare-backup-failure")
        staging_path = staged.path

        final_path = os.path.join(
            self.tempdir.name,
            "existing-placeholder",
        )
        with open(final_path, "wb") as handle:
            handle.write(b"old-placeholder")

        storage = self.make_storage()
        info = FileInfo(
            server_name=None,
            file_id="existing-placeholder",
        )

        with mock.patch(
            "synapse.media.media_storage.tempfile.mkstemp",
            side_effect=OSError("simulated backup creation failure"),
        ):
            result = defer.ensureDeferred(
                storage.prepare_staged_file(
                    staged,
                    info,
                    replace_existing=True,
                )
            )
            self.failureResultOf(result, OSError)

        self.assertFalse(os.path.exists(staging_path))

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"old-placeholder")

    def test_prepare_failure_after_backup_move_restores_old_file(self):
        staged = self.make_staged(b"prepare-store-failure")
        staging_path = staged.path

        final_path = os.path.join(
            self.tempdir.name,
            "restore-placeholder",
        )
        with open(final_path, "wb") as handle:
            handle.write(b"old-placeholder")

        storage = self.make_storage()
        info = FileInfo(
            server_name=None,
            file_id="restore-placeholder",
        )

        async def fail_store(staged_upload, file_info):
            raise OSError("simulated staged store failure")

        with mock.patch.object(
            storage,
            "store_staged_file",
            new=fail_store,
        ):
            result = defer.ensureDeferred(
                storage.prepare_staged_file(
                    staged,
                    info,
                    replace_existing=True,
                )
            )
            self.failureResultOf(result, OSError)

        self.assertFalse(os.path.exists(staging_path))

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"old-placeholder")

    def test_store_staged_file_does_not_overwrite_existing_target(self):
        staged = self.make_staged(b"new-upload")
        storage = self.make_storage()
        final_path = os.path.join(self.tempdir.name, "collision-media")

        with open(final_path, "wb") as handle:
            handle.write(b"existing-media")

        result, returned_path = self.run_storage(
            storage, staged, "collision-media"
        )
        self.failureResultOf(result, FileExistsError)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"existing-media")

        self.assertFalse(os.path.exists(staged.path))
        self.assertEqual(returned_path, final_path)

    def test_concurrent_target_creation_wins_without_being_overwritten(self):
        staged = self.make_staged(b"new-upload")
        storage = self.make_storage()
        final_path = os.path.join(self.tempdir.name, "racing-media")
        real_link = os.link

        def create_competitor_then_link(source, destination):
            with open(destination, "wb") as handle:
                handle.write(b"competitor-media")
            return real_link(source, destination)

        with mock.patch(
            "synapse.media.media_storage.os.link",
            side_effect=create_competitor_then_link,
        ):
            result, _ = self.run_storage(
                storage, staged, "racing-media"
            )
            self.failureResultOf(result, FileExistsError)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"competitor-media")

        self.assertFalse(os.path.exists(staged.path))

    def test_staging_unlink_failure_does_not_remove_promoted_file(self):
        staged = self.make_staged(b"promoted-content")
        storage = self.make_storage()
        final_path = os.path.join(self.tempdir.name, "unlink-failure-media")
        staging_path = staged.path
        real_unlink = os.unlink

        def fail_staging_unlink(path, *args, **kwargs):
            if path == staging_path:
                raise PermissionError("simulated staging unlink failure")
            return real_unlink(path, *args, **kwargs)

        with mock.patch(
            "synapse.media.media_storage.os.unlink",
            side_effect=fail_staging_unlink,
        ):
            result, _ = self.run_storage(
                storage, staged, "unlink-failure-media"
            )
            self.successResultOf(result)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"promoted-content")

        self.assertFalse(os.path.exists(staging_path))

    def test_rollback_refuses_to_remove_replaced_target(self):
        from synapse.media.media_storage import StagedMediaFileTransaction

        final_path = os.path.join(self.tempdir.name, "replaced-final")
        backup_path = os.path.join(self.tempdir.name, "replaced-backup")

        with open(final_path, "wb") as handle:
            handle.write(b"transaction-file")

        with open(backup_path, "wb") as handle:
            handle.write(b"old-backup")

        identity_info = os.stat(final_path, follow_symlinks=False)
        transaction = StagedMediaFileTransaction(
            final_path,
            backup_path,
            (identity_info.st_dev, identity_info.st_ino),
        )

        replacement_path = os.path.join(self.tempdir.name, "replacement")
        with open(replacement_path, "wb") as handle:
            handle.write(b"competitor-file")
        os.replace(replacement_path, final_path)

        self.assertRaises(FileExistsError, transaction.rollback)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"competitor-file")

        with open(backup_path, "rb") as handle:
            self.assertEqual(handle.read(), b"old-backup")

        self.assertFalse(transaction.finished)

    def test_rollback_restore_failure_retains_backup(self):
        from synapse.media.media_storage import StagedMediaFileTransaction

        final_path = os.path.join(self.tempdir.name, "restore-failure-final")
        backup_path = os.path.join(self.tempdir.name, "restore-failure-backup")

        with open(final_path, "wb") as handle:
            handle.write(b"new-file")

        with open(backup_path, "wb") as handle:
            handle.write(b"old-file")

        identity_info = os.stat(final_path, follow_symlinks=False)
        transaction = StagedMediaFileTransaction(
            final_path,
            backup_path,
            (identity_info.st_dev, identity_info.st_ino),
        )

        with mock.patch(
            "synapse.media.media_storage.os.link",
            side_effect=OSError("simulated restore failure"),
        ):
            self.assertRaises(OSError, transaction.rollback)

        self.assertFalse(os.path.exists(final_path))

        with open(backup_path, "rb") as handle:
            self.assertEqual(handle.read(), b"old-file")

        self.assertFalse(transaction.finished)

    def test_prepare_restore_conflict_preserves_competitor_and_backup(self):
        staged = self.make_staged(b"new-upload")
        staging_path = staged.path
        final_path = os.path.join(self.tempdir.name, "restore-conflict-media")

        with open(final_path, "wb") as handle:
            handle.write(b"old-placeholder")

        storage = self.make_storage()
        info = FileInfo(
            server_name=None,
            file_id="restore-conflict-media",
        )

        async def fail_after_competitor_creation(staged_upload, file_info):
            with open(final_path, "wb") as handle:
                handle.write(b"competitor-media")
            raise OSError("simulated store failure")

        with mock.patch.object(
            storage,
            "store_staged_file",
            new=fail_after_competitor_creation,
        ):
            result = defer.ensureDeferred(
                storage.prepare_staged_file(
                    staged,
                    info,
                    replace_existing=True,
                )
            )
            self.failureResultOf(result, OSError)

        with open(final_path, "rb") as handle:
            self.assertEqual(handle.read(), b"competitor-media")

        backups = list(
            (Path(self.tempdir.name) / ".incoming").glob("rollback-*.bak")
        )
        self.assertEqual(len(backups), 1)

        with open(backups[0], "rb") as handle:
            self.assertEqual(handle.read(), b"old-placeholder")

        self.assertFalse(os.path.exists(staging_path))

    def make_verify_repository(self, media, now_ms=100000):
        repository = object.__new__(MediaRepository)
        repository.store = FakeMediaStore(media=media)
        repository.clock = FakeClock()
        repository.clock.now = now_ms / 1000
        repository.unused_expiration_time = 1000
        return repository

    def test_verify_can_upload_accepts_valid_placeholder(self):
        media = SimpleNamespace(
            user_id="@alice:example.test",
            media_length=None,
            created_ts=99000,
        )
        repository = self.make_verify_repository(media)

        result = defer.ensureDeferred(
            repository.verify_can_upload(
                "placeholder",
                FakeUser("@alice:example.test"),
            )
        )
        self.successResultOf(result)

    def test_verify_can_upload_rejects_media_with_content(self):
        media = SimpleNamespace(
            user_id="@alice:example.test",
            media_length=12,
            created_ts=99000,
        )
        repository = self.make_verify_repository(media)

        result = defer.ensureDeferred(
            repository.verify_can_upload(
                "already-filled",
                FakeUser("@alice:example.test"),
            )
        )
        failure = self.failureResultOf(result, SynapseError)
        self.assertEqual(failure.value.code, 409)

    def test_verify_can_upload_rejects_different_owner(self):
        media = SimpleNamespace(
            user_id="@alice:example.test",
            media_length=None,
            created_ts=99000,
        )
        repository = self.make_verify_repository(media)

        result = defer.ensureDeferred(
            repository.verify_can_upload(
                "foreign-placeholder",
                FakeUser("@bob:example.test"),
            )
        )
        failure = self.failureResultOf(result, SynapseError)
        self.assertEqual(failure.value.code, 403)

    def test_verify_can_upload_rejects_expired_placeholder(self):
        media = SimpleNamespace(
            user_id="@alice:example.test",
            media_length=None,
            created_ts=98999,
        )
        repository = self.make_verify_repository(media)

        result = defer.ensureDeferred(
            repository.verify_can_upload(
                "expired-placeholder",
                FakeUser("@alice:example.test"),
            )
        )
        self.failureResultOf(result, NotFoundError)

    def test_verify_can_upload_rejects_unknown_media_id(self):
        repository = self.make_verify_repository(None)

        result = defer.ensureDeferred(
            repository.verify_can_upload(
                "unknown-media",
                FakeUser("@alice:example.test"),
            )
        )
        self.failureResultOf(result, NotFoundError)


if __name__ == "__main__":
    import unittest

    unittest.main()
