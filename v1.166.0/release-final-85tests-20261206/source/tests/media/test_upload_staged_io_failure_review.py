import os
import tempfile
from unittest import mock

from twisted.internet import defer
from twisted.trial.unittest import TestCase

from synapse.http.site import StagedUploadFile
from synapse.media._base import FileInfo
from synapse.media.media_storage import MediaStorage


class FakeClock:
    def time_msec(self):
        return 100000

    def seconds(self):
        return 100.0


class FakeSpamChecker:
    NOT_SPAM = object()

    async def check_media_file_for_spam(self, file_wrapper, file_info):
        return self.NOT_SPAM


class UploadStagedIOFailureReviewTestCase(TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)

    def make_staged(self, content):
        staged = StagedUploadFile(self.tempdir.name)
        staged.write(content)
        staged.flush()
        staged.seek(0)
        return staged

    def make_storage(self):
        storage = object.__new__(MediaStorage)
        storage.reactor = None
        storage.local_provider = object()
        storage.local_media_directory = self.tempdir.name
        storage.storage_providers = []
        storage.clock = FakeClock()
        storage._spam_checker_module_callbacks = FakeSpamChecker()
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

    def test_staging_stat_failure_does_not_promote_file(self):
        staged = self.make_staged(b'staging-stat-failure')
        staging_path = staged.path
        storage = self.make_storage()
        original_stat = os.stat

        def fail_staging_stat(path, *arguments, **keywords):
            if os.fspath(path) == staging_path:
                raise OSError('simulated staging stat failure')
            return original_stat(path, *arguments, **keywords)

        with mock.patch(
            'synapse.media.media_storage.os.stat',
            side_effect=fail_staging_stat,
        ):
            result, final_path = self.run_storage(
                storage, staged, 'staging-stat-failure-media'
            )
            self.failureResultOf(result, OSError)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staging_path))

    def test_link_failure_removes_staging_file(self):
        staged = self.make_staged(b"link-failure")
        staging_path = staged.path
        storage = self.make_storage()

        with mock.patch(
            "synapse.media.media_storage.os.link",
            side_effect=OSError("simulated link failure"),
        ):
            result, final_path = self.run_storage(
                storage, staged, "link-failure-media"
            )
            self.failureResultOf(result, OSError)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staging_path))

    def test_flush_failure_removes_staging_file(self):
        staged = self.make_staged(b"flush-failure")
        staging_path = staged.path
        storage = self.make_storage()

        with mock.patch.object(
            staged,
            "flush",
            side_effect=OSError("simulated flush failure"),
        ):
            result, final_path = self.run_storage(
                storage, staged, "flush-failure-media"
            )
            self.failureResultOf(result, OSError)

        self.assertFalse(os.path.exists(final_path))
        self.assertFalse(os.path.exists(staging_path))

    def test_cleanup_remove_failure_is_logged_and_does_not_raise(self):
        staged = self.make_staged(b"remove-failure")
        staging_path = staged.path

        with mock.patch(
            "synapse.http.site.os.remove",
            side_effect=PermissionError("simulated remove failure"),
        ):
            staged.cleanup()

        self.assertTrue(os.path.exists(staging_path))

        staged.cleanup()
        self.assertFalse(os.path.exists(staging_path))

    def test_cleanup_close_failure_still_attempts_remove(self):
        staged = self.make_staged(b"close-failure")
        staging_path = staged.path

        with mock.patch.object(
            staged,
            "close",
            side_effect=OSError("simulated close failure"),
        ):
            staged.cleanup()

        self.assertFalse(os.path.exists(staging_path))
        staged._file.close()
