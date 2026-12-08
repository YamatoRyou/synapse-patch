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
import shutil
import tempfile
from unittest.mock import MagicMock, patch

from twisted.internet.testing import MemoryReactor

from synapse.media._base import FileInfo
from synapse.media.filepath import MediaFilePaths
from synapse.media.media_storage import MediaStorage
from synapse.media.storage_provider import FileStorageProviderBackend
from synapse.server import HomeServer
from synapse.util.clock import Clock

from tests.unittest import HomeserverTestCase


class MediaStorageStagedUploadTests(HomeserverTestCase):
    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.test_dir = tempfile.mkdtemp(prefix="synapse-staged-upload-tests-")
        self.addCleanup(shutil.rmtree, self.test_dir)

        filepaths = MediaFilePaths(self.test_dir)
        local_provider = FileStorageProviderBackend(hs, self.test_dir)
        self.media_storage = MediaStorage(hs, filepaths, [], local_provider)

    def test_staged_upload_is_cleaned_up_if_path_generation_fails(self) -> None:
        """A claimed staging file must be cleaned up if path generation fails."""
        fd, staged_path = tempfile.mkstemp(dir=self.test_dir)
        os.close(fd)

        staged_upload = MagicMock()
        staged_upload.path = staged_path
        staged_upload.closed = True
        staged_upload.cleanup.side_effect = lambda: os.remove(staged_path)

        with patch.object(
            self.media_storage,
            "_file_info_to_path",
            side_effect=ValueError("simulated path generation failure"),
        ):
            self.get_failure(
                self.media_storage.store_staged_file(
                    staged_upload,
                    FileInfo(None, "some_media_id"),
                ),
                ValueError,
            )

        staged_upload.cleanup.assert_called_once()
        self.assertFalse(os.path.exists(staged_path))
