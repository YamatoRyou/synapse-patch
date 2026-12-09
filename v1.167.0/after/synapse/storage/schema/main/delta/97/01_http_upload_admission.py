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

from synapse.storage.database import LoggingTransaction
from synapse.storage.engines import BaseDatabaseEngine


def run_create(txn: LoggingTransaction, database_engine: BaseDatabaseEngine) -> None:
    """Create the persistent state used by HTTP upload admission reservations."""

    txn.execute(
        """
        CREATE TABLE IF NOT EXISTS local_media_upload_reservations (
            reservation_id TEXT NOT NULL PRIMARY KEY,
            user_id TEXT NOT NULL,
            media_bytes BIGINT NOT NULL CHECK (media_bytes >= 0),
            created_ts BIGINT NOT NULL,
            expires_ts BIGINT NOT NULL,
            state TEXT NOT NULL
                CHECK (state IN ('reserved', 'committed', 'released')),
            media_id TEXT,
            finished_ts BIGINT,
            CHECK (expires_ts > created_ts)
        )
        """
    )

    txn.execute(
        """
        CREATE INDEX IF NOT EXISTS local_media_upload_reservations_user_idx
        ON local_media_upload_reservations (
            user_id, state, created_ts, expires_ts
        )
        """
    )

    txn.execute(
        """
        CREATE INDEX IF NOT EXISTS local_media_upload_reservations_expiry_idx
        ON local_media_upload_reservations (state, expires_ts)
        """
    )

    txn.execute(
        """
        CREATE INDEX IF NOT EXISTS local_media_upload_reservations_finished_idx
        ON local_media_upload_reservations (state, finished_ts)
        """
    )
