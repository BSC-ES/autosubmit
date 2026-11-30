# Copyright 2015-2026 Earth Sciences Department, BSC-CNS
#
# This file is part of Autosubmit.
#
# Autosubmit is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# Autosubmit is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with Autosubmit.  If not, see <http://www.gnu.org/licenses/>.

"""Manager for the per-experiment ``user_metrics`` database."""

from datetime import datetime, timezone
from typing import Any

from sqlalchemy.schema import CreateSchema, CreateTable

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.database import session
from autosubmit.database.models.tables import TableRegistry
from autosubmit.database.utils import execute_replace


class UserMetricManager:
    """Store user metrics in the experiment's metrics database."""

    def __init__(self, expid: str):
        self.expid = expid
        self.schema: str | None

        db_path = BasicConfig.expid_tmp_dir(expid).joinpath(f"metrics_{expid}.db")

        if BasicConfig.DATABASE_BACKEND == "postgres":
            # Postgres backend: each experiment has its own schema.
            self.schema = self.expid
        else:
            # SQLite backend: the database is a per-experiment file, so no schema.
            self.schema = None

        self.table_registry = TableRegistry(schema=self.schema)
        self.table = self.table_registry.get("user_metrics")
        self.engine = session.get_engine(db_path=db_path)

        with self.engine.connect() as conn, conn.begin():
            if self.schema:
                conn.execute(CreateSchema(self.schema, if_not_exists=True))
            conn.execute(CreateTable(self.table, if_not_exists=True))

    def store_metric(self, run_id: int, job_name: str, metric_name: str, metric_value: Any):
        """Store the metric value in the database, overwriting it if it already exists.

        :param run_id: The experiment run id.
        :param job_name: The job name.
        :param metric_name: The metric name.
        :param metric_value: The metric value.
        """
        values = {
            "run_id": run_id,
            "job_name": job_name,
            "metric_name": metric_name,
            "metric_value": str(metric_value),
            "modified": datetime.now(tz=timezone.utc).isoformat(timespec="seconds"),
        }
        with self.engine.begin() as conn:
            execute_replace(conn, self.table, values, ["run_id", "job_name", "metric_name"])
