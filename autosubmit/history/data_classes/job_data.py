#!/usr/bin/env python3

# Copyright 2015-2020 Earth Sciences Department, BSC-CNS
# This file is part of Autosubmit.

# Autosubmit is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

# Autosubmit is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.

# You should have received a copy of the GNU General Public License
# along with Autosubmit.  If not, see <http://www.gnu.org/licenses/>.

from datetime import datetime, timedelta
from json import loads

from mypy.types import LiteralType

import autosubmit.database.models.records as Models
import autosubmit.history.utils as HUtils


class JobData:
    """
    Robust representation of a row in the job_data table of the experiment history database.
    """

    def __init__(
            self,
            _id,
            counter: int = 1,
            job_name: str = "",
            created = None,
            modified = None,
            submit: int = 0,
            start: int = 0,
            finish: int = 0,
            status: str = "UNKNOWN",
            rowtype: int = 0,
            ncpus: int = 0,
            wallclock: str = "00:00",
            qos: str = "debug",
            energy: float = 0.0,
            date: str = "",
            section: str | None = "",
            member: str = "",
            chunk: int = 0,
            last: int = 1,
            platform: str = "NA",
            job_id: int | LiteralType = 0,
            extra_data: str = "",
            nnodes: int = 0,
            run_id=None,
            MaxRSS: float = 0.0,
            AveRSS: float = 0.0,
            out: str = "",
            err: str = "",
            rowstatus: int = Models.RowStatus.INITIAL,
            children: str | list = "",
            platform_output: str = "",
            workflow_commit: str = "",
            split=None,
            splits=None,
            fail_count: int = 0,
    ):
        """Initialize JobData with all job tracking fields."""
        self._id = _id
        self.counter = counter
        self.job_name = job_name
        self.created = HUtils.get_current_datetime_if_none(created)
        self.modified = HUtils.get_current_datetime_if_none(modified)
        self._submit = submit
        self._start = start
        self._finish = finish
        self.status = status
        self.rowtype = rowtype
        self.ncpus = ncpus
        self.wallclock = wallclock
        self.qos = qos if qos else "debug"
        self._energy = round(energy, 2) if energy else 0
        self.date = date if date else ""
        self.section = section or ""
        self.member = member if member else ""
        self.chunk = chunk if chunk else 0
        self.last = last
        self._platform = platform if platform and len(
            platform) > 0 else "NA"
        self.job_id = job_id if job_id else 0
        # TODO jobs_data wilmer did this part... need to check that is loading yaml.
        self.extra_data_parsed = {}  # Fail fast
        try:
            if extra_data != "":
                self.extra_data_parsed = loads(extra_data)
        except Exception:
            self.extra_data_parsed = {}  # Fail fast
        self.extra_data = extra_data
        self.nnodes = nnodes
        self.run_id = run_id
        self.require_update = False
        # DB VERSION 15 attributes
        self.MaxRSS = MaxRSS
        self.AveRSS = AveRSS
        self.out = out if out else ""
        self.err = err if err else ""
        self.rowstatus = rowstatus
        self.children = children  # DB 17
        self.platform_output = platform_output  # DB 17
        self.workflow_commit = workflow_commit
        self.split = int(split) if split is not None else None
        self.splits = int(splits) if splits is not None else None
        self.fail_count = fail_count

    @classmethod
    def from_model(cls, row):
        """ Build JobData from JobDataRow. """
        job_data = cls(row.id,
                       row.counter,
                       row.job_name,
                       row.created,
                       row.modified,
                       row.submit,
                       row.start,
                       row.finish,
                       row.status,
                       row.rowtype,
                       row.ncpus,
                       row.wallclock,
                       row.qos,
                       row.energy,
                       row.date,
                       row.section,
                       row.member,
                       row.chunk,
                       row.last,
                       row.platform,
                       row.job_id,
                       row.extra_data,
                       row.nnodes,
                       row.run_id,
                       row.MaxRSS,
                       row.AveRSS,
                       row.out,
                       row.err,
                       row.rowstatus,
                       row.children,
                       row.platform_output,
                       row.workflow_commit,
                       row.split,
                       row.splits,
                       row.fail_count)
        return job_data

    @property
    def children_list(self):
        children_list = self.children.split(",") if self.children else []
        result = [str(job_name).strip() for job_name in children_list]
        return result

    @property
    def computational_weight(self):
        return round(float(self.running_time * self.ncpus), 4)

    @property
    def submit(self):
        """Returns to submit time timestamp as an integer."""
        return int(self._submit)

    @property
    def start(self):
        """Returns the start time timestamp as an integer."""
        return int(self._start)

    @property
    def finish(self):
        """Returns the finish time timestamp as an integer."""
        return int(self._finish)

    @property
    def platform(self):
        """Returns the name of the platform, "NA" if no platform is set."""
        return self._platform

    @property
    def energy(self):
        """Returns the energy spent value (JOULES) as an integer."""
        return self._energy

    @property
    def wrapper_code(self) -> int:
        """Another name for rowtype"""
        if self.rowtype > 2:
            return self.rowtype
        else:
            return None

    @submit.setter
    def submit(self, submit):
        self._submit = int(submit)

    @start.setter
    def start(self, start):
        self._start = int(start)

    @finish.setter
    def finish(self, finish):
        self._finish = int(finish)

    @platform.setter
    def platform(self, platform):
        self._platform = platform if platform and len(platform) > 0 else ""

    @energy.setter
    def energy(self, energy):
        """Set the energy value. If it is different from the current energy value, an update flag will be activated."""
        if energy > 0:
            if energy != self._energy:
                # print("Updating energy to {0} from {1}.".format(
                #    energy, self._energy))
                self.require_update = True
            self._energy = round(energy, 2)

    # TODO #3306: ``delta_queue_time``, ``delta_running_time``, ``submit_datetime``,
    #       ``start_datetime`` and ``finish_datetime`` are unused in this
    #       repository; remove them once it is confirmed that no external consumer
    #       (e.g. Autosubmit API) relies on them.
    @property
    def delta_queue_time(self):
        """Returns queuing time as a timedelta object."""
        return str(timedelta(seconds=self.queuing_time))

    @property
    def delta_running_time(self):
        """Returns running time as a timedelta object."""
        return str(timedelta(seconds=self.running_time))

    @property
    def submit_datetime(self):
        """Return to submit time as a datetime object, None if submit time equal 0."""
        if self.submit > 0:
            return datetime.fromtimestamp(self.submit)
        return None

    @property
    def start_datetime(self):
        """Return the start time as a datetime object, None if start time equal 0."""
        if self.start > 0:
            return datetime.fromtimestamp(self.start)
        return None

    @property
    def finish_datetime(self):
        """Return the finish time as a datetime object, None if start time equal 0."""
        if self.finish > 0:
            return datetime.fromtimestamp(self.finish)
        return None

    @property
    def running_time(self):
        """Calculates and returns the running time of the job, in seconds.

        :return: Running time in seconds.   
        """
        if self.status in ["RUNNING", "COMPLETED", "FAILED"]:
            return HUtils.calculate_run_time_in_seconds(self.start, self.finish)
        return 1

    @property
    def queuing_time(self):
        """Calculates and returns the queuing time of the job, in seconds.

        :return: Queueing time in seconds.   
        """
        if self.status in ["SUBMITTED", "QUEUING", "RUNNING", "COMPLETED", "HELD", "PREPARED", "FAILED", "SKIPPED"]:
            return HUtils.calculate_queue_time_in_seconds(self.submit, self.start)
        return 0
