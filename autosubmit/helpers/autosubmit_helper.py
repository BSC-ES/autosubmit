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

import datetime
import sys
from time import sleep
from typing import Any

from autosubmit.config.configcommon import AutosubmitConfig
from autosubmit.database.db_common import check_experiment_exists
from autosubmit.history.experiment_history import ExperimentHistory
from autosubmit.log.log import AutosubmitCritical, Log

_START_TIME_FORMATS = ("%H:%M:%S", "%Y-%m-%d %H:%M:%S")
"""Formats accepted for the starting time of an experiment."""


def _parse_start_time(start_time: str) -> datetime.datetime:
    """Parse the starting time of an experiment.

    :param start_time: The starting time of an experiment, in one of the accepted formats.
    :return: The starting time of an experiment, as a datetime object.
    :raises ValueError: If the starting time is not in one of the accepted formats.
    """
    now = datetime.datetime.now()
    for date_format in _START_TIME_FORMATS:
        try:
            parsed_time = datetime.datetime.strptime(start_time, date_format)
        except (ValueError, TypeError):
            continue
        if date_format == "%H:%M:%S":
            return parsed_time.replace(year=now.year, month=now.month, day=now.day)
        return parsed_time
    raise ValueError("invalid format")


def handle_start_time(start_time: str | None) -> None:
    """Wait until the supplied time.

    A time without a date (``HH:MM:SS``) is interpreted as today at that time.
    A past time logs a warning and starts immediately.

    :param start_time: The time at which the experiment should start.
    :raises AutosubmitCritical: If the time is in an invalid format.
    """
    if not start_time:
        return

    Log.info("User provided starting time has been detected.")
    try:
        target_date = _parse_start_time(start_time)
    except ValueError:
        # TODO: Should be a custom exception, UserInputException, documented in issue #3158.
        raise AutosubmitCritical(
            "The string input provided as the starting time of your experiment must have the format 'H:M:S' or "
            f"'yyyy-mm-dd H:M:S'. Your input was '{start_time}'.",
            7011,
        )
    now = datetime.datetime.now()
    if target_date < now:
        Log.critical(
            f"You must provide a valid date into the future. Your input was interpreted as "
            f"\'{target_date.strftime('%Y-%m-%d %H:%M:%S')}', which is considered past."
            f"\nCurrent time {now.strftime('%Y-%m-%d %H:%M:%S')}."
        )
        return

    # Starting waiting sequence
    Log.info(
        f"Your experiment will start execution on {target_date.strftime('%Y-%m-%d %H:%M:%S')}\n"
    )
    # Check time every second
    waited = False
    while datetime.datetime.now() < target_date:
        waited = True
        elapsed_time = target_date - datetime.datetime.now()
        sys.stdout.write(f"\r{elapsed_time} until execution starts")
        sys.stdout.flush()
        sleep(1)
    if waited:
        sys.stdout.write("\n")
        sys.stdout.flush()


def handle_start_after(start_after: str, expid: str) -> str | None:
    """Wait until the start_after experiment has finished.

    :param start_after: The expid whose completion triggers this experiment.
    :param expid: The expid being run.
    :return: The ``start_after`` expid when it does not exist, so the caller can
        report it after the console is cleared; ``None`` otherwise.
    """
    if start_after != "" and start_after is not None:
        Log.info("User provided expid completion trigger has been detected.")
        # The user tries to be tricky
        if str(start_after) == str(expid):
            Log.info(
                "Hey! What do you think is going to happen? In theory, "
                "your experiment will run again after it has been completed. Good luck!")
        # Check if experiment exists. If False or None, it does not exist.
        # error_on_inexistence is disabled because a missing experiment must not
        # block the run: it is reported and ignored.
        if not check_experiment_exists(start_after, error_on_inexistence=False):
            return start_after
        # Historical Database: We use the historical database to retrieve the current progress
        # data of the supplied expid (start_after)
        exp_history = ExperimentHistory(start_after)
        if exp_history.is_header_ready() is False:
            Log.critical(
                f"Experiment {start_after} is running a database version which is not supported by the completion "
                f"trigger function. An updated DB version is needed.")
            return None
        Log.info(f"Autosubmit will start monitoring experiment {start_after}. When the number of completed jobs plus "
                 f"suspended jobs becomes equal to the total number of jobs of experiment {start_after}, experiment "
                 f"{expid} will start. Querying every 60 seconds. Status format "
                 f"Completed/Queuing/Running/Suspended/Failed.")
        waiting_for_first_run_reported = False
        current_run = exp_history.manager.get_experiment_run_dc_with_max_id_or_none()
        while not _run_is_completed(current_run):
            if current_run is None:
                if not waiting_for_first_run_reported:
                    Log.warning(f"Experiment {start_after} exists but has not registered a run yet. "
                                f"Autosubmit will keep waiting for it to start before launching experiment {expid}.")
                    waiting_for_first_run_reported = True
                sys.stdout.write(f"\rWaiting for experiment {start_after} to start...")
            else:
                sys.stdout.write(
                    f"\rExperiment {start_after} ({current_run.total} total jobs) status {current_run.completed}/"
                    f"{current_run.queuing}/{current_run.running}/{current_run.suspended}/{current_run.failed}")
            sys.stdout.flush()
            # Update every 60 seconds
            sleep(60)
            current_run = exp_history.manager.get_experiment_run_dc_with_max_id_or_none()
        Log.info(f"Experiment {start_after} finished. Starting experiment {expid}.")
    return None


def _run_is_completed(current_run) -> bool:
    """A run is completed when it was finished and all its jobs reached a terminal state."""
    return bool(
        current_run
        and current_run.finish > 0
        and current_run.total > 0
        and current_run.total == current_run.completed + current_run.suspended
    )


def get_allowed_members(run_members: str, as_conf: AutosubmitConfig) -> list[str] | list[Any]:
    """Check if the members sent are allowed

   :param run_members: str
   :param as_conf: AutosubmitConfig

   :return: dict
    """
    if run_members != "" and run_members is not None:
        allowed_members = run_members.split()
        runs_missing = [run_member for run_member in allowed_members if run_member not in as_conf.get_member_list()]
        if len(runs_missing) > 0:
            raise AutosubmitCritical(
                f"Some of the members ({str(runs_missing)}) in the list of allowed members you supplied do not exist in "
                f"the current list of members specified in the conf files."
                f"\nCurrent list of members: {str(as_conf.get_member_list())}")
        if len(allowed_members) == 0:
            raise AutosubmitCritical(f"Not a valid -rom --run_only_members input: {str(run_members)}")
        return allowed_members
    return []
