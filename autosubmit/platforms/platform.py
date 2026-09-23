# Copyright 2015-2025 Earth Sciences Department, BSC-CNS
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

import atexit
import multiprocessing
import queue
import time
import traceback
from abc import ABC
from contextlib import suppress
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Event

# noinspection PyProtectedMember
from os import _exit  # type: ignore
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict

import setproctitle

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.config.runtime import LogRecoveryConfig, resolve_log_recovery_queue_size
from autosubmit.database.managers.job_list import JobsDbManager
from autosubmit.job.job_common import Status
from autosubmit.log.log import AutosubmitCritical, Log
from autosubmit.platforms.execution_mode import ExecutionMode
from autosubmit.platforms.platform_type import PlatformType

if TYPE_CHECKING:
    from multiprocessing.process import BaseProcess

    from autosubmit.config.configcommon import AutosubmitConfig
    from autosubmit.job.job import Job
    from autosubmit.job.job_list import JobList
    from autosubmit.job.job_packages import JobPackageBase


def _init_logs_log_process(as_conf: 'AutosubmitConfig', platform_name: str) -> None:
    Log.set_console_level(as_conf.experiment_data.get("LOG_RECOVERY_CONSOLE_LEVEL", "DEBUG"))
    if as_conf.experiment_data.get("ROOTDIR", None):
        aslogs_path = Path(as_conf.experiment_data["ROOTDIR"], "tmp/ASLOGS")
        Log.set_file(
            str(aslogs_path / f'{platform_name.lower()}_log_recovery.log'), "out",
            as_conf.experiment_data.get("LOG_RECOVERY_FILE_LEVEL", "EVERYTHING"))
        Log.set_file(str(aslogs_path / f'{platform_name.lower()}_log_recovery_err.log'), "err")


def recover_platform_job_logs_wrapper(
        platform: 'Platform',
        recovery_queue: 'CopyQueue',
        worker_event: Event,
        cleanup_event: Event,
        ready_event: Event,
        as_conf: 'AutosubmitConfig'
) -> None:
    """Wrapper function to recover platform job logs.

    :param platform: The platform object responsible for managing the connection and job recovery.
    :param recovery_queue: A multiprocessing queue is used to store jobs for recovery.
    :param worker_event: An event to signal work availability.
    :param cleanup_event: An event to signal clean-up operations.
    :param ready_event: An event the child sets once it has connected successfully.
    :param as_conf: The Autosubmit configuration object containing experiment data.
    """
    # Ignore SIGINT (CTRL+C) in the log recovery child process.
    # Since SIGINT is delivered to the entire process group, ignoring it here prevents
    # a KeyboardInterrupt traceback in this subprocess, allowing the main process to
    # orchestrate a graceful shutdown via the shared clean-up event.
    import signal
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    platform.recovery_queue = recovery_queue
    platform.work_event = worker_event
    platform.cleanup_event = cleanup_event
    platform._log_recovery_ready = ready_event
    BasicConfig.read()
    as_conf.experiment_data = {
        "AS_ENV_PLATFORMS_PATH": as_conf.experiment_data.get("AS_ENV_PLATFORMS_PATH", None),
        "AS_ENV_SSH_CONFIG_PATH": as_conf.experiment_data.get("AS_ENV_SSH_CONFIG_PATH", None),
        "AS_ENV_CURRENT_USER": as_conf.experiment_data.get("AS_ENV_CURRENT_USER", None),
        "ROOTDIR": as_conf.experiment_data.get("ROOTDIR", None),
        "LOG_RECOVERY_CONSOLE_LEVEL": as_conf.experiment_data.get("CONFIG", {}).get("LOG_RECOVERY_CONSOLE_LEVEL",
                                                                                    "DEBUG"),
        "LOG_RECOVERY_FILE_LEVEL": as_conf.experiment_data.get("CONFIG", {}).get("LOG_RECOVERY_FILE_LEVEL",
                                                                                 "EVERYTHING"),
        # CPMIP notification needs EXPERIMENT (for CALENDAR) and MAIL (for NOTIFICATIONS, TO)
        "EXPERIMENT": as_conf.experiment_data.get("EXPERIMENT", {}),
        "MAIL": as_conf.experiment_data.get("MAIL", {}),
    }
    _init_logs_log_process(as_conf, platform.name)
    platform.recover_platform_job_logs()
    # Exit userspace after manually closing ssh sockets, recommended for child processes.
    # The queue() and shared signals should be in charge of the main process.
    _exit(0)


class LogRecoveryJobData(TypedDict):
    """Serialized payload stored in the log recovery queue for a single job."""

    id: int | str | None
    name: str


class CopyQueue(Queue):
    """Queue used to send jobs to the log recovery process."""

    def __init__(self, maxsize: int = -1, ctx: Any = None) -> None:
        """Initialize the queue.

        :param maxsize: Maximum size of the queue. Defaults to -1 (infinite size).
        :param ctx: Context for the queue. Defaults to None.
        """
        super().__init__(maxsize, ctx=ctx)

    @staticmethod
    def job_data(job: 'Job') -> LogRecoveryJobData:
        """Build the lightweight payload stored in the recovery queue for a job.

        :param job: The job to serialize.
        :return: A dictionary with the information required by the recovery process.
        """
        return {
            "id": job.id,
            "name": job.name,
        }


class Platform(ABC):
    """Class to manage the connections to the different platforms.

    Attributes:
        EXECUTION_MODE: The execution mode (DIRECT or BATCH).
        TYPE: The platform type.
        expid: The experiment identifier associated with this platform.
        _name: The platform name.
        config: The platform configuration dictionary.
        pw: Optional authentication password (e.g., for 2FA).
        has_scheduler: Whether the platform is a scheduler wrapper (e.g. ECACCESS wrapping SLURM/PBS).
    """
    # This is a list of the keep_alive events, used to send the signal outside the main loop of Autosubmit
    worker_events: list[Event] = []
    # Shared lock between the main process and a retrieval log process
    lock = multiprocessing.Lock()
    IO_SAFE_WAIT = 60

    TYPE: PlatformType
    EXECUTION_MODE: ExecutionMode

    def __init__(self, expid: str, name: str, config: dict, auth_password: str | list[str] | None = None):
        """Initializes the Platform object with the given experiment ID, platform name, configuration,
        and optional authentication password for two-factor authentication.

        :param expid: The experiment ID associated with the platform.
        :param name: The name of the platform.
        :param config: Configuration dictionary containing platform-specific settings.
        :param auth_password: Optional password for two-factor authentication.
        """
        self._atexit_registered = False
        self.processed_wrapper_logs = None
        self.ctx = multiprocessing.get_context("spawn")
        self.connected = False
        self.expid: str = expid
        self._name: str = name
        self.config = config
        self.tmp_path: Path = Path(self.config.get("LOCAL_ROOT_DIR", "")) / self.expid / self.config.get("LOCAL_TMP_DIR", "")
        self._serial_platform = None
        self._serial_queue = None
        self._serial_partition = None
        self._default_queue = None
        self._partition = None
        self.ec_queue = "hpc"
        self.processors_per_node = None
        self.scratch_free_space: str | None = None
        self.custom_directives: dict | None = None
        self._host = ''
        self._user = ''
        self._project = ''
        self._budget = ''
        self._reservation = ''
        self._exclusivity = ''
        self._scratch = ''
        self._project_dir = ''
        self.temp_dir = ''
        self._root_dir: Path = Path("")
        self.service = None
        self.scheduler = None
        self.directory = None
        self._hyperthreading = False
        self.max_wallclock = '2:00'
        self.total_jobs = 20
        self.max_processors = "480"
        self._allow_arrays = False
        self._allow_wrappers = False
        self._allow_python_jobs = True
        self.mkdir_cmd = None
        self.get_cmd = None
        self.put_cmd = None
        self._submit_hold_cmd = None
        self._submit_command_name = None
        self._submit_cmd = None
        self._submit_cmd_x11 = None
        self._checkhost_cmd = None
        self.cancel_cmd = None
        self.otp_timeout = (
            self.config.get("PLATFORMS", {}).get(self.name.upper(), {}).get("2FA_TIMEOUT", 60 * 5)
        )
        self.two_factor_auth = (
            self.config.get("PLATFORMS", {}).get(self.name.upper(), {}).get("2FA", False)
        )
        self.two_factor_method = (
            self.config.get("PLATFORMS", {}).get(self.name.upper(), {}).get("2FA_METHOD", "token")
        )
        if auth_password is not None and self.two_factor_auth:
            if isinstance(auth_password, list):
                self.pw: str | None = auth_password[0]
            else:
                self.pw = auth_password
        else:
            self.pw = None
        self.max_waiting_jobs = 20
        self.recovery_queue: CopyQueue | None = None
        self.work_event: Event | None = None
        self.cleanup_event: Event | None = None
        self._log_recovery_ready: Event | None = None
        self.log_retrieval_process_active: bool = False
        self.log_recovery_process: BaseProcess | None = None
        # Log recovery resiliency state (see issue #3342).
        self._pending_recovery: dict[str, LogRecoveryJobData] = {}
        self._recovery_consecutive_failures: int = 0
        self._log_recovery_in_backoff: bool = False
        self._log_recovery_retry_at: float = 0.0
        self._log_recovery_started_at: float = 0.0
        self.keep_alive_timeout = 60 * 5  # Useful in case of kill -9
        self.compress_remote_logs: bool = False
        self.remote_logs_compress_type = "gzip"
        self.compression_level = 9
        log_queue_size = 200
        if self.config:
            platform_config: dict = self.config.get("PLATFORMS", {}).get(self.name.upper(), {})
            log_queue_size = resolve_log_recovery_queue_size(self.config, self.name)
            self.compress_remote_logs = platform_config.get("COMPRESS_REMOTE_LOGS", False)
            self.remote_logs_compress_type = platform_config.get("REMOTE_LOGS_COMPRESS_TYPE", "gzip")
            self.compression_level = platform_config.get("COMPRESSION_LEVEL", 9)

        self.log_queue_size = log_queue_size
        self.remote_log_dir: Path = Path("")
        self.has_scheduler: bool = True
        self.IO_SAFE_WAIT = int(
            self.config.get("PLATFORMS", {}).get(self.name.upper(), {}).get("IO_SAFE_WAIT", self.IO_SAFE_WAIT))

    @classmethod
    def update_workers(cls, event_worker):
        # This is visible on all instances simultaneously. Is to send the keep alive signal.
        if event_worker is None:
            return
        with cls.lock:
            try:
                if event_worker not in cls.worker_events:
                    cls.worker_events.append(event_worker)
            except ValueError:
                ...
            except AttributeError as e:
                Log.warning(f"The event couldn't be stored, event has an invalid state: \n{str(e)}")

    @classmethod
    def remove_workers(cls, event_worker: Event) -> None:
        """Remove the given even worker from the list of workers in this class. """
        if event_worker is None:
            return
        with cls.lock:
            try:
                if event_worker in cls.worker_events:
                    cls.worker_events.remove(event_worker)
            except ValueError:
                ...
            except AttributeError as e:
                Log.warning(f"The event couldn't be removed, event has an invalid state: \n{str(e)}")

    @property
    def name(self) -> str:
        """Platform name.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_ARCH
        """
        return self._name

    @name.setter
    def name(self, value: str) -> None:
        self._name = value

    @property
    def host(self) -> str:
        """Platform url.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_HOST
        """
        return self._host

    @host.setter
    def host(self, value: str) -> None:
        self._host = value

    @property
    def user(self) -> str:
        """Platform user.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_USER
        """
        return self._user

    @user.setter
    def user(self, value: str) -> None:
        self._user = value

    @property
    def project(self) -> str:
        """Platform project.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_PROJ
        """
        return self._project

    @project.setter
    def project(self, value: str) -> None:
        self._project = value

    @property
    def budget(self):
        """Platform budget.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_BUDG
        """
        return self._budget

    @budget.setter
    def budget(self, value: str) -> None:
        self._budget = value

    @property
    def reservation(self) -> str:
        """You can configure your reservation id for the given platform.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_RESERVATION
        """
        return self._reservation

    @reservation.setter
    def reservation(self, value: str) -> None:
        self._reservation = value

    @property
    def exclusivity(self) -> str:
        """True if you want to request exclusivity nodes.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_EXCLUSIVITY
        """
        return self._exclusivity

    @exclusivity.setter
    def exclusivity(self, value: str) -> None:
        self._exclusivity = value

    @property
    def hyperthreading(self) -> str | bool | None:
        """Hyperthreading setting ("true"/"false") for this platform.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_HYPERTHREADING
        """
        return self._hyperthreading

    @hyperthreading.setter
    def hyperthreading(self, value: str | bool | None) -> None:
        self._hyperthreading = value

    @property
    def scratch(self) -> str:
        """Platform's scratch folder path.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_SCRATCH_DIR
        """
        return self._scratch

    @scratch.setter
    def scratch(self, value: str) -> None:
        self._scratch = value

    @property
    def project_dir(self) -> str:
        """Platform's project folder path.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_PROJ_DIR
        """
        return self._project_dir

    @project_dir.setter
    def project_dir(self, value: str) -> None:
        self._project_dir = value

    @property
    def root_dir(self) -> Path:
        """Platform's experiment folder path.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_ROOTDIR
        """
        return self._root_dir

    @root_dir.setter
    def root_dir(self, value: Path) -> None:
        self._root_dir = Path(value)

    def _get_platform_option(self, key_value: str, default_value: Any) -> Any:
        """Return a platform configuration option, falling back to ``default``.

        The value is read from ``PLATFORMS.<NAME>``, so it is resolved at call
        time and reflects configuration reloads.

        :param key_value: Name of the platform option.
        :param default_value: Value returned when the option is not set.
        :return: The configured value, or ``default``.
        """
        return (
            self.config.get("PLATFORMS", {})
            .get(self.name.upper(), {})
            .get(key_value, default_value)
        )

    def prepare_submission(self, as_conf: 'AutosubmitConfig', job_list: 'JobList',
                           packages_to_submit: list['JobPackageBase'], inspect: bool = False,
                           only_wrappers: bool = False) \
        -> tuple[
                dict[str, dict[str, 'JobPackageBase']],
                dict[str, dict[str, 'JobPackageBase']]
        ]:
        """Prepare job packages for submission on the current platform.

        Log the number of ready jobs, optionally initialize the platform submit
        script, and process each package selected for submission. Depending on
        the ``inspect`` and ``only_wrappers`` flags, this method updates wrapper
        metadata, generates job scripts, transfers files to the platform, and
        collects the jobs prepared for later submission handling.

        :param as_conf: Autosubmit configuration for the current experiment.
        :param job_list: Job container used to inspect ready jobs and register
            wrapper information.
        :param packages_to_submit: Packages built for this platform and ready to
            be prepared.
        :param inspect: If ``True``, prepare packages for inspect mode without
            generating the platform submit script or sending files.
        :param only_wrappers: If ``True``, prepare only wrapper-related metadata
            and skip the regular package submission flow.
        :raises Exception: Propagate any exception raised while preparing packages, generating scripts, or transferring files.
        :return: A list containing the jobs gathered while preparing the given
            packages for submission.
        """
        Log.debug(f"\nJobs ready for {self.name}: {len(job_list.get_ready(self))}")
        # Submitting by sections allows to detect Scheduler misconfiguration derived from a bad configuration without submitting any job.
        scripts_to_submit_by_section: dict[str, dict[str, JobPackageBase]] = {}
        x11_scripts_to_submit_by_section: dict[str, dict[str, JobPackageBase]] = {}
        for package in packages_to_submit:
            self.prepare_dry_run_if_applicable(package, only_wrappers, inspect)
            if not only_wrappers:
                package.generate_scripts(as_conf, inspect)
            if not inspect and not only_wrappers:
                package.send_files()
            if package.x11:
                x11_scripts_to_submit_by_section.setdefault(package.sections, {})[
                    f"{package.name}.cmd"] = package
            else:
                scripts_to_submit_by_section.setdefault(package.sections, {})[f"{package.name}.cmd"] = package

        return scripts_to_submit_by_section, x11_scripts_to_submit_by_section

    @staticmethod
    def prepare_dry_run_if_applicable(package: 'JobPackageBase', only_wrappers: bool, inspect: bool) -> None:
        """Dry-run preparation of a package to emulate that the package was submitted, without following the normal submission flow.

        :param package: Package being prepared for inspect or wrapper-only mode.
        :param only_wrappers: If ``True``, prepare wrapper metadata without
            following the normal submission flow.
        :param inspect: If ``True``, prepare package metadata for inspect mode.
        :raises Exception: Propagate any exception raised while creating wrapper
            job metadata or saving the package.
        """

        if only_wrappers or inspect:
            for innerJob in package._jobs:
                # Setting status to COMPLETED, so it does not get stuck in the loop that calls this function
                innerJob.id = 1
                innerJob.status = Status.COMPLETED
                innerJob.updated_log = innerJob.retrials

    @property
    def serial_platform(self) -> 'Platform':
        """Platform to use for serial jobs.

        :return: platform's object
        """
        return self._serial_platform or self

    @serial_platform.setter
    def serial_platform(self, value: 'Platform'):
        self._serial_platform = value

    @property
    def partition(self) -> str:
        """Partition to use for jobs.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_PARTITION
        :return: queue's name
        """
        if self._partition is None:
            return ''
        return self._partition

    @partition.setter
    def partition(self, value):
        self._partition = value

    @property
    def queue(self) -> str:
        """Queue to use for jobs.

        :return: queue's name
        """
        if self._default_queue is None or self._default_queue == "":
            return ''
        return self._default_queue

    @queue.setter
    def queue(self, value):
        self._default_queue = value

    @property
    def serial_partition(self) -> str:
        """Partition to use for serial jobs.

        :return: partition's name
        """
        if self._serial_partition is None or self._serial_partition == "":
            return self.partition
        return self._serial_partition

    @serial_partition.setter
    def serial_partition(self, value):
        self._serial_partition = value

    @property
    def serial_queue(self) -> str:
        """Queue to use for serial jobs.

        :return: queue's name
        """
        if self._serial_queue is None or self._serial_queue == "":
            return self.queue
        return self._serial_queue

    @serial_queue.setter
    def serial_queue(self, value):
        self._serial_queue = value

    @property
    def allow_arrays(self) -> bool:
        """Whether array jobs are allowed.

        :autosubmit-group: JOB
        """
        return (
            self._allow_arrays
            if isinstance(self._allow_arrays, bool)
            else str(self._allow_arrays).lower() == "true"
        )

    @property
    def allow_wrappers(self) -> bool:
        """Whether wrappers are allowed.

        :autosubmit-group: JOB
        """
        return (
            self._allow_wrappers
            if isinstance(self._allow_wrappers, bool)
            else str(self._allow_wrappers).lower() == "true"
        )

    @property
    def allow_python_jobs(self) -> bool:
        """Whether python jobs are allowed.

        :autosubmit-group: JOB
        """
        return (
            self._allow_python_jobs
            if isinstance(self._allow_python_jobs, bool)
            else str(self._allow_python_jobs).lower() == "true"
        )

    def add_parameters(self, as_conf: 'AutosubmitConfig'):
        """Add parameters for the current platform to the given parameters list.

        :param as_conf: autosubmit config object
        """
        as_conf.experiment_data['HPCARCH'] = self.name
        as_conf.experiment_data['HPCHOST'] = self.host
        as_conf.experiment_data['HPCQUEUE'] = self.queue
        as_conf.experiment_data['HPCEC_QUEUE'] = self.ec_queue
        as_conf.experiment_data['HPCPARTITION'] = self.partition

        as_conf.experiment_data['HPCUSER'] = self.user
        as_conf.experiment_data['HPCPROJ'] = self.project
        as_conf.experiment_data['HPCBUDG'] = self.budget
        as_conf.experiment_data['HPCRESERVATION'] = self.reservation
        as_conf.experiment_data['HPCEXCLUSIVITY'] = self.exclusivity
        as_conf.experiment_data['HPCTYPE'] = self.TYPE.value
        as_conf.experiment_data['HPCSCRATCH_DIR'] = self.scratch
        as_conf.experiment_data['HPCTEMP_DIR'] = self.temp_dir
        # TODO: Isn't this strange that we may set ``HPCTEMP_DIR`` as ``None``, then here we
        #       set the local instance-variable as an empty string? Why not both?
        if self.temp_dir is None:
            self.temp_dir = ''

    def send_file(self, filename: str, check=True) -> bool:
        """Sends a local file to the platform.

        :param filename: The name of the file to send.
        :param check: Whether the platform must perform tests (e.g. for permission).
        """
        raise NotImplementedError  # pragma: no cover

    def move_file(self, src: str, dest: str) -> bool:
        """Moves a file on the platform.

        :param src: source name
        :param dest: destination name
        """
        raise NotImplementedError  # pragma: no cover

    def get_file(self,
                 filename: str,
                 must_exist: bool = True,
                 relative_path: str = '',
                 ignore_log: bool = False,
                 wrapper_failed: bool = False
        ) -> bool:
        """Copies a file from the current platform to experiment's tmp folder

        :param wrapper_failed:
        :param ignore_log:
        :param filename: file name
        :param must_exist: If True, raises an exception if file can not be copied
        :param relative_path: relative path inside tmp folder
        :return: True if file is copied successfully, false otherwise
        """
        raise NotImplementedError  # pragma: no cover

    def get_files(self, files: list[str], must_exist: bool=True, relative_path: str='') -> None:
        """Copies some files from the current platform to experiment's tmp folder.

        :param files: file names
        :param must_exist: If True, raises an exception if file can not be copied
        :param relative_path: relative path inside tmp folder
        :return: True if file is copied successfully, false otherwise
        """
        for filename in files:
            self.get_file(filename, must_exist, relative_path)

    def delete_file(self, filename: str) -> bool:
        """Deletes a file from this platform.

        :param filename: file name
        :return: True if successful or file does not exist
        """
        raise NotImplementedError  # pragma: no cover

    # Executed when calling from Job
    def get_logs_files(self, exp_id: str, remote_logs: tuple[str, str]) -> None:
        """Get the given LOGS files.

        :param exp_id: experiment id
        :param remote_logs: names of the log files
        """
        raise NotImplementedError  # pragma: no cover

    def remove_stat_file(self, job: 'Job') -> bool:
        """Removes STAT files from remote.

        :param job: Job to check.
        :return: True if the file was removed, False otherwise.
        """
        # TODO: After rebasing everything I noticed that sometimes the stat file ends with '_'
        if job.stat_file.endswith('_'):
            stat_file_to_delete = f"{job.stat_file}{job.fail_count}"
        else:
            stat_file_to_delete = f"{job.stat_file[:-1]}{job.fail_count}"
        if self.delete_file(stat_file_to_delete):
            Log.debug(f"{job.stat_file[:-1]}{job.fail_count} have been removed")
            return True
        return False

    def remove_completed_file(self, job_name: str) -> bool:
        """Removes *COMPLETED* files from remote.

        :param job_name: name of job to check
        :return: True if successful, False otherwise
        """
        filename = job_name + '_COMPLETED'
        if self.delete_file(filename):
            Log.debug(f'{filename} been removed')
            return True
        return False

    def remove_checkpoint_file(self, filename: str, warn_missing: bool = True) -> bool:
        """Remove a checkpoint file from the platform.

        The file is deleted directly without a previous existence check. Each platform's
        :meth:`delete_file` defines whether a missing file returns ``True`` or ``False``.

        :param filename: Name of the checkpoint file.
        :param warn_missing: Whether to log a warning when the file is missing.
        :return: True when :meth:`delete_file` reports success, False otherwise.
        """
        removed = self.delete_file(filename)
        if not removed and warn_missing:
            Log.warning(f"Checkpoint file {filename} could not be removed")
        return removed

    def check_file_exists(self, src, wrapper_failed=False, sleeptime=5, max_retries=3, warn_missing=True):
        """Check whether a file exists on the platform.

        Concrete platforms must provide the remote implementation.

        :param src: Name of the file to check.
        :param wrapper_failed: Whether the wrapper has failed.
        :param sleeptime: Seconds to sleep between retries.
        :param max_retries: Maximum number of retries.
        :param warn_missing: Whether to log a warning when the file is missing.
        :return: True if the file exists, False otherwise.
        :raise NotImplementedError: If the platform does not implement the check.
        """
        raise NotImplementedError  # pragma: no cover

    def get_stat_file(self, job, attempt: int):
        filename = f"{job.stat_file}{attempt}"
        stat_local_path = (Path(
            self.config.get("LOCAL_ROOT_DIR", ""),self.expid,
            self.config.get("LOCAL_TMP_DIR", ""), filename))
        if stat_local_path.exists():
            stat_local_path.unlink()
        if self.check_file_exists(filename):
            if self.get_file(filename, True):
                Log.debug(f'{job.name}_STAT_{str(attempt)} file have been transferred')
                return True
        Log.warning(f'{job.name}_STAT_{str(attempt)} file not found')
        return False

    def get_files_path(self) -> Path:
        """The platform's LOG directory.

        :autosubmit-group: PLATFORM
        :autosubmit-name: CURRENT_LOGDIR
        :return: platform's LOG directory
        """
        if self.TYPE is PlatformType.LOCAL:
            path = self.root_dir / self.config.get("LOCAL_TMP_DIR", "") / f"LOG_{self.expid}"
        else:
            path = self.remote_log_dir

        return path

    def check_all_jobs(self, job_list: list['Job'], as_conf: 'AutosubmitConfig', retries: int = 5):
        """Checks jobs running status

        :param job_list: list of jobs
        :param as_conf: config
        :param retries: retries
        """

    def close_connection(self):
        return

    def write_jobid(self, jobid: str, complete_path: str) -> None:
        """Writes Job id in an out/err file.

        :param jobid: job id
        :param complete_path: complete path to the file, includes filename
        """
        raise NotImplementedError  # pragma: no cover

    def read_jobid_from_remote_log(self, remote_path: str) -> int | None:
        """Reads the JOBID from the first line of a remote log file.

        :param remote_path: full remote path to the log file
        :return: job ID if found, None otherwise
        """
        return None

    def should_run_log_recovery(self, as_conf: 'AutosubmitConfig | None') -> bool:
        """Whether a separate log recovery process is expected for this platform.

        :param as_conf: Experiment configuration.
        :return: ``True`` when recovery threads are enabled and the command is ``run``.
        """
        if as_conf is None or as_conf.is_recovery_threads_disabled(self.name):
            return False
        return as_conf.misc_data.get("AS_COMMAND", "").lower() == "run"

    @property
    def log_recovery_process_alive(self) -> bool:
        """Whether the log recovery process exists and is running."""
        return self.log_recovery_process is not None and self.log_recovery_process.is_alive()

    @staticmethod
    def _log_recovery_config(as_conf: 'AutosubmitConfig | None') -> LogRecoveryConfig:
        """Return the parsed log recovery configuration, using defaults when unavailable.

        :param as_conf: Experiment configuration.
        :return: The parsed ``RUNTIME.LOG_RECOVERY`` configuration.
        """
        return as_conf.runtime.log_recovery if as_conf is not None else LogRecoveryConfig()

    def _pending_still_needing_recovery(self) -> dict[str, LogRecoveryJobData]:
        """Keep only pending jobs the database still reports as needing recovery.

        This drops jobs that were already recovered (their logs were persisted), including
        the job that was in-flight when the recovery process died.

        :return: Mapping of job name to payload for the jobs still needing recovery.
        """
        if not self._pending_recovery:
            return {}
        try:
            jobs_db_manager = JobsDbManager(schema=self.expid)
            needing = {data["name"] for data in jobs_db_manager.select_finished_jobs_needing_log_recovery()}
        except Exception as e:
            Log.warning(f"[{self.name}] Could not check which logs still need recovery: {e}")
            return dict(self._pending_recovery)
        return {name: data for name, data in self._pending_recovery.items() if name in needing}

    def _start_retry_backoff(
        self, as_conf: 'AutosubmitConfig', log_recovery: LogRecoveryConfig
    ) -> None:
        """Wait ``RETRY_DELAY`` before trying to start the recovery process again.

        :param as_conf: Experiment configuration.
        :param log_recovery: Parsed ``RUNTIME.LOG_RECOVERY`` configuration.
        """
        attempts = self._recovery_consecutive_failures
        self._log_recovery_in_backoff = True
        self._recovery_consecutive_failures = 0
        self._log_recovery_retry_at = time.time() + log_recovery.retry_delay
        Log.error(
            f"[{self.name}] Log recovery process failed {attempts} consecutive "
            f"time(s). Retrying in {log_recovery.retry_delay} seconds.")
        if log_recovery.inline_fallback:
            Log.warning(f"[{self.name}] Recovering pending logs inline while waiting for the retry.")
            self._recover_pending_from_db(as_conf)

    def try_respawn_log_recovery_process(self, as_conf: 'AutosubmitConfig') -> bool:
        """Ensure a log recovery process is running when one is expected.

        Safe to call periodically: it only restarts a dead process and respects the retry
        backoff configured under ``RUNTIME.LOG_RECOVERY``.

        A successful spawn only proves that the child started, not that it stayed alive.
        The child sets ``_log_recovery_ready`` after a verified connection.
        A child that died without setting the event is a startup failure.
        A child that set the event but exited non-zero is a post-init crash.
        A child that set the event and exited zero is a normal idle or cleanup exit.

        Without this distinction, every crash would reset the failure counter because
        spawn returns True, so ``CONSECUTIVE_MAX_RESTARTS`` and ``RETRY_DELAY`` would
        never engage and the process would respawn in a tight crash loop.

        :param as_conf: Experiment configuration.
        :return: ``True`` when a live recovery process is running.
        """
        if not self.should_run_log_recovery(as_conf):
            return False

        log_recovery = Platform._log_recovery_config(as_conf)
        now = time.time()
        if self.log_recovery_process_alive:
            if self._log_recovery_ready is not None and self._log_recovery_ready.is_set():
                self._recovery_consecutive_failures = 0
            return True

        if self._log_recovery_started_at > 0:
            process = self.log_recovery_process
            exitcode = process.exitcode if process is not None else None
            ready = self._log_recovery_ready is not None and self._log_recovery_ready.is_set()
            cleanup = self.cleanup_event is not None and self.cleanup_event.is_set()
            lifetime = now - self._log_recovery_started_at

            if cleanup:
                classification = "cleanup"
            elif not ready:
                classification = "startup-failure"
            elif exitcode == 0:
                classification = "normal-exit"
            else:
                classification = "post-init-crash"

            failed = not cleanup and (not ready or exitcode != 0)

            if failed:
                self._recovery_consecutive_failures += 1
            elif not cleanup:
                self._recovery_consecutive_failures = 0

            message = (
                f"[{self.name}] log recovery exit "
                f"pid={process.pid if process is not None else None} "
                f"lifetime={lifetime:.1f}s ready={'yes' if ready else 'no'} "
                f"exitcode={exitcode} class={classification} "
                f"streak={self._recovery_consecutive_failures}"
            )
            if failed:
                Log.warning(message)
            else:
                Log.info(message)
            self._log_recovery_started_at = 0.0

            if failed and 0 < log_recovery.consecutive_max_restarts <= self._recovery_consecutive_failures:
                self._start_retry_backoff(as_conf, log_recovery)
                return False

        if self._log_recovery_in_backoff:
            if now < self._log_recovery_retry_at:
                return False
            self._log_recovery_in_backoff = False
            self._recovery_consecutive_failures = 0

        # Drop jobs the database already reports as recovered (covers the in-flight job too).
        self._pending_recovery = self._pending_still_needing_recovery()

        Log.warning(f"[{self.name}] Log recovery process is not alive. Attempting to restart it.")
        self.clean_log_recovery_process(keep_pending_jobs=True)
        if not self.spawn_log_retrieval_process(as_conf):
            self._recovery_consecutive_failures += 1
            if 0 < log_recovery.consecutive_max_restarts <= self._recovery_consecutive_failures:
                self._start_retry_backoff(as_conf, log_recovery)
            return False

        self._requeue_pending()
        return True

    def _requeue_pending(self) -> None:
        """Re-queue the jobs that were still pending when the recovery process died."""
        if self.recovery_queue is None or not self._pending_recovery:
            return
        for job_data in list(self._pending_recovery.values()):
            try:
                self.recovery_queue.put(job_data)
            except Exception as e:
                Log.warning(f"[{self.name}] Failed to re-queue a pending log recovery: {e}")
        if self.work_event is not None:
            self.work_event.set()

    def _recover_pending_from_db(self, as_conf: 'AutosubmitConfig') -> None:
        """Recover accumulated pending logs from the database in the main process.

        :param as_conf: Experiment configuration.
        """
        if not self._pending_recovery:
            return
        pending = list(self._pending_recovery.items())
        self._pending_recovery.clear()
        try:
            jobs_db_manager = JobsDbManager(schema=self.expid)
        except Exception as e:
            Log.error(f"[{self.name}] Could not initialise the jobs database for inline log recovery: {e}")
            self._pending_recovery.update(pending)
            return
        for _name, job_data in pending:
            try:
                self._recover_single_log(job_data, jobs_db_manager, as_conf)
            except Exception as e:
                Log.warning(f"[{self.name}] Inline log recovery failed for job {job_data.get('name')}: {e}")
                Log.debug(traceback.format_exc())

    def _recover_inline(self, job, as_conf: "AutosubmitConfig") -> bool:
        """Recover the given job and any accumulated pending jobs inline.

        The given job is recovered from memory; the accumulated pending jobs are loaded from
        the database (their in-memory jobs are no longer available).

        :param job: Job whose logs have to be recovered.
        :param as_conf: Experiment configuration.
        :return: ``True`` if the inline recovery was attempted, ``False`` when disabled.
        """
        if not Platform._log_recovery_config(as_conf).inline_fallback:
            return False
        self._pending_recovery.pop(job.name, None)
        self.recover_log_inline(job, as_conf)
        if self._pending_recovery:
            self._recover_pending_from_db(as_conf)
        return True

    def add_job_to_log_recover(self, job, as_conf: 'AutosubmitConfig') -> bool:
        """Queue a job so its logs and stats can be recovered by the recovery process.

        When the recovery process is dead it is restarted (re-queueing the jobs that were
        still pending) instead of silently dropping the job. While the process is unavailable,
        the logs are recovered inline when ``RUNTIME.LOG_RECOVERY.INLINE_FALLBACK`` is enabled.

        :param job: Job whose logs have to be recovered.
        :param as_conf: Experiment configuration.
        :return: ``True`` when the job was queued (or recovered inline), ``False`` otherwise.
        """
        if not (job.id and int(job.id) != 0):
            Log.warning(
                f"Job {job.name} and retry number:{job.fail_count} has no job id. "
                f"Autosubmit will no record this retry. This shouldn't happen!")
            return False

        if not self.should_run_log_recovery(as_conf):
            Log.debug(f"[{self.name}] Log recovery is disabled; skipping {job.name}.")
            return False

        if not self.try_respawn_log_recovery_process(as_conf) or self.recovery_queue is None:
            return self._recover_inline(job, as_conf)

        try:
            job_data = CopyQueue.job_data(job)
            self.recovery_queue.put(job_data, timeout=30)
            self._pending_recovery[job.name] = job_data
            # Bound memory on long runs: occasionally drop the jobs already recovered.
            if len(self._pending_recovery) > self.log_queue_size:
                self._pending_recovery = self._pending_still_needing_recovery()
            if self.work_event is not None:
                self.work_event.set()
            Log.debug(
                f"Added job {job.name} and retry number:{job.fail_count} to the log recovery queue.")
            return True
        except Exception as e:
            Log.warning(f"Failed to add job {job.name} to log recovery queue: {e}")
            return False

    def connect(self, as_conf: 'AutosubmitConfig', reconnect: bool = False, log_recovery_process: bool = False) -> None:
        """Establishes an SSH connection to the host.

        :param as_conf: The Autosubmit configuration object.
        :param reconnect: Indicates whether to attempt reconnection if the initial connection fails.
        :param log_recovery_process: Specifies if the call is made from the log retrieval process.
        :return: None
        """
        raise NotImplementedError  # pragma: no cover

    def restore_connection(self, as_conf: 'AutosubmitConfig', log_recovery_process: bool = False) -> None:
        """Restores the SSH connection to the platform.

        :param as_conf: The Autosubmit configuration object used to establish the connection.
        :param log_recovery_process: Indicates that the call is made from the log retrieval process.
        """
        raise NotImplementedError  # pragma: no cover

    def clean_log_recovery_process(self, keep_pending_jobs: bool = False) -> None:
        """Cleans the log recovery process variables.

        This method sets the cleanup event to signal the log recovery process to finish,
        waits for the process to join with a timeout, and then resets all related variables.

        :param keep_pending_jobs: When ``True`` the jobs pending recovery are preserved so a new
            process can take them over (used while respawning). When ``False`` (default) all
            the log recovery state, including pending jobs, is reset.
        """
        if self.cleanup_event is not None:
            self.cleanup_event.set()

        if self.log_recovery_process:
            self.log_recovery_process.join(timeout=60)

            if self.log_recovery_process.is_alive():
                self.log_recovery_process.terminate()
                self.log_recovery_process.join(timeout=60)
                if self.log_recovery_process.is_alive():
                    Log.error("Log recovery process refused to terminate")
                    self.log_recovery_process.kill()

            if hasattr(self.log_recovery_process, "close"):
                try:
                    self.log_recovery_process.close()
                except Exception as e:
                    Log.warning(f"Failed to close process: {e}")

        if self.recovery_queue:
            try:
                self.recovery_queue.cancel_join_thread()
                self.recovery_queue.close()
                self.recovery_queue.join_thread()
            except Exception as e:
                Log.warning(f"Queue cleanup failed: {e}")

        self.log_retrieval_process_active = False

        # Reuse existing Event objects instead of destroying them.
        # Clearing the events is sufficient to give the next child process a clean initial state.
        if self.cleanup_event is not None:
            self.cleanup_event.clear()
        if self._log_recovery_ready is not None:
            self._log_recovery_ready.clear()
        if self.work_event is not None:
            self.work_event.clear()
            # The respawn creates a new event, do not leave stale ones in the shared list.
            Platform.remove_workers(self.work_event)

        self.cleanup_event = None
        self.recovery_queue = None
        self.log_recovery_process = None
        self.work_event = None
        self.processed_wrapper_logs = set()
        self._log_recovery_started_at = 0.0

        if not keep_pending_jobs:
            self._pending_recovery = {}
            self._recovery_consecutive_failures = 0
            self._log_recovery_in_backoff = False
            self._log_recovery_retry_at = 0.0

    def update_as_conf(self, as_conf: 'AutosubmitConfig') -> None:
        self.config = as_conf.experiment_data

    def load_process_info(self, platform):

        platform.host = self.host
        # Retrieve more configurations settings and save them in the object
        platform.project = self.project
        platform.budget = self.budget
        platform.reservation = self.reservation
        platform.exclusivity = self.exclusivity
        platform.user = self.user
        platform.scratch = self.scratch
        platform.project_dir = self.project_dir
        platform.temp_dir = self.temp_dir
        platform._default_queue = self.queue
        platform._partition = self.partition
        platform._serial_queue = self.serial_queue
        platform._serial_partition = self.serial_partition
        platform.ec_queue = self.ec_queue
        platform.custom_directives = self.custom_directives
        platform.scratch_free_space = self.scratch_free_space
        platform.root_dir = self.root_dir
        platform.update_cmds()
        del platform.poller
        platform.config = {}
        for key in [conf_param for conf_param in self.config]:
            # Basic configuration settings
            if not isinstance(self.config[key], dict) or key in ["PLATFORMS", "EXPERIMENT", "DEFAULT", "CONFIG"]:
                platform.config[key] = self.config[key]

    def prepare_process(self) -> 'Platform':
        new_platform = self.create_a_new_copy()
        # Allocate Events only on the first call.
        # On subsequent respawn cycles the events are reused (cleared by clean_log_recovery_process)
        if self.work_event is None:
            self.work_event = self.ctx.Event()
            Platform.update_workers(self.work_event)
        if self.cleanup_event is None:
            self.cleanup_event = self.ctx.Event()
        if self._log_recovery_ready is None:
            self._log_recovery_ready = self.ctx.Event()
        self._log_recovery_ready.clear()
        self.load_process_info(new_platform)
        if self.recovery_queue is not None:
            self.recovery_queue.cancel_join_thread()
            self.recovery_queue.close()
            self.recovery_queue.join_thread()
            del self.recovery_queue
        # Retrieval log process variables
        self.recovery_queue = CopyQueue(ctx=self.ctx)
        # Cleanup will be automatically prompt on control + c or a normal exit
        if not getattr(self, "_atexit_registered", False):
            atexit.register(self.send_cleanup_signal)
            atexit.register(self.close_connection)
            self._atexit_registered = True
        return new_platform

    def create_new_process(self, new_platform: 'Platform', as_conf) -> None:
        try:
            self.log_recovery_process = self.ctx.Process(
                target=recover_platform_job_logs_wrapper,
                args=(new_platform, self.recovery_queue, self.work_event, self.cleanup_event,
                      self._log_recovery_ready, as_conf),
                name=f"{self.name}_log_recovery")
            self.log_recovery_process.daemon = True
            self.log_recovery_process.start()
        except Exception as e:
            Log.error(f"Failed to start log recovery process: {e}")
            self.log_recovery_process = None


    def join_new_process(self) -> None:
        """Check whether the recovery process is running and reap it when it is not.

        ``Process.is_alive()`` calls ``poll()``. ``poll()`` calls
        ``os.waitpid(pid, os.WNOHANG)``, which reaps the child if it already exited.
        Reaping through ``multiprocessing`` keeps ``is_alive()`` and ``exitcode``
        accurate. Reaping with a raw ``os.waitpid`` outside ``multiprocessing`` leaves
        the process object believing the child is still alive forever. The raw reap
        makes ``poll()`` receive ``ECHILD`` and return ``None``, so ``is_alive()`` keeps
        returning ``True``.
        """
        process = self.log_recovery_process
        if process is None:
            Log.result("Log recovery process is not running (will not wait/join the process)")
            return
        if process.is_alive():
            Log.info(f"Process {process.pid} is still running.")
        else:
            lifetime = time.time() - self._log_recovery_started_at if self._log_recovery_started_at > 0 else 0.0
            Log.result(
                f"Process {process.name} finished with pid {process.pid} "
                f"(exit code {process.exitcode}, lifetime {lifetime:.1f}s)")

    def spawn_log_retrieval_process(self, as_conf: 'AutosubmitConfig | None') -> bool:
        """Spawn a process to recover the logs of the jobs completed on this platform.

        :param as_conf: Configuration object for the platform.
        :return: ``True`` when a live recovery process is running.
        """
        if self.log_retrieval_process_active:
            alive = self.log_recovery_process_alive
            if not alive:
                self.log_retrieval_process_active = False
            return alive

        if not self.should_run_log_recovery(as_conf):
            return False

        self.ctx = multiprocessing.get_context("spawn")
        new_platform = self.prepare_process()
        self.log_retrieval_process_active = True
        self._log_recovery_started_at = time.time()
        self.create_new_process(new_platform, as_conf)
        self.join_new_process()

        alive = self.log_recovery_process_alive
        if not alive:
            self.log_retrieval_process_active = False
            self._log_recovery_started_at = 0.0
            Log.error(f"Could not start the log recovery process for platform [{self.name}].")
        return alive

    def send_cleanup_signal(self) -> None:
        """Sends a cleanup signal to the log recovery process if it is alive.
        This function is executed by the atexit module
        """
        process = self.log_recovery_process
        if (self.work_event is not None and self.cleanup_event is not None
                and process is not None and process.is_alive()):
            self.work_event.clear()
            self.cleanup_event.set()
            process.join(timeout=60)

        if process is not None and process.is_alive():
            Log.warning(f"Process {process.pid} didn't terminate within the timeout.")
            process.terminate()
            process.join(timeout=60)

        if self.work_event is not None:
            self.remove_workers(self.work_event)
            self.work_event = None
            self.cleanup_event = None

    def wait_for_work(self) -> bool:
        """Waits until there is work, or the keep alive timeout is reached.

        :return: True if there is work to process, False otherwise.
        """
        process_log = False
        start_time = time.time()
        while (time.time() - start_time) < self.keep_alive_timeout:
            if self.work_event.is_set() or not self.recovery_queue.empty() or self.cleanup_event.is_set():
                process_log = True
                break
            time.sleep(1)
        else:
            # Final check in case something arrived just after the last sleep
            if self.work_event.is_set() or not self.recovery_queue.empty() or self.cleanup_event.is_set():
                process_log = True

        self.work_event.clear()
        return process_log

    def _recover_job(self, job, jobs_db_manager: 'JobsDbManager', as_conf: 'AutosubmitConfig') -> None:
        """Recover the logs and stats of ``job`` and persist the result.

        Shared by the recovery child process and the inline recovery paths.

        :param job: Job to recover.
        :param jobs_db_manager: Jobs database manager used to persist the job.
        :param as_conf: Experiment configuration.
        """
        report = job.retrieve_logfiles()
        job.send_cpmip_notification(as_conf)

        if not report.all_succeeded:
            failed = [
                attempt
                for attempt in report.attempts
                if attempt.error and "Remote logs not found" not in attempt.error
            ]
            if failed:
                Log.warning(
                    f"{self.name}(log_recovery): Job {job.name} had "
                    f"{len(failed)} failed recovery attempt(s): "
                    f"{[attempt.error for attempt in failed]}"
                )

        recovered_attempts = sum(1 for attempt in report.attempts if attempt.success)
        if recovered_attempts > 0:
            Log.result(
                f"{self.name}(log_recovery): Job {job.name} recovered "
                f"{recovered_attempts} attempt(s)."
            )
        jobs_db_manager.save_job_log(job)

    def _recover_single_log(self, job_data: LogRecoveryJobData, jobs_db_manager: 'JobsDbManager',
                            as_conf: 'AutosubmitConfig') -> None:
        """Recover the logs and stats of a single job from its serialized payload.

        This method intentionally does not catch exceptions. The callers own the error
        policy: ``recover_job_log`` runs in the recovery child process and reconnects
        before continuing, while ``_recover_pending_from_db`` runs in the main process
        and continues with the next pending job.

        :param job_data: Serialized payload of the job (at least ``name`` and ``id``).
        :param jobs_db_manager: Jobs database manager used to load and persist the job.
        :param as_conf: Experiment configuration.
        """
        from autosubmit.job.job import Job
        job = Job(loaded_data=jobs_db_manager.load_job_by_name(job_data["name"]))
        job.platform_name = self.name  # Change the original platform to this process platform.
        job.platform = self
        # TODO: handle missing job IDs (id=0). During an Autosubmit run, a job's log
        # may fail to be retrieved. When recovery or setstatus or while running, later, it  tries to recover
        # it, the job id is 0 because it was never persisted.
        job.id = job_data["id"]
        self._recover_job(job, jobs_db_manager, as_conf)

    def recover_log_inline(self, job, as_conf: 'AutosubmitConfig') -> bool:
        """Recover the given in-memory job's logs in the main process and persist the result.

        Used when the recovery threads are disabled for this platform.

        :param job: Job to recover.
        :param as_conf: Experiment configuration.
        :return: ``True`` when the inline recovery was attempted. ``Job.recover_log``
            uses it to increment ``log_recovery_call_count``.
        """
        jobs_db_manager = JobsDbManager(schema=self.expid)
        try:
            self._recover_job(job, jobs_db_manager, as_conf)
        except Exception as e:
            Log.warning(f"[{self.name}] Inline log recovery failed: {e}")
            Log.debug(traceback.format_exc())
        return True

    def recover_job_log(self, jobs_db_manager: 'JobsDbManager') -> None:
        """Recover the log files of the jobs waiting in the recovery queue.

        A failing job is logged, the connection is restored and the queue keeps draining.
        The job is retried later by the normal recovery scan.

        Uses ``self._as_conf`` because the recovery process reloads the configuration
        before draining the queue.
        """
        if self.recovery_queue is None:
            raise AutosubmitCritical("As the recovery job was initialized some of"
                                     "the variable were not properly initialized")
        while not self.recovery_queue.empty():
            # ``Queue.empty()`` is not reliable. The queue can change between the check
            # above and this ``get``, so a timeout means "no more items".
            try:
                job_data = self.recovery_queue.get(timeout=5)
            except queue.Empty:
                break
            try:
                self._recover_single_log(job_data, jobs_db_manager, self._as_conf)
            except Exception as e:
                Log.warning(f"[{self.name}] Log recovery failed for job {job_data.get('name')}: {e}")
                Log.debug(traceback.format_exc())
                # A failed job may mean the connection was dropped, restore it before the next job.
                self.restore_connection(self._as_conf, log_recovery_process=True)

    def recover_platform_job_logs(self) -> None:
        """Recover the logs of the jobs that have been submitted.

        When this is executed as a process, the exit is controlled by the work_event and
        cleanup_event of the main process. The configuration is reloaded before draining
        the queue. The child sets ``_log_recovery_ready`` after a verified connection and
        exits with a non-zero code on failure, so the parent can distinguish a normal idle
        exit from a crash.
        """
        setproctitle.setproctitle(f"autosubmit log {self.expid} recovery {self.name.lower()}")
        identifier = f"{self.name.lower()}(log_recovery):"
        failed = False
        try:
            from autosubmit.config.registry import load_config
            self._as_conf = load_config(self.expid)
            self._as_conf.check_conf_files(running_time=False, force_load=True)
            jobs_db_manager = JobsDbManager(schema=self.expid)
            Log.info(f"{identifier} Starting...")
            self.connected = False
            self.restore_connection(self._as_conf, log_recovery_process=True)
            if not self.connected:
                raise AutosubmitCritical(
                    f"[{self.name}] log recovery process could not connect", 6003)
            if self._log_recovery_ready is not None:
                self._log_recovery_ready.set()
            Log.result(f"{identifier} successfully connected.")
            self.keep_alive_timeout = self.config.get("LOG_RECOVERY_TIMEOUT", 60 * 5)
            while not self.cleanup_event.is_set() and self.wait_for_work():
                try:
                    self.recover_job_log(jobs_db_manager)
                except Exception as e:
                    Log.debug(f'{identifier} Error during log recovery: {e}')
                    Log.debug(traceback.format_exc())
                    self.restore_connection(self._as_conf, log_recovery_process=True)
            self.recover_job_log(jobs_db_manager)
        except Exception as e:
            failed = True
            Log.error(f"{identifier} {e}")
            Log.debug(traceback.format_exc())

        with suppress(Exception):
            self.close_connection()

        Log.info(f"{identifier} Exiting.")
        # Exit userspace after manually closing ssh sockets, recommended for child processes,
        # the queue() and shared signals should be in charge of the main process.
        _exit(1 if failed else 0)

    def create_a_new_copy(self):
        raise NotImplementedError  # pragma: no cover

    def read_file(self, src: str, max_size: int | None = None) -> bytes | None:
        """Read file content as bytes. If max_size is set, only the first max_size bytes are read.

        :param src: file path
        :param max_size: maximum size to read
        """
        raise NotImplementedError  # pragma: no cover

    def compress_file(self, file_path: str) -> str | None:
        """Compress a file.

        :param file_path: file path
        :return: The path to the compressed file. None if compression failed.
        """
        raise NotImplementedError  # pragma: no cover

    def get_remote_log_dir(self) -> Path:
        """Get the variable remote_log_dir that stores the directory of the experiment's log.

        :return: The remote_log_dir variable.
        """
        raise NotImplementedError  # pragma: no cover

    def get_completed_job_names(self, job_names: list[str] | None = None) -> list[str]:
        """Get the names of the completed jobs on this platform.

        :param job_names: List of job names to check. If None, all jobs will be checked.
        :return: List of completed job names.
        """
        raise NotImplementedError  # pragma: no cover

    def delete_previous_run_files_by_job_names(self, job_names: list[str]) -> None:
        """Delete the COMPLETED and FAILED files for the given job names from the remote log directory.

        :param job_names: List of job names whose COMPLETED and FAILED files should be deleted.
        """
        raise NotImplementedError  # pragma: no cover

    def delete_previous_stat_files_by_job_names(self, job_names: list[str]) -> None:
        """Delete all previous STAT files for the given job names from the remote log directory.

        :param job_names: List of job names whose STAT files should be deleted.
        """
        raise NotImplementedError  # pragma: no cover

    def delete_previous_checkpoint_files_by_job_names(self, job_names: list[str]) -> None:
        """Delete all previous CHECKPOINT files for the given job names.

        :param job_names: List of job names whose CHECKPOINT files should be deleted.
        """
        raise NotImplementedError  # pragma: no cover

    def confirm_done_jobs_via_stat(self, job_list: list) -> dict[str, "Status"]:
        """Confirm that jobs marked as done are actually completed by checking their STAT files.

        :param job_list: List of jobs to confirm.
        :return: List of jobs that are confirmed as completed.
        """
        raise NotImplementedError  # pragma: no cover
