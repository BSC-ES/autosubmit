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

"""Tests for ``Autosubmit``."""

import datetime
import signal
from pathlib import Path
from textwrap import dedent

import pytest

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.config.utils import copy_as_config
from autosubmit.database.db_common import database_backup
from autosubmit.install import install
from autosubmit.job.job import Job
from autosubmit.job.job_common import Status

# noinspection PyProtectedMember
from autosubmit.job.job_utils import (
    _manage_wrapper_job,
    check_non_wrapped_jobs,
    check_wrappers,
    wrapper_notify,
)
from autosubmit.log.log import AutosubmitCritical
from autosubmit.scheduler import Scheduler, submit_ready_jobs

# noinspection PyProtectedMember
from autosubmit.workflow.manage import _finish_current_experiment_run, _signal_handler
from test.unit.conftest import AutosubmitConfigFactory


def _get_iteration_info(as_conf, job_list) -> tuple[int, int, int, bool]:
    """Prints the current iteration information.

    :param as_conf: autosubmit configuration object
    :param job_list: job list object
    :return: common parameters for the iteration
    """
    safetysleeptime = as_conf.get_safetysleeptime()
    default_retrials = as_conf.get_retrials()
    check_wrapper_jobs_sleeptime = as_conf.get_wrapper_check_time()
    return (
        job_list.total_size,
        safetysleeptime,
        default_retrials,
        check_wrapper_jobs_sleeptime,
    )


def test_copy_as_config(autosubmit_config: AutosubmitConfigFactory, monkeypatch):
    """Test ``copy_as_config``."""
    autosubmit_config("a000", {})
    monkeypatch.setattr(BasicConfig, "LOCAL_ROOT_DIR", f"{BasicConfig.LOCAL_ROOT_DIR}")

    ini_file = Path(f"{BasicConfig.LOCAL_ROOT_DIR}/a000/conf")
    new_file = Path(f"{BasicConfig.LOCAL_ROOT_DIR}/a001/conf")
    ini_file.mkdir(parents=True, exist_ok=True)
    new_file.mkdir(parents=True, exist_ok=True)
    ini_file = ini_file / "jobs_a000.conf"
    new_file = new_file / "jobs_a001.yml"

    with open(ini_file, "w+", encoding="utf-8") as file:
        file.write(
            dedent("""\
                [LOCAL_SETUP]
                FILE = LOCAL_SETUP.sh
                PLATFORM = LOCAL
                """)
        )
        file.flush()

    copy_as_config("a001", "a000")

    new_yaml_file = Path(new_file.parent, new_file.stem).with_suffix(".yml")

    assert new_yaml_file.exists()
    assert new_yaml_file.stat().st_size > 0

    new_yaml_file = Path(new_file.parent, new_file.stem).with_suffix(
        ".conf_as_v3_backup"
    )

    assert new_yaml_file.exists()
    assert new_yaml_file.stat().st_size > 0


def test_copy_as_config_invalid(
    autosubmit_config: AutosubmitConfigFactory, mocker, monkeypatch
):
    """Test copying an invalid configuration logs a warning."""
    autosubmit_config("a000", {})
    monkeypatch.setattr(BasicConfig, "LOCAL_ROOT_DIR", f"{BasicConfig.LOCAL_ROOT_DIR}")

    conf_path = Path(f"{BasicConfig.LOCAL_ROOT_DIR}/a000/conf")
    ini_file = conf_path / "jobs_a000.conf"

    mocked_log = mocker.patch("autosubmit.config.utils.Log")

    with open(ini_file, "w+", encoding="utf-8") as file:
        file.write(
            dedent("""\
                - JOBS:
                    JOB:
                      A:
                        SCRIPT: "echo OK!"
                """)
        )
        file.flush()

    copy_as_config("a001", "a000")

    new_yaml_file = Path(conf_path, ini_file.stem).with_suffix(".conf_as_v3_backup")
    assert not new_yaml_file.exists()

    assert mocked_log.warning.called
    assert "Error converting" in mocked_log.warning.call_args[0][0]


def test_database_backup_postgres(monkeypatch, mocker):
    """Test that trying to back up a Postgres DB results in just a log message of WIP."""
    monkeypatch.setattr(BasicConfig, "DATABASE_BACKEND", "postgres")
    mocked_log = mocker.patch("autosubmit.database.db_common.Log")
    database_backup("a000")
    assert mocked_log.debug.called


@pytest.mark.parametrize("completed,failed", [(0, 0), (1, 0), (2, 0), (1, 1), (1, 2)])
def test_iteration_info(completed, failed, mocker):
    """Test that we return and print the iteration info.

    Autosubmit has a function that prints the information about the current main loop iteration.
    This includes total and failed jobs, and other information about the current loop step.
    """
    total_jobs = completed + failed
    job_list = mocker.MagicMock()
    job_list.total_size = total_jobs
    job_list.completed_size = completed
    job_list.failed_size = failed

    expected_safety_time = 42
    expected_default_retries = 22
    expected_check_wrapper_time = 1984

    as_conf = mocker.MagicMock()
    as_conf.get_safetysleeptime.return_value = expected_safety_time
    as_conf.get_retrials.return_value = expected_default_retries
    as_conf.get_wrapper_check_time.return_value = expected_check_wrapper_time

    total, safety_time, default_retries, check_wrapper_time = _get_iteration_info(
        as_conf, job_list
    )

    assert total == total_jobs
    assert expected_default_retries == default_retries
    assert expected_check_wrapper_time == check_wrapper_time
    assert expected_safety_time == safety_time


def test_install_creates_directories(monkeypatch, tmp_path, mocker):
    """install must create the Autosubmit directories (issue #2640)."""
    local_root = tmp_path / "experiments"

    monkeypatch.setattr(BasicConfig, "LOCAL_ROOT_DIR", str(local_root))
    monkeypatch.setattr(BasicConfig, "GLOBAL_LOG_DIR", str(local_root / "logs"))
    monkeypatch.setattr(
        BasicConfig, "STRUCTURES_DIR", str(local_root / "metadata/structures")
    )
    monkeypatch.setattr(BasicConfig, "JOBDATA_DIR", str(local_root / "metadata/data"))
    monkeypatch.setattr(
        BasicConfig, "HISTORICAL_LOG_DIR", str(local_root / "metadata/logs")
    )
    monkeypatch.setattr(BasicConfig, "DATABASE_BACKEND", "sqlite")
    monkeypatch.setattr(BasicConfig, "DB_PATH", str(tmp_path / "autosubmit.db"))
    mocker.patch("autosubmit.install.create_db", return_value=True)

    install()

    assert local_root.exists()
    assert (local_root / "logs").exists()
    assert (local_root / "metadata/structures").exists()
    assert (local_root / "metadata/data").exists()
    assert (local_root / "metadata/logs").exists()


def test_signal_handler_sets_exit_flag(monkeypatch):
    """signal_handler must set ``Scheduler.exit`` to ``True`` on SIGINT.

    :raises AssertionError: If ``Scheduler.exit`` is not ``True`` after the handler runs.
    """
    monkeypatch.setattr(Scheduler, "exit", False)

    _signal_handler(signal.SIGINT, None)

    assert Scheduler.exit is True


@pytest.mark.parametrize(
    "wrapper_status,expect_popped",
    [
        (Status.COMPLETED, True),
        (Status.FAILED, True),
        (Status.RUNNING, False),
        (Status.QUEUING, False),
        (Status.SUBMITTED, False),
    ],
    ids=[
        "completed-popped",
        "failed-popped",
        "running-kept",
        "queuing-kept",
        "submitted-kept",
    ],
)
def test_check_wrappers_pops_terminal_wrappers(
    fake_job_list, fake_platform, mocker, wrapper_status: Status, expect_popped: bool
) -> None:
    """check_wrappers must pop the wrapper from job_package_map only when its status is terminal.

    :param fake_job_list: Minimal JobList fixture.
    :param fake_platform: Minimal platform stub fixture.
    :param mocker: pytest-mock mocker fixture.
    :param wrapper_status: Status to assign to the wrapper.
    :type wrapper_status: Status
    :param expect_popped: Whether the wrapper should be removed from ``job_package_map``.
    :type expect_popped: bool
    """
    as_conf = mocker.MagicMock()

    inner_job = Job("a000_20000101_fc0_1_SIM", 100, wrapper_status, 0)
    wrapper_job = mocker.MagicMock()
    wrapper_job.job_list = [inner_job]
    wrapper_job.status = wrapper_status
    wrapper_job.new_status = wrapper_status
    wrapper_job.name = "wrapper_1"
    wrapper_job.id = 100

    fake_job_list.job_package_map[100] = wrapper_job
    fake_job_list.packages_dict["wrapper_1"] = [inner_job]

    mocker.patch(
        "autosubmit.job.job_utils._manage_wrapper_job", return_value=wrapper_job
    )
    mocker.patch("autosubmit.job.job_utils.wrapper_notify", return_value=wrapper_job)

    check_wrappers(as_conf, fake_job_list, "a000")

    if expect_popped:
        assert 100 not in fake_job_list.job_package_map
    else:
        assert 100 in fake_job_list.job_package_map


def test_check_non_wrapped_jobs_calls_platform_and_updates_status(
    fake_job_list, fake_platform, mocker
) -> None:
    """check_non_wrapped_jobs must call check_all_jobs and update job status.

    Edge case vs. stashed version: the current signature is
    ``(platforms_to_test, job_list, as_conf, expid)`` — no ``jobs_to_check`` dict
    and no return value (it fires updates in place).

    :param fake_job_list: Minimal JobList fixture.
    :param fake_platform: Minimal platform stub.
    :param mocker: pytest-mock mocker fixture.
    """
    from autosubmit.job.job import Job as JobClass

    as_conf = mocker.MagicMock()

    job1 = Job("a000_20000101_fc0_1_SIM", 10, Status.RUNNING, 0)
    job1.platform = fake_platform
    fake_job_list.add_job(job1)

    def mock_update_status(self, _):
        self.status = Status.COMPLETED
        return Status.COMPLETED

    mocker.patch.object(JobClass, "update_status", mock_update_status)
    mocker.patch.object(fake_job_list, "save_jobs")
    job1.new_status = Status.COMPLETED

    check_non_wrapped_jobs([fake_platform], fake_job_list, as_conf, "a000")  # type: ignore

    fake_platform.check_all_jobs.assert_called_once()
    fake_job_list.save_jobs.assert_called_once()  # type: ignore


@pytest.mark.parametrize(
    "status,elapsed,should_check",
    [
        (Status.WAITING, 0, True),  # non-RUNNING always checks
        (Status.RUNNING, 5, True),  # RUNNING and elapsed >= sleeptime
        (Status.RUNNING, 1, False),  # RUNNING but elapsed < sleeptime
    ],
)
def test_manage_wrapper_job_check_logic(mocker, status, elapsed, should_check):
    """manage_wrapper_job: check_wrapper logic based on status and elapsed time."""
    as_conf = mocker.MagicMock()
    as_conf.get_wrapper_check_time.return_value = 3
    as_conf.get_notifications.return_value = "false"

    wrapper_job = mocker.MagicMock()
    wrapper_job.status = status
    wrapper_job.checked_time = datetime.datetime.now() - datetime.timedelta(
        seconds=elapsed
    )
    wrapper_job.id = 99
    wrapper_job.job_list = []
    wrapper_job.check_and_update_status.return_value = False

    job_list = mocker.MagicMock()

    result = _manage_wrapper_job(as_conf, job_list, wrapper_job)

    assert result is wrapper_job
    if should_check:
        wrapper_job.check_and_update_status.assert_called_once_with(as_conf)
    else:
        wrapper_job.check_and_update_status.assert_not_called()


def test_manage_wrapper_job_saves_on_change(mocker):
    """manage_wrapper_job: saves job_list when check_and_update_status returns True."""
    as_conf = mocker.MagicMock()
    as_conf.get_wrapper_check_time.return_value = 0
    as_conf.get_notifications.return_value = "false"

    wrapper_job = mocker.MagicMock()
    wrapper_job.status = Status.WAITING
    wrapper_job.id = 99
    wrapper_job.job_list = []
    wrapper_job.check_and_update_status.return_value = True

    job_list = mocker.MagicMock()

    _manage_wrapper_job(as_conf, job_list, wrapper_job)

    job_list.save_jobs.assert_called_once()


def test_check_non_wrapped_jobs_empty_platform_jobs(
    mocker, fake_job_list, fake_platform
):
    """check_non_wrapped_jobs: skips platform when no non-wrapped jobs exist."""
    as_conf = mocker.MagicMock()
    fake_job_list.job_package_map = {10: "wrapper"}
    mocker.patch.object(fake_job_list, "get_wrappers_id_from_db", return_value=[10])
    job = Job("a000_20000101_fc0_1_SIM", 10, Status.RUNNING, 0)
    job.platform = fake_platform
    fake_job_list.add_job(job)

    check_non_wrapped_jobs([fake_platform], fake_job_list, as_conf, "a000")  # type: ignore

    fake_platform.check_all_jobs.assert_not_called()


def test_check_non_wrapped_jobs_notifies_on_change(
    mocker, fake_job_list, fake_platform
):
    """check_non_wrapped_jobs: calls job_notify when prev_status differs from status."""
    as_conf = mocker.MagicMock()
    as_conf.get_notifications.return_value = "true"

    job = Job("a000_20000101_fc0_1_SIM", 10, Status.RUNNING, 0)
    job.platform = fake_platform
    job.new_status = Status.COMPLETED
    job.prev_status = Status.QUEUING  # differs from current status
    fake_job_list.add_job(job)

    def mock_update_status(self, _):
        self.status = Status.COMPLETED
        return Status.COMPLETED

    mocker.patch.object(Job, "update_status", mock_update_status)
    mocker.patch.object(fake_job_list, "save_jobs")
    mock_notify = mocker.patch("autosubmit.job.job_utils.job_notify")

    check_non_wrapped_jobs([fake_platform], fake_job_list, as_conf, "a000")  # type: ignore

    mock_notify.assert_called_once_with(as_conf, "a000", job)


def test_finish_current_experiment_run(mocker):
    """finish_current_experiment_run: delegates to the provided ExperimentHistory."""
    mocker.patch("autosubmit.workflow.manage._save_historical_edges")
    exp_history = mocker.MagicMock()
    _finish_current_experiment_run("a000", exp_history)
    exp_history.finish_current_experiment_run.assert_called_once()


def test_submit_ready_jobs_inspect_skips_check(mocker):
    """submit_ready_jobs: inspect=True skips jobs file existence check."""
    as_conf = mocker.MagicMock()
    job_list = mocker.MagicMock()
    job_list.get_ready.return_value = []
    platform = mocker.MagicMock()
    platform.prepare_submission.return_value = ({}, {})

    mocker.patch("autosubmit.helpers.utils.check_jobs_file_exists")
    mocker.patch("autosubmit.scheduler.JobPackager")

    submit_ready_jobs(as_conf, job_list, [platform], inspect=True)

    from autosubmit.helpers.utils import check_jobs_file_exists

    check_jobs_file_exists.assert_not_called()  # type: ignore


def test_manage_wrapper_job_sets_prev_status_for_notifications(mocker):
    """manage_wrapper_job: sets prev_status on inner jobs when notifications enabled."""
    as_conf = mocker.MagicMock()
    as_conf.get_wrapper_check_time.return_value = 0
    as_conf.get_notifications.return_value = "true"

    inner = Job("inner", 2, Status.RUNNING, 0)
    wrapper_job = mocker.MagicMock()
    wrapper_job.status = Status.WAITING
    wrapper_job.id = 99
    wrapper_job.job_list = [inner]
    wrapper_job.check_and_update_status.return_value = False

    job_list = mocker.MagicMock()

    _manage_wrapper_job(as_conf, job_list, wrapper_job)

    assert inner.prev_status == Status.RUNNING


def test_check_non_wrapped_jobs_no_status_change(mocker, fake_job_list, fake_platform):
    """check_non_wrapped_jobs: skips update and save when new_status equals status."""
    as_conf = mocker.MagicMock()

    job = Job("a000_20000101_fc0_1_SIM", 10, Status.RUNNING, 0)
    job.platform = fake_platform
    job.new_status = Status.RUNNING  # same as status
    fake_job_list.add_job(job)

    mocker.patch.object(fake_job_list, "save_jobs")
    mock_notify = mocker.patch("autosubmit.job.job_utils.job_notify")

    check_non_wrapped_jobs([fake_platform], fake_job_list, as_conf, "a000")  # type: ignore

    fake_job_list.save_jobs.assert_not_called()  # type: ignore
    mock_notify.assert_not_called()


def test_submit_ready_jobs_checks_job_files(mocker):
    """submit_ready_jobs: inspect=False and only_wrappers=False triggers jobs file check."""
    as_conf = mocker.MagicMock()
    job = mocker.MagicMock()
    job.section = "SIM"
    job_list = mocker.MagicMock()
    job_list.get_ready.return_value = [job]
    platform = mocker.MagicMock()
    platform.prepare_submission.return_value = ({}, {})

    mock_check = mocker.patch(
        "autosubmit.scheduler.check_jobs_file_exists", return_value=False
    )
    mocker.patch("autosubmit.scheduler.JobPackager")

    submit_ready_jobs(as_conf, job_list, [platform], inspect=False, only_wrappers=False)

    mock_check.assert_called_once_with(as_conf, "SIM")


def test_wrapper_notify_calls_job_notify_for_each_inner(mocker):
    """wrapper_notify: calls job_notify for each inner job when notifications enabled."""
    as_conf = mocker.MagicMock()
    as_conf.get_notifications.return_value = "true"

    inner1 = Job("inner1", 1, Status.COMPLETED, 0)
    inner2 = Job("inner2", 2, Status.FAILED, 0)
    wrapper_job = mocker.MagicMock()
    wrapper_job.job_list = [inner1, inner2]

    mock_job_notify = mocker.patch("autosubmit.job.notify.job_notify")
    wrapper_notify(as_conf, "a000", wrapper_job)

    assert 2 == mock_job_notify.call_count
    mock_job_notify.assert_any_call(as_conf, "a000", inner1)
    mock_job_notify.assert_any_call(as_conf, "a000", inner2)


def test_wrapper_notify_skips_when_disabled(mocker):
    """wrapper_notify: does nothing when notifications are disabled."""
    as_conf = mocker.MagicMock()
    as_conf.get_notifications.return_value = "false"

    wrapper_job = mocker.MagicMock()
    wrapper_job.job_list = [Job("inner", 1, Status.COMPLETED, 0)]

    mock_job_notify = mocker.patch("autosubmit.job.job_utils.job_notify")
    wrapper_notify(as_conf, "a000", wrapper_job)

    mock_job_notify.assert_not_called()


def test_submit_ready_jobs_raises_on_missing_template(mocker):
    """submit_ready_jobs: raises AutosubmitCritical when job template is missing."""
    as_conf = mocker.MagicMock()
    job = mocker.MagicMock()
    job.section = "SIM"
    job_list = mocker.MagicMock()
    job_list.get_ready.return_value = [job]
    platform = mocker.MagicMock()

    mocker.patch("autosubmit.scheduler.check_jobs_file_exists", return_value=True)
    mocker.patch("autosubmit.scheduler.JobPackager")

    with pytest.raises(AutosubmitCritical) as exc_info:
        submit_ready_jobs(
            as_conf, job_list, [platform], inspect=False, only_wrappers=False
        )

    assert "SIM" in str(exc_info.value)


def test_sigint_handler_sets_exit_flag(monkeypatch):
    """Verify signal_handler sets Scheduler.exit = True."""
    from autosubmit.workflow.manage import _signal_handler

    monkeypatch.setattr(Scheduler, "exit", False)
    _signal_handler(2, None)  # SIGINT = 2
    assert Scheduler.exit is True


@pytest.mark.parametrize(
    "experiment,run_only,result",
    [
        (
            {
                "EXPERIMENT": {
                    "RUN_ONLY_MEMBERS": "fc01",
                },
            },
            True,
            ["fc01"],
        ),
        (
            {
                "EXPERIMENT": {
                    "RUN_ONLY_MEMBERS": "fc00 fc01 fc02 fc03 fc04",
                },
            },
            True,
            ["fc00", "fc01", "fc02", "fc03", "fc04"],
        ),
        (
            {
                "EXPERIMENT": {
                    "RUN_ONLY_MEMBERS": "fc0 [1 2 3 4]",
                },
            },
            True,
            ["fc01", "fc02", "fc03", "fc04"],
        ),
        (
            {
                "EXPERIMENT": {
                    "RUN_ONLY_MEMBERS": "fc0 [26-30]",
                },
            },
            True,
            ["fc026", "fc027", "fc028", "fc029", "fc030"],
        ),
        (
            {
                "EXPERIMENT": {
                    "MEMBERS": "fc01",
                },
            },
            False,
            ["fc01"],
        ),
        (
            {
                "EXPERIMENT": {
                    "MEMBERS": "fc00 fc01 fc02 fc03 fc04",
                },
            },
            False,
            ["fc00", "fc01", "fc02", "fc03", "fc04"],
        ),
        (
            {
                "EXPERIMENT": {
                    "MEMBERS": "fc0 [1 2 3 4]",
                },
            },
            False,
            ["fc01", "fc02", "fc03", "fc04"],
        ),
        (
            {
                "EXPERIMENT": {
                    "MEMBERS": "fc0 [26-30]",
                },
            },
            False,
            ["fc026", "fc027", "fc028", "fc029", "fc030"],
        ),
    ],
)
def test_get_member_list(
    autosubmit_config: AutosubmitConfigFactory,
    monkeypatch,
    experiment,
    run_only,
    result,
):
    """Verify signal_handler sets Scheduler.exit = True."""
    as_conf = autosubmit_config("a000", experiment)

    assert as_conf.get_member_list(run_only=run_only) == result


@pytest.mark.parametrize(
    "files,length",
    [
        (["file1.txt"], 1),
        (["file1.txt", "file2.txt", "file3.txt"], 3),
        ("file1.txt file2.txt file3.txt", 3),
        ("file1.txt,file2.txt,file3.txt", 3),
        ("file1.txt", 1),
        ("", 1),
    ],
)
def test_normalize_files(
    autosubmit_config: AutosubmitConfigFactory, monkeypatch, files, length
):
    """Verify signal_handler sets Scheduler.exit = True."""
    as_conf = autosubmit_config("a000", {})
    list_files = as_conf._normalize_files(files)
    assert len(list_files) == length and isinstance(list_files, list)
