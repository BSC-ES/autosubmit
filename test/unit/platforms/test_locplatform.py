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

"""Unit tests for the Local Platform."""

from pathlib import Path

import pytest

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.job.job import Job
from autosubmit.job.job_common import Status
from autosubmit.platforms.locplatform import LocalPlatform

_EXPID = 't001'


def test_local_platform_copy():
    local_platform = LocalPlatform(_EXPID, 'local', {}, auth_password=None)

    copied = local_platform.create_a_new_copy()

    assert local_platform.name == copied.name
    assert local_platform.expid == copied.expid


@pytest.mark.parametrize(
    "log_entry,tmp_entry,expected",
    [
        ("file", None, True),
        (None, "file", True),
        (None, None, True),
        ("file", "file", True),
        ("dir", None, False),
        ("dir", "file", False),
    ],
    ids=[
        "log-file",
        "tmp-file",
        "missing",
        "both-files",
        "unremovable-log-dir",
        "unremovable-log-dir-tmp-file",
    ],
)
def test_delete_file(local_platform, log_entry, tmp_entry, expected):
    """delete_file removes both candidate paths and reports whether any path remains."""
    paths = [
        local_platform.tmp_path / f"LOG_{local_platform.expid}" / "job.out",
        local_platform.tmp_path / "job.out",
    ]
    for path, entry in zip(paths, (log_entry, tmp_entry)):
        if entry == "file":
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("log")
        elif entry == "dir":
            path.mkdir(parents=True)

    assert local_platform.delete_file("job.out") is expected

    assert paths[0].exists() is (log_entry == "dir")
    assert paths[1].exists() is (tmp_entry == "dir")


def test_delete_file_unlink_error_reports_remaining(local_platform, mocker):
    """A failed unlink reports False even when the path does not stat."""
    path = local_platform.tmp_path / f"LOG_{local_platform.expid}" / "job.out"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to("missing-target")
    mocker.patch.object(Path, "unlink", side_effect=PermissionError("denied"))

    assert local_platform.delete_file("job.out") is False
    assert path.is_symlink()


@pytest.mark.parametrize(
    'stats_file_exists,job_fail_count,remote_file_exists',
    [
        (True, 0, True),
        (False, 0, False),
        (False, 1, True),
        (True, 100, True)
    ],
    ids=[
        'delete stats_file, remote file transferred',
        'no stats_file, failed to transfer',
        'no stats_file, remote file transferred',
        'delete stats_file, remote file transferred',
    ]
)
def test_get_stat_file(stats_file_exists: bool, job_fail_count: int, remote_file_exists: bool,
                       autosubmit_config, mocker):
    """Test that ``get_stat_file`` uses the correct file name."""

    as_conf = autosubmit_config(_EXPID, experiment_data={})
    exp_path = Path(BasicConfig.LOCAL_ROOT_DIR) / _EXPID

    local = LocalPlatform(_EXPID, __name__, as_conf.experiment_data)

    job = Job('job', '1', Status.WAITING, None, None)
    job.fail_count = job_fail_count

    filename = f'{job.name}_STAT_{str(job.fail_count)}'
    local_stat_path = exp_path / BasicConfig.LOCAL_TMP_DIR / filename

    if remote_file_exists:
        # Create fake remote stat file transferred.
        (exp_path / BasicConfig.LOCAL_TMP_DIR / f'LOG_{_EXPID}'/ filename).touch()

    if stats_file_exists:
        # Create fake local stat file, to be deleted before copying the remote file (created above).
        local_stat_path.touch()

    assert remote_file_exists == local.get_stat_file(job=job, attempt=job.fail_count)
    if stats_file_exists and not remote_file_exists:
        # Local stat file deleted and not recreated (no remote file to copy).
        assert not local_stat_path.exists()
    elif not stats_file_exists and remote_file_exists:
        # Remote stat file copied to local path.
        assert local_stat_path.exists()


def test_get_job_names_cmd_contains_expected_jobs() -> None:
    """The command must use ps to list processes and filter by job name.

    LocalPlatform shares the same implementation as PsPlatform for detecting
    duplicated process names on a UNIX remote host.
    """
    local = LocalPlatform(_EXPID, 'local', {})
    cmd = local._get_job_names_cmd(["job_a", "job_b"])

    assert "job_a" in cmd
    assert "job_b" in cmd


def _make_simple_job(name: str, status: Status, fail_count: int = 0):
    """Return a lightweight job object for check_all_jobs tests."""
    job = type('Job', (), {})()
    job.name = name
    job.id = 1
    job.fail_count = fail_count
    job.status = status
    job.new_status = status
    job.finished_time = None
    job.start_time_timestamp = None
    job.wrapper_type = 'simple'
    return job


@pytest.mark.parametrize('stat_line,expected_final_status', [
    ('COMPLETED', Status.COMPLETED),
    ('FAILED', Status.FAILED),
    ('', Status.RUNNING),  # STAT not flushed yet → defer
])
def test_check_all_jobs_stat_confirmation(
        tmp_path: Path,
        stat_line: str,
        expected_final_status: Status,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """check_all_jobs confirms COMPLETED scheduler status via the STAT file.

    :param tmp_path: Temporary directory for remote log files.
    :param stat_line: Last line written to the STAT file (empty = absent).
    :param expected_final_status: Expected status after check_all_jobs.
    """
    platform = LocalPlatform(expid=_EXPID, name='local', config={})
    remote_log = tmp_path / f'LOG_{_EXPID}'
    remote_log.mkdir(parents=True)
    platform.remote_log_dir = remote_log
    platform.connected = True

    job = _make_simple_job('t001_INI', status=Status.RUNNING)

    if stat_line:
        (remote_log / f'{job.name}_STAT_{job.fail_count}').write_text(
            f'900\n1000\n1060\n{stat_line}\n'
        )

    as_conf = type('Conf', (), {'get_copy_remote_logs': lambda self: None})()

    platform.check_all_jobs([job], as_conf)

    assert job.new_status == expected_final_status


def test_check_all_jobs_save_flag_set_when_status_changes(
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """check_all_jobs updates job.new_status when the STAT file reports a new status.

    :param tmp_path: Temporary directory for remote log files.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    platform = LocalPlatform(expid=_EXPID, name='local', config={})
    remote_log = tmp_path / f'LOG_{_EXPID}'
    remote_log.mkdir(parents=True)
    platform.remote_log_dir = remote_log
    platform.connected = True

    job = _make_simple_job('t001_INI', status=Status.RUNNING)
    (remote_log / f'{job.name}_STAT_{job.fail_count}').write_text('900\n1000\n1060\nCOMPLETED\n')

    as_conf = type('Conf', (), {'get_copy_remote_logs': lambda self: None})()

    platform.check_all_jobs([job], as_conf)

    assert job.new_status == Status.COMPLETED


def test_check_all_jobs_no_change_returns_false(
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """check_all_jobs keeps job.new_status as RUNNING when no STAT file is present.

    :param tmp_path: Temporary directory for remote log files.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    platform = LocalPlatform(expid=_EXPID, name='local', config={})
    remote_log = tmp_path / f'LOG_{_EXPID}'
    remote_log.mkdir(parents=True)
    platform.remote_log_dir = remote_log
    platform.connected = True

    job = _make_simple_job('t001_INI', status=Status.RUNNING)


    as_conf = type('Conf', (), {'get_copy_remote_logs': lambda self: None})()

    platform.check_all_jobs([job], as_conf)

    assert job.new_status == Status.RUNNING


@pytest.mark.parametrize("content,expected", [
    ("[INFO] JOBID=42\nline2\n", 42),
    ("[INFO] JOBID=99999\n", 99999),
    ("line without jobid\n", None),
    ("", None),
])
def test_read_jobid_from_remote_log(tmp_path, content, expected):
    platform = LocalPlatform(_EXPID, 'local', {}, auth_password=None)
    log_file = tmp_path / 'job.out'
    log_file.write_text(content)
    result = platform.read_jobid_from_remote_log(str(log_file))
    assert result == expected


def test_read_jobid_from_remote_log_not_exists(tmp_path):
    platform = LocalPlatform(_EXPID, 'local', {}, auth_password=None)
    result = platform.read_jobid_from_remote_log(str(tmp_path / 'noexist.out'))
    assert result is None
