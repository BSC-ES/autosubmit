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

import os
from collections.abc import Generator
from getpass import getuser
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import paramiko
import pytest

from autosubmit.job.job import Job
from autosubmit.job.job_common import Status
from autosubmit.job.manage import change_status
from autosubmit.log.log import AutosubmitCritical, AutosubmitError
from autosubmit.platforms.locplatform import LocalPlatform

# noinspection PyProtectedMember
from autosubmit.platforms.paramiko_platform import (
    _DEFAULT_MAX_TRANSPORT_RETRIALS,
    _DEFAULT_SSH_KEEPALIVE,
    ParamikoPlatform,
    ParamikoPlatformException,
    _get_user_config_file,
    _init_poller,
)
from autosubmit.platforms.platform_type import PlatformType
from autosubmit.platforms.psplatform import PsPlatform
from autosubmit.platforms.slurmplatform import SlurmPlatform

if TYPE_CHECKING:
    # noinspection PyProtectedMember
    from _pytest._py.path import LocalPath


@pytest.fixture
def paramiko_platform() -> Generator[ParamikoPlatform, None, None]:
    local_root_dir = TemporaryDirectory()
    config = {
        "LOCAL_ROOT_DIR": local_root_dir.name,
        "LOCAL_TMP_DIR": "tmp",
    }
    platform = ParamikoPlatform(expid='a000', name='local', config=config)
    platform.TYPE = PlatformType.LOCAL
    platform.job_status = {
        'COMPLETED': [],
        'RUNNING': [],
        'QUEUING': [],
        'FAILED': []
    }
    yield platform
    local_root_dir.cleanup()


@pytest.fixture
def ps_platform(tmpdir) -> Generator[tuple[PsPlatform, Path], None, None]:
    tmp_path = Path(tmpdir)
    tmpdir.owner = tmp_path.owner()
    config = {
        "LOCAL_ROOT_DIR": str(tmpdir),
        "LOCAL_TMP_DIR": "tmp",
        "PLATFORMS": {
            "pytest-ps": {
                "type": "ps",
                "host": "127.0.0.1",
                "user": tmpdir.owner,
                "project": "whatever",
                "scratch_dir": f"{Path(tmpdir).name}",
                "MAX_WALLCLOCK": "48:00",
                "DISABLE_RECOVERY_THREADS": True
            }
        }
    }
    platform = PsPlatform(expid='a000', name='local-ps', config=config)
    platform.host = '127.0.0.1'
    platform.user = tmpdir.owner
    platform.root_dir = Path(tmpdir) / "remote"
    platform.root_dir.mkdir(parents=True, exist_ok=True)
    yield platform, tmpdir


def test_paramiko_platform_exception():
    e = ParamikoPlatformException('test')
    assert e.message == 'test'


def test_paramiko_platform_constructor(paramiko_platform):
    platform = paramiko_platform
    assert platform.name == 'local'
    assert platform.expid == 'a000'
    assert platform.config["LOCAL_ROOT_DIR"] == platform.config["LOCAL_ROOT_DIR"]
    assert platform.header is None
    assert platform.wrapper is None
    assert platform.header is None
    assert len(platform.job_status) == 4


def test_check_all_jobs_send_command1_raises_autosubmit_error(mocker, paramiko_platform):
    mocker.patch('autosubmit.platforms.paramiko_platform.Log')
    mocker.patch('autosubmit.platforms.paramiko_platform.sleep')

    platform = paramiko_platform
    platform.get_check_all_jobs_cmd = mocker.Mock()
    platform.get_check_all_jobs_cmd.side_effect = ['ls']
    platform.send_command = mocker.Mock()
    ae = AutosubmitError(message='Test', code=123, trace='ERR!')
    platform.send_command.side_effect = ae
    as_conf = mocker.Mock()
    as_conf.get_copy_remote_logs.return_value = None
    job = mocker.Mock()
    job.id = 'TEST'
    job.name = 'TEST'
    with pytest.raises(AutosubmitError) as cm:
        platform.check_all_jobs(
            job_list=[job],
            as_conf=as_conf,
            retries=-1)
    assert cm.value.message in ae.error_message
    assert cm.value.code == 6000
    assert cm.value.trace is None


def test_check_all_jobs_send_command2_raises_autosubmit_error(mocker, paramiko_platform):
    mocker.patch('autosubmit.platforms.paramiko_platform.sleep')

    platform = paramiko_platform
    platform.get_check_all_jobs_cmd = mocker.Mock()
    platform.get_check_all_jobs_cmd.side_effect = ['ls']
    platform.send_command = mocker.Mock()
    ae = AutosubmitError(message='Test', code=123, trace='ERR!')
    platform.send_command.side_effect = [None, ae]
    platform._check_jobid_in_queue = mocker.Mock(return_value=False)
    as_conf = mocker.Mock()
    as_conf.get_copy_remote_logs.return_value = None
    job = mocker.Mock()
    job.id = 'TEST'
    job.name = 'TEST'
    job.status = Status.UNKNOWN

    with pytest.raises(AutosubmitError) as cm:
        platform.check_all_jobs(
            job_list=[job],
            as_conf=as_conf,
            retries=1)
    assert cm.value.message in ae.error_message
    assert cm.value.code == 6000
    assert cm.value.trace is None


def test_ps_get_multi_submit_cmd(ps_platform):
    platform, _ = ps_platform
    platform.remote_log_dir = platform.root_dir

    package = type("DummyPackage", (), {
        "export": "",
        "timeout": 78,
        "x11_options": "",
        "executable": "/bin/bash",
        "fail_count": 0,
        "ec_queue": None,
    })()

    command = platform.get_multi_submit_cmd({"job.cmd": package})

    assert "job.cmd" in command
    assert "timeout 78" in command


def add_ssh_config_file(tmpdir, user, content):
    if not tmpdir.join(".ssh").exists():
        tmpdir.mkdir(".ssh")
    if user:
        ssh_config_file = tmpdir.join(f".ssh/config_{user}")
    else:
        ssh_config_file = tmpdir.join(".ssh/config")
    ssh_config_file.write(content)


@pytest.fixture(scope="function")
def generate_all_files(tmpdir):
    ssh_content = """
Host mn5-gpp
    User %change%
    HostName glogin1.bsc.es
    ForwardAgent yes
"""
    for user in [getuser(), "dummy-one"]:
        ssh_content_user = ssh_content.replace("%change%", user)
        add_ssh_config_file(tmpdir, user, ssh_content_user)
    return tmpdir


@pytest.mark.parametrize(
    "user,env_ssh_config_defined",
    [
        (os.environ["USER"], True),
        (os.environ["USER"], False),
        ("dummy-one", True),
        ("dummy-one", False),
        ("not-exists", True),
        ("not_exists", False)
    ],
    ids=[
        "OWNER + AS_ENV_CONFIG_SSH_PATH(defined)",
        "OWNER + AS_ENV_CONFIG_SSH_PATH(not defined)",
        "SUDO USER(exists) + AS_ENV_CONFIG_SSH_PATH(defined)",
        "SUDO USER(exists) + AS_ENV_CONFIG_SSH_PATH(not defined)",
        "SUDO USER(not exists) + AS_ENV_CONFIG_SSH_PATH(defined)",
        "SUDO USER(not exists) + AS_ENV_CONFIG_SSH_PATH(not defined)"
    ]
)
def test__get_user_config_file(user: str, env_ssh_config_defined: bool, tmpdir, autosubmit_config, generate_all_files):
    tmp_dir = str(tmpdir)
    experiment_data = {
        "ROOTDIR": tmp_dir,
        "PROJDIR": tmp_dir,
        "LOCAL_TMP_DIR": tmp_dir,
        "LOCAL_ROOT_DIR": tmp_dir,
        "AS_ENV_CURRENT_USER": user,
    }
    as_env_ssh_config_path = None
    if env_ssh_config_defined:
        experiment_data["AS_ENV_SSH_CONFIG_PATH"] = str(tmpdir.join(f".ssh/config_{user}"))
        as_env_ssh_config_path = Path(experiment_data["AS_ENV_SSH_CONFIG_PATH"])

    as_conf = autosubmit_config(expid='a000', experiment_data=experiment_data)

    user_config_file = _get_user_config_file(
        as_conf.is_current_real_user_owner,
        as_env_ssh_config_path,
        experiment_data.get('AS_ENV_CURRENT_USER', None)
    )

    if as_conf.is_current_real_user_owner:
        # The user is the owner, the code immediately loads the user's config.
        assert user_config_file == Path("~/.ssh/config").expanduser()
    elif not as_env_ssh_config_path:
        # The user is not the owner, but no env var was given, so we search in the home directory.
        assert user_config_file == Path(f"~/.ssh/config_{user}").expanduser()
    else:
        # Otherwise, we now confirm that the file was loaded using the env var value path.
        assert user_config_file == Path(tmpdir, f".ssh/config_{user}").expanduser()


def test__get_user_config_file_invalid_settings():
    """Test that an error is raised when the user is not the owner and no values
    were provided to locate its SSH configuration file."""
    with pytest.raises(ValueError):
        _get_user_config_file(False, None, None)


def test_submit_multiple_jobs(mocker, autosubmit_config, tmpdir):
    experiment_data = {
        "ROOTDIR": str(tmpdir),
        "PROJDIR": str(tmpdir),
        "LOCAL_TMP_DIR": str(tmpdir),
        "LOCAL_ROOT_DIR": str(tmpdir),
        "AS_ENV_CURRENT_USER": "dummy",
    }
    platform = ParamikoPlatform(expid='a000', name='local', config=experiment_data)
    platform._ssh_config = mocker.MagicMock()
    platform.get_submit_cmd = mocker.MagicMock(return_value="dummy")
    platform.send_command = mocker.MagicMock(return_value=True)
    platform.get_submitted_job_id = mocker.MagicMock(return_value=[10000])
    platform._ssh_output = "10000"
    jobs_id = platform.submit_multiple_jobs({"dummy.cmd": mocker.MagicMock()})
    assert jobs_id == [10000]


def test_get_pscall(paramiko_platform):
    job_id = 42
    output = paramiko_platform.get_pscall(job_id)
    assert f'-p {job_id}' in output


def test_remove_multiple_files_no_error_path_does_not_exist(paramiko_platform):
    """Test that calling a platform function to remove multiple files accepts non-existing directories. """
    from uuid import uuid4
    paramiko_platform.tmp_path = Path('non-existing-path-' + uuid4().hex)
    assert paramiko_platform.remove_multiple_files([]) == ""


@pytest.mark.parametrize(
    'exception,expected',
    [
        [Exception, None],
        [None, True]
    ]
)
def test_init_local_x11_display(exception: Exception | None, expected: bool | None, paramiko_platform, mocker):
    """Test the X11 display initialization.

    We rely heavily on mocking here.

    If an error is provided, then we expect the local X11 to be initialized to ``None``.

    If no error provided, our mock will return ``True``.
    """
    if exception:
        mocker.patch('autosubmit.platforms.paramiko_platform.xlib_connect.get_display', side_effect=exception)
    else:
        mocker.patch('autosubmit.platforms.paramiko_platform.xlib_connect.get_display', return_value=expected)

    paramiko_platform._init_local_x11_display()

    assert expected == paramiko_platform.local_x11_display


@pytest.mark.parametrize(
    'platform,expected_poller',
    [
        ('linux', 'poll'),
        ('darwin', 'kqueue')
    ]
)
def test_poller(platform: str, expected_poller: str, mocker, paramiko_platform):
    """Test the file descriptor poller, initialized to kqueue on Linux, and poll on other systems. """
    mocked_sys = mocker.patch("autosubmit.platforms.paramiko_platform.sys")
    mocked_sys.platform = platform

    mocked_select = mocker.patch("autosubmit.platforms.paramiko_platform.select")

    poller = object()
    kqueue = object()

    mocked_select.poll.return_value = poller
    mocked_select.kqueue.return_value = kqueue

    result = _init_poller()

    if expected_poller == "poll":
        assert result is poller
        mocked_select.poll.assert_called_once_with()
        mocked_select.kqueue.assert_not_called()
    else:
        assert result is kqueue
        mocked_select.kqueue.assert_called_once_with()
        mocked_select.poll.assert_not_called()


@pytest.mark.parametrize(
    'job_list,expected',
    [
        (
                [], ''
        ),
        (
                [
                    Job(job_id='10', name='')
                ],
                '10'
        ),
        (
                [
                    Job(job_id='1', name=''),
                    Job(job_id='2', name='')
                ],
                '1,2'
        ),
        (
                [
                    Job(job_id=None, name=''),
                    Job(job_id='2', name='')
                ],
                '0,2'
        )
    ]
)
def test_parse_joblist(job_list: list, expected: str, paramiko_platform: ParamikoPlatform):
    """Test that the conversion of a list of jobs to str is working correctly. """
    cmd = paramiko_platform.parse_job_list(job_list)
    assert cmd == expected


@pytest.mark.parametrize(
    'error,expected_error_or_return_value',
    [
        (IOError, False),
        (ValueError, False),
        (Exception, False),
        (ValueError("There is a garbage truck over there"), AutosubmitCritical)
    ]
)
def test_delete_file_errors(error, expected_error_or_return_value, paramiko_platform: ParamikoPlatform, mocker):
    """Test the error paths for ``delete_file``.

    The main execution path of that function is tested with an integration test.
    """
    mocked_ftp_channel = mocker.MagicMock()
    mocked_ftp_channel.remove.side_effect = error
    paramiko_platform._ftpChannel = mocked_ftp_channel

    if expected_error_or_return_value is AutosubmitCritical:
        with pytest.raises(expected_error_or_return_value):  # type: ignore
            paramiko_platform.delete_file('a.txt')
    else:
        r = paramiko_platform.delete_file('a.txt')
        assert r == expected_error_or_return_value


@pytest.mark.parametrize(
    'error,must_exist,expected_error_or_return_value',
    [
        (OSError("Garbage"), True, AutosubmitError),
        (OSError("garbage"), True, AutosubmitError),
        (OSError("DifferentIssue"), False, False),
        (Exception("Garbage"), True, AutosubmitError),
        (Exception("garbage"), True, AutosubmitError),
        (Exception("DifferentIssue"), False, False)
    ],
    ids=[
            "OSError garbage should exists",
            "OSError garbage optional",
            "OSError garbage missing",
            "Exception garbage should exists",
            "Exception garbage optional",
            "Exception garbage missing",
    ]
)
def test_move_file_errors(error, must_exist, expected_error_or_return_value, paramiko_platform: ParamikoPlatform,
                          mocker, tmp_path):
    """Test the error paths for ``move_file``.

    The main execution path of that function is tested with an integration test.
    """
    paramiko_platform._ftpChannel = mocker.MagicMock()
    paramiko_platform._ftpChannel.stat.side_effect = error
    paramiko_platform._ftpChannel.rename.side_effect = error

    if expected_error_or_return_value is AutosubmitError:
        with pytest.raises(expected_error_or_return_value) as exc_info:  # type: ignore
            paramiko_platform.move_file('a.txt', 'b.txt', must_exist=must_exist)

        files_path = paramiko_platform.files_path
        assert str(files_path / 'a.txt') in str(exc_info.value)
        assert str(files_path / files_path / 'a.txt') not in str(exc_info.value)
    else:
        r = paramiko_platform.move_file('a.txt', 'b.txt', must_exist=must_exist)
        assert r == expected_error_or_return_value


@pytest.mark.parametrize(
    'header_fn,directive,value',
    [
        ('get_queue_directive', '%QUEUE_DIRECTIVE%', '-q debug'),
        ('get_processors_directive', '%NUMPROC_DIRECTIVE%', '-np 10'),
        ('get_partition_directive', '%PARTITION_DIRECTIVE%', '-p 1'),
        ('get_tasks_per_node', '%TASKS_PER_NODE_DIRECTIVE%', '-t 1'),
        ('get_threads_per_task', '%THREADS_PER_TASK_DIRECTIVE%', '-tt 11'),
        ('get_custom_directives', '%CUSTOM_DIRECTIVES%', '-t 10'),
        ('get_exclusive_directive', '%EXCLUSIVE_DIRECTIVE%', '--exclusive'),
        ('get_account_directive', '%ACCOUNT_DIRECTIVE%', '-A bsc'),
        ('get_shape_directive', '%SHAPE_DIRECTIVE%', '-s q'),
        ('get_nodes_directive', '%NODES_DIRECTIVE%', '-n 1'),
        ('get_reservation_directive', '%RESERVATION_DIRECTIVE%', '--reservation abc'),
        ('get_memory_directive', '%MEMORY_DIRECTIVE%', '--mem 1G'),
        ('get_memory_per_task_directive', '%MEMORY_PER_TASK_DIRECTIVE%', '-mt 1G'),
        ('get_hyperthreading_directive', '%HYPERTHREADING_DIRECTIVE%', '-h')
    ]
)
def test_get_header(header_fn: str, directive: str, value: str, paramiko_platform: ParamikoPlatform, mocker):
    job = Job(job_id='test', name='test')
    job.packed = True
    job.het = {}
    job.x11 = True

    job.processors = 1
    paramiko_platform._header = mocker.Mock(spec=object)
    paramiko_platform.header.SERIAL = f'{directive}\n%X11%'

    setattr(paramiko_platform._header, header_fn, lambda *args, **kwargs: value)

    header = paramiko_platform.get_header(job, {})

    assert directive not in header, "Directive was not replaced!"
    assert value in header, "Value not found!"
    assert '%X11%' not in header, "X11 was not replaced!"
    assert 'SBATCH --x11=batch' in header


def test_check_remote_log_dir_errors(paramiko_platform: ParamikoPlatform, mocker):
    """Test the error paths for ``check_remote_log_dir``.

    The main execution path of that function is tested with an integration test.
    """
    mocker.patch.object(paramiko_platform, 'send_command', side_effect=Exception)
    with pytest.raises(AutosubmitError):
        paramiko_platform.check_remote_log_dir()

    mocked_log = mocker.patch('autosubmit.platforms.paramiko_platform.Log')
    mocker.patch.object(paramiko_platform, 'send_command', lambda *args, **kwargs: False)
    mocker.patch.object(paramiko_platform, 'get_mkdir_cmd', return_value=False)
    paramiko_platform.check_remote_log_dir()
    assert mocked_log.debug.call_count == 1
    assert 'Could not create the DIR' in mocked_log.debug.call_args_list[0][0][0]


@pytest.mark.parametrize(
    'executable,timeout',
    [
        ('/bin/bash', 0),
        ('/bin/bash', 1),
        ('', 1)
    ],
    ids=[
        'bash without timeout',
        'bash with timeout',
        'no executable but still bash (type), with timeout'
    ]
)
def test_get_call(executable: str, timeout, paramiko_platform: ParamikoPlatform):
    call = paramiko_platform.get_call(
        script_name='job_a',
        timeout=timeout,
        export='',
        executable=executable,
        x11_options='',
        fail_count=0,
        sub_queue=None,
    )

    call = call.strip()

    assert 'echo $(date +%s) > job_a_STAT_0' in call
    assert 'nohup' in call
    if timeout > 0:
        assert 'timeout' in call
    assert 'job_a' in call


def test_get_call_no_job(paramiko_platform: ParamikoPlatform):
    call = paramiko_platform.get_call(
        script_name='job_a',
        timeout=-1,
        export='',
        executable='',
        x11_options='',
        fail_count=0,
        sub_queue=None,
    )
    assert 'nohup' in call
    assert 'job_a' in call


@pytest.mark.parametrize(
    'exception_message,must_exist,ignore_log,messages',
    [
        ('Garbage', True, False, ['skipping', 'does not exist']),
        ('Garbage', False, False, ['skipping', 'be retrieved']),
        ('error', True, False, ['does not exist']),
        ('error', False, False, ['be retrieved']),
        ('Garbage', True, True, []),
        ('Garbage', False, True, []),
        ('error', True, True, []),
        ('error', False, True, [])
    ]
)
def test_get_file_errors(exception_message: bool, must_exist: bool, ignore_log: bool,
                         messages: list, paramiko_platform: ParamikoPlatform, tmp_path, mocker):
    # TODO: There is probably a bug in the code checking for exception messages, but not sure if we just fix that
    #       or if that logic is not necessary -- after all, it is working fine without that? Or maybe not...
    #       To reproduce the bug, just change the first message from "Garbage" to "The Garbage", and
    #       now the test should fail.

    paramiko_platform.tmp_path = tmp_path
    paramiko_platform.TYPE = PlatformType.SLURM

    mocked_log = mocker.patch('autosubmit.platforms.paramiko_platform.Log')
    mocked_ftp_channel = mocker.MagicMock()
    mocked_ftp_channel.get.side_effect = Exception(exception_message)
    mocker.patch.object(paramiko_platform, '_ftpChannel', mocked_ftp_channel)

    assert not paramiko_platform.get_file('anyfile.txt', must_exist=must_exist, ignore_log=ignore_log)

    if ignore_log:
        assert mocked_log.printlog.call_count == 0
    else:
        assert mocked_log.printlog.call_count == len(messages)


def test__load_ssh_config_missing_ssh_config(
        tmp_path: 'LocalPath',
        mocker
):
    """Test that the user is warned when the expected SSH file cannot be located."""
    mocked_log = mocker.patch('autosubmit.platforms.paramiko_platform.Log')
    experiment_data = {
        "ROOTDIR": str(tmp_path),
        "PROJDIR": str(tmp_path),
        "LOCAL_TMP_DIR": str(tmp_path),
        "LOCAL_ROOT_DIR": str(tmp_path),
        "AS_ENV_CURRENT_USER": "dummy",
    }
    platform = ParamikoPlatform(expid='a000', name='local', config=experiment_data)
    platform.config['AS_ENV_SSH_CONFIG_PATH'] = str(tmp_path / 'you-cannot-find-me')

    as_conf = mocker.MagicMock()
    as_conf.is_current_real_user_owner = False

    # TODO: We must be able to test that we are not loading the right SSH, without a mock here.
    mocker.patch('autosubmit.platforms.paramiko_platform._create_ssh_client', side_effect=ValueError)
    # mocker.

    with pytest.raises(AutosubmitError):
        try:
            platform.connect(as_conf, reconnect=False, log_recovery_process=False)
        finally:
            platform.close_connection()

    assert mocked_log.warning.called


@pytest.mark.parametrize("output,expected", [
    ("", {}),
    ("   \n\n  \n", {}),
    ("job_a:1001\n", {"job_a": ["1001"]}),
    ("job_a:1003,1001,1002\n", {"job_a": ["1001", "1002", "1003"]}),
    ("job_a:101\njob_b:202,203\n", {"job_a": ["101"], "job_b": ["202", "203"]}),
    ("job_a:\n", {"job_a": []}),
])
def test_parse_job_names(output: str, expected: dict) -> None:
    """Parse grouped job-name output into the expected name-to-IDs mapping.

    :param output: Raw command output in ``JobName:id,id2`` format.
    :param expected: Mapping of job name to sorted job IDs.
    """
    assert ParamikoPlatform._parse_job_names(output) == expected


def test_check_and_cancel_duplicated_job_names_no_duplicates(
        slurm_platform: SlurmPlatform,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not call cancel_jobs when no job name appears more than once.

    :param slurm_platform: Slurm platform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(slurm_platform, "send_command", lambda cmd, **_: None)
    slurm_platform._ssh_output = "job_a:1001\n"

    cancelled: list[str] = []
    monkeypatch.setattr(slurm_platform, "cancel_jobs", lambda ids: cancelled.extend(ids))

    slurm_platform._check_and_cancel_duplicated_job_names({"job_a.cmd": None})

    assert cancelled == []


def test_check_and_cancel_duplicated_job_names_with_duplicates(
        slurm_platform: SlurmPlatform,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancel the oldest (lowest-sorted) ID when a job name has multiple entries.

    :param slurm_platform: Slurm platform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(slurm_platform, "send_command", lambda cmd, **_: None)
    slurm_platform._ssh_output = "job_a:1001,1002\n"

    cancelled: list[str] = []
    monkeypatch.setattr(slurm_platform, "cancel_jobs", lambda ids: cancelled.extend(ids))

    slurm_platform._check_and_cancel_duplicated_job_names({"job_a.cmd": None})

    assert cancelled == ["1001"]


def test_check_and_cancel_duplicated_job_names_empty_output(
        slurm_platform: SlurmPlatform,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Do not cancel anything when the command returns empty output.

    :param slurm_platform: Slurm platform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(slurm_platform, "send_command", lambda cmd, **_: None)
    slurm_platform._ssh_output = ""

    cancelled: list[str] = []
    monkeypatch.setattr(slurm_platform, "cancel_jobs", lambda ids: cancelled.extend(ids))

    slurm_platform._check_and_cancel_duplicated_job_names({"job_a.cmd": None})

    assert cancelled == []


@pytest.mark.parametrize(
    "ssh_output, expected_job_ids",
    [
        pytest.param(
            "JOBID,NAME\n12345,short_name\n",
            ["12345"],
            id="short-name",
        ),
        pytest.param(
            "JOBID,NAME\n12345," + "a" * 50 + "\n",
            ["12345"],
            id="long-truncated-name",
        ),
        pytest.param(
            "JOBID,NAME\n12345,short\n67890," + "b" * 50 + "\n",
            ["12345", "67890"],
            id="mixed-names",
        ),
    ],
)
def test_get_job_id_by_job_name_parses_truncated_names(
        slurm_platform: SlurmPlatform,
        monkeypatch: pytest.MonkeyPatch,
        ssh_output: str,
        expected_job_ids: list[str],
) -> None:
    """Parse job IDs correctly even when squeue truncates long job names.

    ``squeue -o %A,%.50j`` limits the name column to 50 chars.  Autosubmit
    only needs the first column (job ID), so truncation must not break parsing.

    :param slurm_platform: Slurm platform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    :param ssh_output: Simulated squeue output.
    :param expected_job_ids: Expected parsed job identifiers.
    """
    monkeypatch.setattr(slurm_platform, "send_command", lambda cmd, **_: None)
    slurm_platform._ssh_output = ssh_output

    assert slurm_platform.get_job_id_by_job_name("any_name") == expected_job_ids


def test_submit_multiple_jobs_empty_input_returns_empty(
        paramiko_platform: ParamikoPlatform,
) -> None:
    """Return an empty list immediately when no scripts are provided.

    :param paramiko_platform: ParamikoPlatform under test.
    """
    assert paramiko_platform.submit_multiple_jobs({}) == []


def test_submit_multiple_jobs_uses_fallback_when_count_mismatch(
        paramiko_platform: ParamikoPlatform,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use get_submitted_jobs_by_name when direct parse returns the wrong count.

    :param paramiko_platform: ParamikoPlatform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(paramiko_platform, "send_command", lambda cmd, **_: None)
    monkeypatch.setattr(paramiko_platform, "get_multi_submit_cmd", lambda _: "dummy_cmd")
    paramiko_platform._ssh_output = ""
    monkeypatch.setattr(paramiko_platform, "get_submitted_job_id", lambda out, **_: [])
    monkeypatch.setattr(paramiko_platform, "get_submitted_jobs_by_name", lambda names: [101])

    result = paramiko_platform.submit_multiple_jobs({"job_a.cmd": object()})

    assert result == [101]


def test_submit_multiple_jobs_raises_when_both_paths_fail(
        paramiko_platform: ParamikoPlatform,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Raise AutosubmitError (6005) when both direct and fallback ID parsing fail.

    :param paramiko_platform: ParamikoPlatform under test.
    :param monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(paramiko_platform, "send_command", lambda cmd, **_: None)
    monkeypatch.setattr(paramiko_platform, "get_multi_submit_cmd", lambda _: "dummy_cmd")
    monkeypatch.setattr(paramiko_platform, "cancel_jobs", lambda ids: None)
    paramiko_platform._ssh_output = ""
    monkeypatch.setattr(paramiko_platform, "get_submitted_job_id", lambda out, **_: [])
    monkeypatch.setattr(paramiko_platform, "get_submitted_jobs_by_name", lambda names: [])

    with pytest.raises(AutosubmitError) as exc_info:
        paramiko_platform.submit_multiple_jobs({"job_a.cmd": object()})

    assert exc_info.value.code == 6005


def test_ps_get_job_names_cmd_contains_expected_components(
        ps_platform: tuple,
) -> None:
    """The PS command must use ps and grep to filter by job name.

    :param ps_platform: Local ps_platform fixture (platform, tmpdir).
    """
    platform, _ = ps_platform
    cmd = platform._get_job_names_cmd(["job_a", "job_b"])

    assert "job_a" in cmd
    assert "job_b" in cmd


@pytest.mark.parametrize("mode", ["all", "specific"])
def test_get_completed_job_names(tmp_path: Path, mode: str) -> None:
    """Test that completed job names are correctly retrieved from the remote platform."""
    # Actually we want to test a paramiko function, but using local platform for simplicity with the "send_command" part.
    platform = LocalPlatform(expid='t001', name='local', config={})
    platform.remote_log_dir = tmp_path / 't001/remote_logs'
    platform.remote_log_dir.mkdir(parents=True, exist_ok=True)
    platform.connected = True
    completed_jobs = ['job1_COMPLETED', 'job2_COMPLETED', 'job3_COMPLETED']
    for job_file in completed_jobs:
        (platform.remote_log_dir / job_file).touch()

    if mode == "all":
        job_names = platform.get_completed_job_names()
        expected_job_names = ['job1', 'job2', 'job3']
    else:
        job_names = platform.get_completed_job_names(job_names=['job1', 'job3'])
        expected_job_names = ['job1', 'job3']
    assert set(job_names) == set(expected_job_names)


@pytest.mark.parametrize(
    "job_names, expected_deleted",
    [
        (
            ["job1"],
            {"job1_CHECKPOINT_1_1", "job1_CHECKPOINT_2_3"},
        ),
        (
            ["job1", "job2"],
            {
                "job1_CHECKPOINT_1_1",
                "job1_CHECKPOINT_2_3",
                "job2_CHECKPOINT_1_1",
            },
        ),
        ([], set()),
    ],
    ids=["single-job", "multiple-jobs", "empty-job-list"],
)
def test_delete_previous_checkpoint_files_by_job_names(
    tmp_path: Path,
    job_names: list[str],
    expected_deleted: set[str],
) -> None:
    """LocalPlatform removes all CHECKPOINT files of the selected jobs across attempts."""
    platform = LocalPlatform(expid='t001', name='local', config={})
    platform.remote_log_dir = tmp_path / 't001/remote_logs'
    platform.remote_log_dir.mkdir(parents=True, exist_ok=True)
    all_files = {
        'job1_CHECKPOINT_1_1',
        'job1_CHECKPOINT_2_3',
        'job2_CHECKPOINT_1_1',
        'job10_CHECKPOINT_1_1',
        'job1_STAT_0',
    }
    for name in all_files:
        (platform.remote_log_dir / name).touch()

    platform.delete_previous_checkpoint_files_by_job_names(job_names)

    for name in all_files:
        assert (platform.remote_log_dir / name).exists() is (name not in expected_deleted)


def test_delete_previous_checkpoint_files_by_job_names_skips_when_expid_not_in_log_dir(
    tmp_path: Path,
) -> None:
    """No files are removed when the log dir does not belong to the platform expid."""
    platform = LocalPlatform(expid='t001', name='local', config={})
    platform.remote_log_dir = tmp_path / 'other/LOG_other'
    platform.remote_log_dir.mkdir(parents=True, exist_ok=True)
    target = platform.remote_log_dir / 'job1_CHECKPOINT_1_1'
    target.touch()

    platform.delete_previous_checkpoint_files_by_job_names(['job1'])

    assert target.exists()


def _make_job(name: str, job_id: str, status: int, platform: ParamikoPlatform) -> Job:
    """Return a minimal Job attached to ``platform``."""
    job = Job(name=name, job_id=job_id, status=status, priority=0)
    job.platform = platform
    return job


@pytest.fixture
def multi_platform_setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    """Return LOCAL, PS, and SLURM platforms with cancel_jobs patched to a tracker."""
    base_config = {"LOCAL_ROOT_DIR": str(tmp_path), "LOCAL_TMP_DIR": "tmp"}
    slurm_config = {**base_config, "LOCAL_ASLOG_DIR": "ASLOGS"}

    local = LocalPlatform(expid="a000", name="local", config=base_config)
    ps = PsPlatform(expid="a000", name="ps", config=base_config)
    slurm = SlurmPlatform(expid="a000", name="slurm", config=slurm_config)

    cancelled: dict[str, list[list[str]]] = {"local": [], "ps": [], "slurm": []}
    for platform, key in [(local, "local"), (ps, "ps"), (slurm, "slurm")]:
        monkeypatch.setattr(
            platform, "cancel_jobs", lambda ids, _k=key: cancelled[_k].append(list(ids))
        )

    return {"platforms": {"local": local, "ps": ps, "slurm": slurm}, "cancelled": cancelled}


@pytest.mark.parametrize(
    "active_status",
    [Status.QUEUING, Status.RUNNING, Status.SUBMITTED],
    ids=["QUEUING", "RUNNING", "SUBMITTED"],
)
def test_change_status_sends_batch_cancel_per_platform(
        active_status: int,
        multi_platform_setup: dict,
) -> None:
    """Test that N active jobs per platform produce exactly one batched cancel call containing all IDs."""
    platforms = multi_platform_setup["platforms"]
    cancelled = multi_platform_setup["cancelled"]

    jobs_per_platform = 3
    all_jobs = [
        _make_job(f"job_{name}_{i}", f"{name[0]}{i}", active_status, platform)
        for name, platform in platforms.items()
        for i in range(jobs_per_platform)
    ]

    changes = change_status(
        final="FAILED",
        final_status=Status.FAILED,
        final_list=all_jobs,
        save=True,
        definitive_platforms=list(platforms.keys()),
    )

    assert len(changes) == jobs_per_platform * len(platforms)
    for job in all_jobs:
        assert job.status == Status.FAILED
        assert job.name in changes

    for platform_name, platform in platforms.items():
        assert len(cancelled[platform_name]) == 1, (
            f"Expected one batched cancel for '{platform_name}', "
            f"got {len(cancelled[platform_name])}"
        )
        expected_ids = {f"{platform_name[0]}{i}" for i in range(jobs_per_platform)}
        assert set(cancelled[platform_name][0]) == expected_ids


@pytest.mark.parametrize(
    "initial_status,final,final_status",
    [
        (Status.WAITING, "FAILED", Status.FAILED),
        (Status.READY, "COMPLETED", Status.COMPLETED),
        (Status.FAILED, "WAITING", Status.WAITING),
    ],
    ids=["WAITING->FAILED", "READY->COMPLETED", "FAILED->WAITING"],
)
def test_change_status_applies_status_to_all_jobs(
        initial_status: int,
        final: str,
        final_status: int,
        multi_platform_setup: dict,
) -> None:
    """Test that change_status sets the target status on all jobs and records them in performed_changes."""
    platforms = multi_platform_setup["platforms"]
    jobs = [
        _make_job(f"job_{name}", str(i), initial_status, platform)
        for i, (name, platform) in enumerate(platforms.items())
    ]

    changes = change_status(
        final=final,
        final_status=final_status,
        final_list=jobs,
        save=False,
        definitive_platforms=[],
    )

    for job in jobs:
        assert job.status == final_status
        assert job.name in changes
        assert Status.VALUE_TO_KEY[initial_status] in changes[job.name]
        assert final in changes[job.name]


def test_change_status_skips_jobs_already_at_final_status(
        multi_platform_setup: dict,
) -> None:
    """Test that jobs already at the target status produce no entry in performed_changes."""
    platforms = multi_platform_setup["platforms"]
    jobs = [
        _make_job(f"job_{name}", str(i), Status.FAILED, platform)
        for i, (name, platform) in enumerate(platforms.items())
    ]

    changes = change_status(
        final="FAILED",
        final_status=Status.FAILED,
        final_list=jobs,
        save=False,
        definitive_platforms=[],
    )

    assert changes == {}
    for job in jobs:
        assert job.status == Status.FAILED


@pytest.mark.parametrize(
    "active_status",
    [Status.QUEUING, Status.RUNNING, Status.SUBMITTED],
    ids=["QUEUING", "RUNNING", "SUBMITTED"],
)
def test_change_status_skips_active_job_with_unreachable_platform(
        active_status: int,
        multi_platform_setup: dict,
) -> None:
    """Test that active jobs whose platforms are all unreachable keep their original status."""
    platforms = multi_platform_setup["platforms"]
    jobs = [
        _make_job(f"job_{name}", str(i), active_status, platform)
        for i, (name, platform) in enumerate(platforms.items())
    ]

    changes = change_status(
        final="FAILED",
        final_status=Status.FAILED,
        final_list=jobs,
        save=True,
        definitive_platforms=[],  # no platform reachable
    )

    assert changes == {}
    for job in jobs:
        assert job.status == active_status


def test_change_status_no_cancel_when_save_is_false(
        multi_platform_setup: dict,
) -> None:
    """Test that no cancel is dispatched to any platform when save is False."""
    platforms = multi_platform_setup["platforms"]
    cancelled = multi_platform_setup["cancelled"]

    jobs = [
        _make_job(f"job_{name}", str(i), Status.RUNNING, platform)
        for i, (name, platform) in enumerate(platforms.items())
    ]

    changes = change_status(
        final="FAILED",
        final_status=Status.FAILED,
        final_list=jobs,
        save=False,
        definitive_platforms=list(platforms.keys()),
    )

    for job in jobs:
        assert job.status == Status.FAILED
        assert job.name in changes
    for platform_name in ("local", "ps", "slurm"):
        assert cancelled[platform_name] == []


def test_change_status_handles_cancel_failure_gracefully(
        multi_platform_setup: dict,
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test that cancel failures across all platforms do not prevent status changes."""
    platforms = multi_platform_setup["platforms"]

    def _raise(*args, **kwargs):
        raise Exception("SSH connection lost")

    for platform in platforms.values():
        monkeypatch.setattr(platform, "cancel_jobs", _raise)

    jobs = [
        _make_job(f"job_{name}", str(i), Status.RUNNING, platform)
        for i, (name, platform) in enumerate(platforms.items())
    ]

    changes = change_status(
        final="FAILED",
        final_status=Status.FAILED,
        final_list=jobs,
        save=True,
        definitive_platforms=list(platforms.keys()),
    )

    assert len(changes) == len(platforms)
    for job in jobs:
        assert job.status == Status.FAILED
        assert job.name in changes


@pytest.mark.parametrize(
    "stat_status, scheduler_status, finished_time, io_safe_wait, now, expected_status, expected_finished_time, expect_warning",
    [
        (Status.COMPLETED, Status.RUNNING, 100.0, 5, 200.0, Status.COMPLETED, None, False),
        (Status.FAILED, Status.RUNNING, 100.0, 5, 200.0, Status.FAILED, None, False),
        (Status.RUNNING, Status.COMPLETED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.RUNNING, Status.COMPLETED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.RUNNING, Status.COMPLETED, 100.0, 5, 200.0, Status.COMPLETED, None, True),
        (Status.RUNNING, Status.FAILED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.RUNNING, Status.FAILED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.RUNNING, Status.FAILED, 100.0, 5, 200.0, Status.FAILED, None, True),
        (Status.RUNNING, Status.RUNNING, 999.0, 5, 200.0, Status.RUNNING, None, False),
        (Status.RUNNING, Status.QUEUING, 999.0, 5, 200.0, Status.RUNNING, None, False),
        (Status.UNKNOWN, Status.COMPLETED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.UNKNOWN, Status.COMPLETED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.UNKNOWN, Status.COMPLETED, 100.0, 5, 200.0, Status.COMPLETED, None, True),
        (Status.UNKNOWN, Status.FAILED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.UNKNOWN, Status.FAILED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.UNKNOWN, Status.FAILED, 100.0, 5, 200.0, Status.FAILED, None, True),
        (Status.UNKNOWN, Status.RUNNING, 999.0, 5, 200.0, Status.RUNNING, None, False),
        (Status.QUEUING, Status.COMPLETED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.QUEUING, Status.COMPLETED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.QUEUING, Status.COMPLETED, 100.0, 5, 200.0, Status.COMPLETED, None, True),
        (Status.QUEUING, Status.FAILED, None, 5, 100.0, Status.RUNNING, 100.0, False),
        (Status.QUEUING, Status.FAILED, 100.0, 5, 102.0, Status.RUNNING, 100.0, False),
        (Status.QUEUING, Status.FAILED, 100.0, 5, 200.0, Status.FAILED, None, True),
        (Status.QUEUING, Status.RUNNING, 999.0, 5, 200.0, Status.RUNNING, None, False),
    ],
    ids=[
        "stat_COMPLETED_expect_COMPLETED",
        "stat_FAILED_expect_FAILED",
        "stuck_RUNNING_sched_COMPLETED_timer_expect_RUNNING",
        "stuck_RUNNING_sched_COMPLETED_wait_expect_RUNNING",
        "stuck_RUNNING_sched_COMPLETED_fallback_expect_COMPLETED",
        "stuck_RUNNING_sched_FAILED_timer_expect_RUNNING",
        "stuck_RUNNING_sched_FAILED_wait_expect_RUNNING",
        "stuck_RUNNING_sched_FAILED_fallback_expect_FAILED",
        "stat_RUNNING_sched_RUNNING_expect_RUNNING",
        "stat_RUNNING_sched_QUEUING_expect_RUNNING",
        "no_STAT_sched_COMPLETED_timer_expect_RUNNING",
        "no_STAT_sched_COMPLETED_wait_expect_RUNNING",
        "no_STAT_sched_COMPLETED_fallback_expect_COMPLETED",
        "no_STAT_sched_FAILED_timer_expect_RUNNING",
        "no_STAT_sched_FAILED_wait_expect_RUNNING",
        "no_STAT_sched_FAILED_fallback_expect_FAILED",
        "no_STAT_sched_RUNNING_expect_RUNNING",
        "stat_QUEUING_sched_COMPLETED_timer_expect_RUNNING",
        "stat_QUEUING_sched_COMPLETED_wait_expect_RUNNING",
        "stat_QUEUING_sched_COMPLETED_fallback_expect_COMPLETED",
        "stat_QUEUING_sched_FAILED_timer_expect_RUNNING",
        "stat_QUEUING_sched_FAILED_wait_expect_RUNNING",
        "stat_QUEUING_sched_FAILED_fallback_expect_FAILED",
        "stat_QUEUING_sched_RUNNING_expect_RUNNING",
    ],
)
def test_resolve_stat_status(
    stat_status, scheduler_status, finished_time, io_safe_wait, now,
    expected_status, expected_finished_time, expect_warning, mocker,
):
    mock_log = mocker.patch("autosubmit.platforms.paramiko_platform.Log")
    result_status, result_finished_time = ParamikoPlatform._resolve_stat_status(
        "test_job", stat_status, scheduler_status, finished_time, io_safe_wait, now,
    )
    assert result_status == expected_status
    assert result_finished_time == expected_finished_time
    if expect_warning:
        mock_log.warning.assert_called_once()
    else:
        mock_log.warning.assert_not_called()


@pytest.mark.parametrize(
    "configured_timeout",
    [None, 300],
    ids=["default-180", "configured-300"],
)
def test_connect_sets_clear_to_send_timeout(paramiko_platform, mocker, configured_timeout):
    """connect() sets the transport clear_to_send_timeout from the platform config."""
    platform = paramiko_platform
    platform.host = "host"
    platform.user = "user"
    platform.two_factor_auth = False
    platform.config = {
        "LOCAL_ROOT_DIR": platform.config["LOCAL_ROOT_DIR"],
        "LOCAL_TMP_DIR": "tmp",
    }
    if configured_timeout is not None:
        platform.config["PLATFORMS"] = {"LOCAL": {"CLEAR_TO_SEND_TIMEOUT": configured_timeout}}

    ssh_client = mocker.MagicMock()
    transport = mocker.MagicMock()
    ssh_client.get_transport.return_value = transport
    ssh_config = mocker.MagicMock()
    ssh_config.lookup.return_value = {"hostname": "host"}
    mocker.patch("autosubmit.platforms.paramiko_platform._get_user_config_file", return_value=None)
    mocker.patch("autosubmit.platforms.paramiko_platform._load_ssh_config", return_value=ssh_config)
    mocker.patch("autosubmit.platforms.paramiko_platform._create_ssh_client", return_value=ssh_client)
    mocker.patch.object(platform, "_init_local_x11_display")
    mocker.patch.object(platform, "agent_auth", return_value=True)
    mocker.patch.object(paramiko.SFTPClient, "from_transport", return_value=mocker.MagicMock())
    mocker.patch.object(platform, "spawn_log_retrieval_process")

    platform.connect(None)

    expected = float(configured_timeout) if configured_timeout is not None else 180.0
    assert transport.banner_timeout == 60
    assert transport.clear_to_send_timeout == expected
    assert platform.connected is True


@pytest.mark.parametrize(
    "configured_keepalive, expected",
    [(None, _DEFAULT_SSH_KEEPALIVE), (0, 0), (120, 120)],
    ids=["default", "disabled", "configured"],
)
def test_connect_sets_ssh_keepalive(paramiko_platform, mocker, configured_keepalive, expected):
    """connect() sets the transport keepalive from the platform config, and 0 disables it."""
    platform = paramiko_platform
    platform.host = "host"
    platform.user = "user"
    platform.two_factor_auth = False
    platform.config = {
        "LOCAL_ROOT_DIR": platform.config["LOCAL_ROOT_DIR"],
        "LOCAL_TMP_DIR": "tmp",
    }
    if configured_keepalive is not None:
        platform.config["PLATFORMS"] = {"LOCAL": {"SSH_KEEPALIVE": configured_keepalive}}

    ssh_client = mocker.MagicMock()
    transport = mocker.MagicMock()
    ssh_client.get_transport.return_value = transport
    ssh_config = mocker.MagicMock()
    ssh_config.lookup.return_value = {"hostname": "host"}
    mocker.patch("autosubmit.platforms.paramiko_platform._get_user_config_file", return_value=None)
    mocker.patch("autosubmit.platforms.paramiko_platform._load_ssh_config", return_value=ssh_config)
    mocker.patch("autosubmit.platforms.paramiko_platform._create_ssh_client", return_value=ssh_client)
    mocker.patch.object(platform, "_init_local_x11_display")
    mocker.patch.object(platform, "agent_auth", return_value=True)
    mocker.patch.object(paramiko.SFTPClient, "from_transport", return_value=mocker.MagicMock())
    mocker.patch.object(platform, "spawn_log_retrieval_process")

    platform.connect(None)

    transport.set_keepalive.assert_called_once_with(expected)


@pytest.mark.parametrize(
    "error, transport_active, expect_reconnect",
    [
        (EOFError("connection closed by peer"), True, True),
        (OSError("connection refused"), True, False),
    ],
    ids=["dead-transport-reconnects", "active-transport-keeps"],
)
def test_exec_command_reconnects_on_transport_error(paramiko_platform, mocker, error, transport_active,
                                                    expect_reconnect):
    """exec_command rebuilds the connection when the transport is stuck or dead."""
    platform = paramiko_platform
    platform.connected = True
    transport = mocker.MagicMock()
    transport.active = transport_active
    transport.is_active.return_value = transport_active
    platform.transport = transport
    transport.open_session.side_effect = error
    mocked_restore = mocker.patch.object(platform, "restore_connection", return_value=None)

    result = platform.exec_command("dummy_command", retries=1)

    assert result == (False, False, False)
    assert mocked_restore.call_count == (1 if expect_reconnect else 0)
    assert platform.connected is (not expect_reconnect)


@pytest.mark.parametrize(
    "error, expected_code",
    [
        (paramiko.SSHException("key negotiation"), 6005),
        (EOFError("connection lost"), 6005),
        (ConnectionError("connection lost"), 6005),
        (TimeoutError("timed out"), 6005),
        (OSError("garbage"), 6016),
    ],
    ids=[
        "ssh-exception-6005",
        "eof-error-6005",
        "connection-error-6005",
        "timeout-error-6005",
        "os-error-6016",
    ],
)
def test_send_command_maps_transport_errors(paramiko_platform, mocker, error, expected_code):
    """send_command maps transport errors to AutosubmitError and counts the failure."""
    platform = paramiko_platform
    # Disable the threshold so the mapping and counting are checked in isolation.
    platform.config["PLATFORMS"] = {"LOCAL": {"MAX_TRANSPORT_RETRIALS": 0}}
    mocker.patch.object(platform, "exec_command", side_effect=error)

    with pytest.raises(AutosubmitError) as exc_info:
        platform.send_command("dummy_command")

    assert exc_info.value.code == expected_code
    assert platform._consecutive_transport_failures == 1


@pytest.mark.parametrize(
    "error, connected, transport_present, transport_active, expected",
    [
        (paramiko.SSHException("boom"), True, True, True, True),
        (EOFError("boom"), True, True, True, True),
        (OSError("boom"), True, True, True, False),
        (OSError("boom"), False, True, True, True),
        (OSError("boom"), True, False, None, True),
        (OSError("boom"), True, True, False, True),
    ],
    ids=[
        "ssh-exception",
        "eof-error",
        "os-error-active-stays",
        "os-error-disconnected",
        "os-error-no-transport",
        "os-error-inactive",
    ],
)
def test_transport_stuck(paramiko_platform, mocker, error, connected, transport_present, transport_active, expected):
    """A dead or stuck transport is always rebuilt, transient I/O errors depend on the state."""
    platform = paramiko_platform
    platform.connected = connected
    if transport_present:
        transport = mocker.MagicMock()
        transport.is_active.return_value = transport_active
        platform.transport = transport
    else:
        platform.transport = None

    assert platform._transport_stuck(error) is expected


@pytest.mark.parametrize(
    "transport_present, active, send_ignore_error, expected",
    [
        (False, None, None, False),
        (True, False, None, False),
        (True, True, None, True),
        (True, True, OSError("dead transport"), False),
    ],
    ids=["no-transport", "inactive", "alive", "probe-fails"],
)
def test_is_connection_alive(paramiko_platform, mocker, transport_present, active, send_ignore_error, expected):
    """The liveness probe reports a dead transport instead of trusting ``connected``."""
    platform = paramiko_platform
    if transport_present:
        transport = mocker.MagicMock()
        transport.is_active.return_value = active
        transport.send_ignore.side_effect = send_ignore_error
        platform.transport = transport
    else:
        platform.transport = None

    assert platform._is_connection_alive() is expected


@pytest.mark.parametrize(
    "max_retrials, calls, expect_critical, expected_count",
    [
        (3, 2, False, 2),
        (3, 3, True, 3),
        (0, 5, False, 5),
        (None, _DEFAULT_MAX_TRANSPORT_RETRIALS, True, _DEFAULT_MAX_TRANSPORT_RETRIALS),
    ],
    ids=["below-threshold", "reaches-threshold", "disabled", "default-threshold"],
)
def test_record_transport_failure(paramiko_platform, max_retrials, calls, expect_critical, expected_count):
    """Consecutive transport failures abort the run once the configured threshold is reached."""
    platform = paramiko_platform
    platform.config["PLATFORMS"] = {"LOCAL": {}}
    if max_retrials is not None:
        platform.config["PLATFORMS"]["LOCAL"]["MAX_TRANSPORT_RETRIALS"] = max_retrials
    platform._consecutive_transport_failures = 0

    if expect_critical:
        with pytest.raises(AutosubmitCritical) as exc_info:
            for _ in range(calls):
                platform._record_transport_failure()
        assert exc_info.value.code == 6005
    else:
        for _ in range(calls):
            platform._record_transport_failure()

    assert platform._consecutive_transport_failures == expected_count


def test_reset_transport_failures(paramiko_platform):
    """A successful command resets the consecutive transport failure counter."""
    platform = paramiko_platform
    platform._consecutive_transport_failures = 5

    platform._reset_transport_failures()

    assert platform._consecutive_transport_failures == 0


_MULTIHOST_SSH_CONFIG = """
Host lumi-cluster1
    HostName 10.0.0.1
    Port 2201

Host lumi-cluster2
    HostName 10.0.0.2
    Port 2202
"""


def _prepare_multihost_connect(platform, mocker, host):
    """Mock everything ``connect`` needs except the SSH config, which is parsed for real."""
    platform.host = host
    platform.user = "user"
    platform.two_factor_auth = False
    ssh_client = mocker.MagicMock()
    mocker.patch("autosubmit.platforms.paramiko_platform._get_user_config_file", return_value=None)
    mocker.patch(
        "autosubmit.platforms.paramiko_platform._load_ssh_config",
        return_value=paramiko.SSHConfig.from_text(_MULTIHOST_SSH_CONFIG),
    )
    mocker.patch("autosubmit.platforms.paramiko_platform._create_ssh_client", return_value=ssh_client)
    mocker.patch.object(platform, "_init_local_x11_display")
    mocker.patch.object(platform, "agent_auth", return_value=False)
    mocker.patch.object(paramiko.SFTPClient, "from_transport", return_value=mocker.MagicMock())
    mocker.patch.object(platform, "spawn_log_retrieval_process")
    return ssh_client


@pytest.mark.parametrize(
    "host, connect_kwargs, expected_hostname, expected_port",
    [
        ("lumi-cluster1,lumi-cluster2", {}, "10.0.0.1", 2201),
        ("lumi-cluster1,lumi-cluster2", {"reconnect": True}, "10.0.0.2", 2202),
        ("lumi-cluster1, lumi-cluster2", {"host_index": 1}, "10.0.0.2", 2202),
        ("lumi-cluster1,lumi-cluster2", {"host_index": 2}, "10.0.0.1", 2201),
        ("lumi-cluster2", {}, "10.0.0.2", 2202),
        ("10.0.0.9,lumi-cluster2", {}, "10.0.0.9", 22),
    ],
    ids=["first", "reconnect-second", "index-with-space", "index-wraps", "single-alias", "ip-not-in-config"],
)
def test_connect_resolves_each_host_against_ssh_config(
        paramiko_platform, mocker, host, connect_kwargs, expected_hostname, expected_port
):
    """Every entry of a comma-separated HOST matches its own ``Host`` block (#3392)."""
    ssh_client = _prepare_multihost_connect(paramiko_platform, mocker, host)

    paramiko_platform.connect(None, **connect_kwargs)

    assert paramiko_platform.connected is True
    args, _ = ssh_client.connect.call_args
    assert args[:2] == (expected_hostname, expected_port)


def test_restore_connection_tries_hosts_in_order(paramiko_platform, mocker):
    """Every host is tried once, in order, before giving up (#3392)."""
    paramiko_platform.host = "h1,h2,h3"
    mocker.patch.object(paramiko_platform, "reset")
    connect = mocker.patch.object(paramiko_platform, "connect", side_effect=paramiko.SSHException("boom"))

    with pytest.raises(AutosubmitError) as cm:
        paramiko_platform.restore_connection(None)

    assert [c.kwargs["host_index"] for c in connect.call_args_list] == [0, 1, 2]
    assert "boom" in cm.value.trace


def test_restore_connection_retries_first_host_after_second_fails(paramiko_platform, mocker):
    """With two hosts, the first is retried after the second fails, instead of never again."""
    paramiko_platform.host = "h1,h2"
    mocker.patch.object(paramiko_platform, "reset")
    seen = []

    def fake_connect(_as_conf, reconnect=False, log_recovery_process=False, host_index=None):
        seen.append(host_index)
        if len(seen) < 2:
            raise paramiko.SSHException("down")
        paramiko_platform.connected = True

    paramiko_platform.connected = False
    mocker.patch.object(paramiko_platform, "connect", side_effect=fake_connect)

    paramiko_platform.restore_connection(None)

    assert seen == [0, 1]
    assert paramiko_platform.connected is True


def test_restore_connection_single_host_is_tried_twice(paramiko_platform, mocker):
    paramiko_platform.host = "h1"
    mocker.patch.object(paramiko_platform, "reset")
    connect = mocker.patch.object(paramiko_platform, "connect", side_effect=paramiko.SSHException("down"))

    with pytest.raises(AutosubmitError):
        paramiko_platform.restore_connection(None)

    assert [c.kwargs["host_index"] for c in connect.call_args_list] == [0, 1]
