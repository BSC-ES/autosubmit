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

import shutil
from pathlib import Path
from re import escape

import pytest

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.scripts._traceability import log_command_context


def test_startup_from_deleted_working_directory_does_not_crash(tmp_path, monkeypatch):
    # Running a command from a directory that has been deleted (for example
    # after a ``refresh`` removed ``proj`` while the user was inside it) must not
    # crash the command startup. Both the traceability log (``os.getcwd()``) and
    # the configuration read (``Path.cwd()``) run before any command-specific
    # work and must tolerate the missing directory. GH #3332.
    monkeypatch.delenv("AUTOSUBMIT_CONFIGURATION", raising=False)
    monkeypatch.chdir(tmp_path)
    shutil.rmtree(tmp_path)  # the working directory no longer exists

    log_command_context(argv=["autosubmit", "readme"])  # must not raise
    BasicConfig.read()  # must not raise


def test_props():
    """Return configuration attributes without methods."""
    config = BasicConfig()

    result = config.props()

    assert "DB_DIR" in result
    assert "EXPERIMENT_LOCK_TIMEOUT" in result
    assert "props" not in result
    assert "read" not in result


def test_read_file_config(tmp_path, monkeypatch):
    config_content = f"""
    [database]
    path = {tmp_path}
    backend = True
    connection_url = 127.0.0.1
    filename = test.db
    [local]
    path = {tmp_path}
    [conf]
    platforms = local
    custom_platforms = test_platform
    jobs = 0
    [mail]
    smtp_server = 127.0.0.1
    mail_from = test@bsc.es
    [hosts]
    authorized = [[[1, 3]], 4]
    forbidden = [[1, 3], 4]
    [structures]
    path = {tmp_path}
    [globallogs]
    path = {tmp_path}
    [defaultstats]
    path = {tmp_path}
    [historicdb]
    path = {tmp_path}
    [historiclog]
    path = {tmp_path}
    [autosubmitapi]
    path = {tmp_path}
    [config]
    log_recovery_timeout = 45
    """
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(config_content)
    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))
    BasicConfig.read()
    assert BasicConfig.ALLOWED_HOSTS == {"": ["3]]", ""], "1": ["3]]", ""]}
    assert BasicConfig.AS_TIMES_DB == "as_times.db"
    assert BasicConfig.AUTOSUBMIT_API_URL.startswith("http://192.168.11.91:8081")
    assert BasicConfig.CONFIG_FILE_FOUND
    assert BasicConfig.CUSTOM_PLATFORMS_PATH == "test_platform"
    assert BasicConfig.DATABASE_BACKEND == "True"
    assert BasicConfig.DATABASE_CONN_URL == "127.0.0.1"
    assert BasicConfig.DB_DIR == f"{tmp_path}"
    assert BasicConfig.DB_FILE == "test.db"
    assert BasicConfig.DB_PATH == f"{tmp_path}/test.db"
    assert BasicConfig.DEFAULT_JOBS_CONF == "0"
    assert BasicConfig.DEFAULT_OUTPUT_DIR == f"{tmp_path}"
    assert BasicConfig.DEFAULT_PLATFORMS_CONF == "local"
    assert BasicConfig.DENIED_HOSTS == {"": ["3]", ""], "1": ["3]", ""]}
    assert BasicConfig.GLOBAL_LOG_DIR == f"{tmp_path}"
    assert BasicConfig.HISTORICAL_LOG_DIR == f"{tmp_path}"
    assert BasicConfig.JOBDATA_DIR == f"{tmp_path}"
    assert BasicConfig.LOCAL_ASLOG_DIR == "ASLOGS"
    assert BasicConfig.LOCAL_PROJ_DIR == "proj"
    assert BasicConfig.LOCAL_ROOT_DIR == f"{tmp_path}"
    assert BasicConfig.LOCAL_TMP_DIR == "tmp"
    assert BasicConfig.LOG_RECOVERY_TIMEOUT == 45
    assert BasicConfig.MAIL_FROM == "test@bsc.es"
    assert BasicConfig.SMTP_SERVER == "127.0.0.1"
    assert BasicConfig.STRUCTURES_DIR == f"{tmp_path}"


def test_read_file_config_missing_file(tmp_path, monkeypatch):
    """Do nothing when the configuration file does not exist."""
    config_file = tmp_path / "missing_autosubmitrc"
    monkeypatch.setattr(BasicConfig, "CONFIG_FILE_FOUND", False)
    # noinspection PyUnresolvedReferences
    BasicConfig._BasicConfig__read_file_config(config_file)
    assert BasicConfig.CONFIG_FILE_FOUND is False


@pytest.mark.parametrize(
    "existing_paths, expected_calls",
    [
        (
            {"cwd"},
            ["cwd"],
        ),
        (
            {"home"},
            ["home"],
        ),
        (
            {"legacy"},
            ["legacy"],
        ),
        (
            {"legacy", "etc"},
            ["legacy", "etc"],
        ),
        (
            {"etc"},
            ["etc"],
        ),
        (
            {"cwd", "home", "legacy", "etc"},
            ["cwd"],
        ),
    ],
)
def test_read_configuration_search_order(
    monkeypatch, tmp_path, existing_paths, expected_calls
):
    """Load configuration files according to the configured search priority."""

    cwd = tmp_path / "cwd"
    home = tmp_path / "home"

    paths = {
        "cwd": cwd / ".autosubmitrc",
        "home": home / ".autosubmitrc",
        "legacy": Path("/etc/.autosubmitrc"),
        "etc": Path("/etc/autosubmitrc"),
    }

    monkeypatch.delenv("AUTOSUBMIT_CONFIGURATION", raising=False)

    monkeypatch.setattr(Path, "cwd", lambda: cwd)
    monkeypatch.setattr(Path, "home", lambda: home)

    monkeypatch.setattr(
        Path,
        "exists",
        lambda self: any(self == paths[name] for name in existing_paths),
    )

    calls = []

    def mock_read_file_config(path):
        calls.append(next(name for name, value in paths.items() if value == path))

    # noinspection PyUnresolvedReferences
    monkeypatch.setattr(
        BasicConfig,
        "_BasicConfig__read_file_config",
        mock_read_file_config,
    )

    BasicConfig.read()

    assert calls == expected_calls


@pytest.mark.parametrize(
    "option, expected",
    [
        (
            "authorized",
            {
                "run": ["host1", "host2"],
                "check": ["host1", "host2"],
                "cancel": ["host3"],
                "other": ["host4", "host5"],
                "inspect": ["host6"],
            },
        ),
        (
            "forbidden",
            {
                "run": ["host1", "host2"],
                "check": ["host1", "host2"],
                "cancel": ["host3"],
                "other": ["host4", "host5"],
                "inspect": ["host6"],
            },
        ),
    ],
)
def test_read_host_restrictions(tmp_path, monkeypatch, option, expected):
    """Parse host restrictions with single and multiple commands and hosts."""
    config_file = tmp_path / "autosubmitrc"

    config_file.write_text(
        f"""
        [hosts]
        {option} = [run,check host1,host2] [cancel host3] [other host4,host5] [inspect host6]
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    BasicConfig.read()

    result = (
        BasicConfig.ALLOWED_HOSTS
        if option == "authorized"
        else BasicConfig.DENIED_HOSTS
    )

    assert result == expected


@pytest.mark.parametrize(
    "option, restriction, expected",
    [
        (
            "authorized",
            "[run,check host1]",
            {
                "run": ["host1"],
                "check": ["host1"],
            },
        ),
        (
            "authorized",
            "[run host1,host2]",
            {
                "run": ["host1", "host2"],
            },
        ),
        (
            "forbidden",
            "[run,check host1]",
            {
                "run": ["host1"],
                "check": ["host1"],
            },
        ),
        (
            "forbidden",
            "[run host1,host2]",
            {
                "run": ["host1", "host2"],
            },
        ),
    ],
)
def test_read_host_restrictions_combinations(
    tmp_path, monkeypatch, option, restriction, expected
):
    """Cover all combinations of commands and hosts."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        f"""
        [hosts]
        {option} = {restriction}
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))
    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_TIMEOUT", 10.0)
    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_RETRY_INTERVAL", 0.5)

    BasicConfig.read()

    result = (
        BasicConfig.ALLOWED_HOSTS
        if option == "authorized"
        else BasicConfig.DENIED_HOSTS
    )

    assert result == expected


def test_read_autosubmit_api_url(tmp_path, monkeypatch):
    """Read the Autosubmit API URL from the configuration."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        """
        [autosubmitapi]
        url = http://localhost:8081
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))
    BasicConfig.read()

    assert BasicConfig.AUTOSUBMIT_API_URL == "http://localhost:8081"


@pytest.mark.parametrize(
    "expid",
    ["", "123", "123/", 1234],
    ids=["empty", "less than 4 characters", "contains folder separator", "not string"],
)
def test_invalid_expid_path(expid):
    """Test that ``BasicConfig.expid_dir`` raises a TypeError for invalid expids."""
    with pytest.raises(TypeError):
        BasicConfig.expid_dir(expid)


@pytest.mark.parametrize(
    "expid",
    ["a000", "t000", "o000", "zzzz", "aa000", "012345789"],
    ids=[
        "normal",
        "test",
        "operational",
        "you-have-a-lot-of-experiments",
        "wow-get-a-new-server",
        "seriously?",
    ],
)
def test_valid_expid_path(expid):
    """Test that ``BasicConfig.expid_dir`` returns the correct path for valid expids."""
    assert BasicConfig.expid_dir(expid) == Path(BasicConfig.LOCAL_ROOT_DIR, expid)


functions_expid = [
    BasicConfig.expid_dir,
    BasicConfig.expid_tmp_dir,
    BasicConfig.expid_log_dir,
    BasicConfig.expid_aslog_dir,
]
root_dirs = [
    lambda root_path, exp_id: Path(root_path, exp_id),
    lambda root_path, exp_id: Path(root_path, exp_id, "tmp"),
    lambda root_path, exp_id: Path(root_path, exp_id, "tmp", f"LOG_{exp_id}"),
    lambda root_path, exp_id: Path(root_path, exp_id, "tmp", "ASLOGS"),
]


@pytest.mark.parametrize("foo, dir_func", zip(functions_expid, root_dirs))
def test_expid_dir_structure(foo, dir_func, autosubmit_config):
    as_conf = autosubmit_config(expid="a000", experiment_data={})
    expected_path = dir_func(BasicConfig.LOCAL_ROOT_DIR, as_conf.expid)
    result = foo(as_conf.expid)
    assert result == expected_path


@pytest.mark.parametrize(
    "value,expected",
    [
        pytest.param("true", True, id="enabled"),
        pytest.param("false", False, id="disabled"),
    ],
)
def test_read_database_backup_option(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str, expected: bool
) -> None:
    """The ``[database] backup`` option is read from ``autosubmitrc`` as a boolean."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(f"[database]\nbackup = {value}\n")
    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))
    monkeypatch.setattr(BasicConfig, "DATABASE_BACKUP", not expected)

    BasicConfig.read()

    assert BasicConfig.DATABASE_BACKUP is expected


def test_expid_lock_file():
    """Return the expected experiment lock file path."""
    expid = "a123"

    expected = BasicConfig.expid_tmp_dir(expid) / "autosubmit.lock"

    assert BasicConfig.expid_lock_file(expid) == expected


def test_read_experiment_lock_configuration(tmp_path, monkeypatch):
    """Read experiment lock timeout and retry interval from autosubmitrc."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        """
        [experiment_lock]
        timeout = 5.0
        retry_interval = 0.5
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    BasicConfig.read()

    assert BasicConfig.EXPERIMENT_LOCK_TIMEOUT == 5.0
    assert BasicConfig.EXPERIMENT_LOCK_RETRY_INTERVAL == 0.5


@pytest.mark.parametrize(
    "option,value",
    [
        ("timeout", "invalid"),
        ("retry_interval", "invalid"),
    ],
)
def test_read_experiment_lock_configuration_invalid_float(
    tmp_path, monkeypatch, option, value
):
    """Raise ValueError when an experiment lock option is not a float."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        f"""
        [experiment_lock]
        {option} = {value}
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    with pytest.raises(ValueError):
        BasicConfig.read()


@pytest.mark.parametrize(
    "option,value",
    [
        ("timeout", "-1"),
        ("retry_interval", "0"),
        ("retry_interval", "-0.5"),
    ],
)
def test_read_experiment_lock_configuration_invalid_values(
    tmp_path, monkeypatch, option, value
):
    """Reject invalid experiment lock configuration values."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        f"""
        [experiment_lock]
        {option} = {value}
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    with pytest.raises(ValueError):
        BasicConfig.read()


def test_read_experiment_lock_retry_interval_greater_than_timeout(
    tmp_path, monkeypatch
):
    """Reject a retry interval greater than the lock timeout."""

    # Preserve and restore the original class attributes.
    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_TIMEOUT", 300.0)
    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_RETRY_INTERVAL", 0.5)

    config_file = tmp_path / "autosubmitrc"
    config_file.write_text(
        """
        [experiment_lock]
        timeout = 1.0
        retry_interval = 2.0
        """
    )

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    with pytest.raises(
        ValueError,
        match=escape(
            "[experiment_lock][retry_interval] must not be greater than "
            "[experiment_lock][timeout]"
        ),
    ):
        BasicConfig.read()


def test_read_experiment_lock_configuration_defaults(tmp_path, monkeypatch):
    """Keep default lock settings when options are not configured."""
    config_file = tmp_path / "autosubmitrc"
    config_file.write_text("[database]\nbackup = true\n")

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(config_file))

    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_TIMEOUT", 10.0)
    monkeypatch.setattr(BasicConfig, "EXPERIMENT_LOCK_RETRY_INTERVAL", 0.5)

    BasicConfig.read()

    assert BasicConfig.EXPERIMENT_LOCK_TIMEOUT == 10.0
    assert BasicConfig.EXPERIMENT_LOCK_RETRY_INTERVAL == 0.5
