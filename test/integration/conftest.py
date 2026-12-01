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

"""Fixtures for integration tests."""

import configparser
import fcntl
import io
import multiprocessing
import os
from collections.abc import Callable, Generator
from contextlib import suppress
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from time import time_ns
from typing import TYPE_CHECKING, Any, Protocol, cast

import pytest
from ruamel.yaml import YAML
from sqlalchemy import create_engine, text
from testcontainers.community.postgres import PostgresContainer  # type: ignore
from testcontainers.core.container import DockerContainer  # type: ignore

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.config.registry import clear_registry, load_config
from autosubmit.experiment.manage import create as create_fn
from autosubmit.experiment.manage import expid_fn
from autosubmit.experiment.utils import next_experiment_id
from autosubmit.install import configure, install
from autosubmit.log.log import AutosubmitCritical, Log
from autosubmit.platforms.paramiko_platform import ParamikoPlatform
from autosubmit.platforms.psplatform import PsPlatform
from autosubmit.platforms.slurmplatform import SlurmPlatform
from test.integration.test_utils.docker_utils import (
    get_git_container,
    get_mail_container,
    get_slurm_container,
    get_ssh_container,
    get_svn_container,
    prepare_and_test_git_container,
    prepare_and_test_mail_container,
    prepare_and_test_slurm_container,
    prepare_and_test_ssh_container,
    prepare_and_test_svn_container,
)
from test.integration.test_utils.networking import get_free_port
from test.integration.test_utils.postgres import setup_pg_db

if TYPE_CHECKING:
    # noinspection PyProtectedMember
    from _pytest.tmpdir import TempPathFactory
    from docker.models.containers import Container

    # noinspection PyProtectedMember
    from py._path.local import LocalPath  # type: ignore
    from pytest import FixtureRequest, MonkeyPatch
    from pytest_mock import MockerFixture

    from autosubmit.config.configcommon import AutosubmitConfig


_PG_USER = "postgres"
_PG_PASSWORD = "postgres"
_PG_DATABASE = "autosubmit_test"


@dataclass
class AutosubmitExperiment:
    """This holds information about an experiment created by Autosubmit."""

    expid: str
    as_conf: "AutosubmitConfig"
    exp_path: Path
    tmp_dir: Path
    aslogs_dir: Path
    status_dir: Path
    platform: ParamikoPlatform


class AutosubmitExperimentFixture(Protocol):
    """Type for ``autosubmit_exp`` fixture."""

    def __call__(
        self,
        expid: str | None = None,
        experiment_data: dict | None = None,
        wrapper: bool | None = False,
        create: bool | None = True,
        include_jobs: bool | None = False,
        *args: Any,
        **kwargs: Any,
    ) -> AutosubmitExperiment: ...


@pytest.fixture(autouse=True)
def clear_config_registry():
    clear_registry()
    yield
    clear_registry()


class GetNextExpid(Protocol):
    def __call__(self, experiment_type: str = "t") -> str: ...


@pytest.fixture(scope="session")
def get_next_expid(tmp_path_factory: "TempPathFactory") -> GetNextExpid:
    """Returns a factory to retrieve the next Autosubmit experiment ID.

    The returned experiment ID by the factory function is guaranteed to
    be unique throughout the whole test session, even with multiple
    pytest-xdist processes.
    """
    shared_tmp_dir = tmp_path_factory.getbasetemp().parent

    expid_files = {
        "t": shared_tmp_dir / "expid_current_test.txt",
        "o": shared_tmp_dir / "expid_current_oper.txt",
        "a": shared_tmp_dir / "expid_current.txt",
    }

    def _get_next_expid(experiment_type="t"):
        expid_file = expid_files[experiment_type]
        lock_file = expid_file.with_suffix(".lock")

        with lock_file.open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                current_expid = (
                    expid_file.read_text()
                    if expid_file.exists()
                    else f"{experiment_type}000"
                )

                next_expid = next_experiment_id(current_id=current_expid)
                expid_file.write_text(next_expid)

                return next_expid
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    return _get_next_expid


@pytest.fixture
def autosubmit_exp(
    request: "FixtureRequest",
    tmp_path: "LocalPath",
    mocker: "MockerFixture",
    get_next_expid: Callable[[], str],
) -> AutosubmitExperimentFixture:
    """Create an instance of ``Autosubmit`` with an experiment.

    If an ``expid`` is provided, it will create an experiment with that ID.
    Otherwise, it will simply get the next available ID.

    It sets the ``AUTOSUBMIT_CONFIGURATION`` environment variable, pointing
    to a newly created file in a temporary directory.

    A complete experiment is created, with the default configuration files,
    unless ``experiment_data`` is provided. This is a Python dictionary that
    will be used to populate files such as `jobs_<EXPID>.yml` (the ``JOBS``
    YAML key will be written to that file).

    Returns a data class that contains the ``AutosubmitConfig``.

    TODO: Use minimal to avoid having to juggle with the configuration files.
    """

    def _create_autosubmit_exp(
        expid: str | None = None,
        experiment_data: dict | None = None,
        wrapper: bool | None = False,
        create: bool | None = True,
        include_jobs: bool | None = False,
        *_,
        **kwargs,
    ) -> AutosubmitExperiment:
        if experiment_data is None:
            experiment_data = {}

        is_postgres = (
            hasattr(BasicConfig, "DATABASE_BACKEND")
            and BasicConfig.DATABASE_BACKEND == "postgres"
        )
        configure(
            advanced=False,
            database_path=BasicConfig.DB_DIR if not is_postgres else "",  # type: ignore
            database_filename=BasicConfig.DB_FILE if not is_postgres else "",  # type: ignore
            local_root_path=tmp_path,
            platforms_conf_path=None,  # type: ignore
            jobs_conf_path=None,  # type: ignore
            smtp_hostname=None,  # type: ignore
            mail_from=None,  # type: ignore
            machine=False,
            local=False,
            database_backend="postgres" if is_postgres else "sqlite",
            database_conn_url=BasicConfig.DATABASE_CONN_URL if is_postgres else "",
        )
        if not Path(BasicConfig.DB_PATH).exists() and not is_postgres:
            install()

        if not expid:
            expid = get_next_expid()

        mocker.patch(
            "autosubmit.experiment.manage.db_common.last_name_used", return_value=expid
        )
        operational = expid.startswith("o")
        evaluation = expid.startswith("e")
        testcase = expid.startswith("t")

        # Never reuse an experiment or reconfigure in tests for true test isolation.
        # - https://learn.microsoft.com/en-us/dotnet/core/testing/unit-testing-best-
        #   practices#characteristics-of-good-unit-tests
        # - https://wiki.c2.com/?UnitTestIsolation
        # - https://www.thoughtworks.com/en-es/insights/blog/testing/ephemeral-testing-environments-kill-darlings
        if Path(tmp_path / expid).exists():
            pytest.xfail(
                f"The test is trying to use {expid} as expid but its directory exists: {str(tmp_path)}!"
            )

        # setdefault will set the default if the user did not specify it.
        # This way, we can control via kwargs the arguments to expid. In the past, this fixture
        # used kwargs to add more things to ``as_conf``, but over the time we stopped using it.
        kwargs.setdefault("description", "Pytest experiment (delete me)")
        kwargs.setdefault("hpc", "local")
        kwargs.setdefault("copy_id", "")
        kwargs.setdefault("dummy", True)
        kwargs.setdefault("minimal_configuration", False)
        kwargs.setdefault("git_repo", "")
        kwargs.setdefault("git_branch", "")
        kwargs.setdefault("git_as_conf", "")
        kwargs.setdefault("operational", operational)
        kwargs.setdefault("testcase", testcase)
        kwargs.setdefault("evaluation", evaluation)
        kwargs.setdefault("use_local_minimal", False)

        expid = expid_fn(**kwargs)
        exp_path = Path(BasicConfig.LOCAL_ROOT_DIR) / expid

        conf_dir = exp_path / "conf"
        global_logs = Path(BasicConfig.GLOBAL_LOG_DIR)
        global_logs.mkdir(parents=True, exist_ok=True)
        # TODO: Autosubmit.install issue https://github.com/BSC-ES/autosubmit/issues/1328
        Path(BasicConfig.STRUCTURES_DIR).mkdir(parents=True, exist_ok=True)
        exp_tmp_dir = exp_path / BasicConfig.LOCAL_TMP_DIR
        aslogs_dir = exp_tmp_dir / BasicConfig.LOCAL_ASLOG_DIR
        status_dir = exp_path / "status"
        job_data_dir = Path(BasicConfig.JOBDATA_DIR)
        job_data_dir.mkdir(parents=True, exist_ok=True)

        config = load_config(expid)
        # Here, the AutosubmitConfig has probably been already initialised by the
        # ``expid`` command issued earlier. This should not happen in normal operations
        # of Autosubmit, as the user will issue ``expid``, then ``create``, ``run ``...
        # Hence, this reload forcing everything to be reloaded is an exception for tests!
        config.reload(force_load=True, only_experiment_data=False)

        # Remove original files. So we can save a new file with all the memory modifications.
        for f in conf_dir.iterdir():
            if f.is_file():
                f.unlink()

        must_exists = ["DEFAULT", "JOBS", "PLATFORMS", "CONFIG"]
        # Default values for experiment data
        # TODO: This probably has a way to be initialized in config-parser?
        for must_exist in must_exists:
            if must_exist not in config.experiment_data:
                config.experiment_data[must_exist] = {}

        if not config.experiment_data.get("CONFIG", {}).get("AUTOSUBMIT_VERSION", ""):
            try:
                config.experiment_data["CONFIG"]["AUTOSUBMIT_VERSION"] = version(
                    "autosubmit"
                )
            except PackageNotFoundError:
                config.experiment_data["CONFIG"]["AUTOSUBMIT_VERSION"] = ""

        config.experiment_data["CONFIG"]["SAFETYSLEEPTIME"] = 3
        config.experiment_data["DEFAULT"]["EXPID"] = expid

        if not include_jobs:
            config.experiment_data["JOBS"] = {}

        # ensure that it is always the first file loaded by Autosubmit
        with open(conf_dir / "aaaaaabasic_structure.yml", "w") as fh:
            YAML().dump(config.experiment_data, fh)

        other_yaml = {k: v for k, v in experiment_data.items()}
        if other_yaml:
            with open(conf_dir / "additional_data.yml", "w") as fh:
                YAML().dump(other_yaml, fh)

        config.reload(force_load=True, only_experiment_data=False)

        platform_config = {
            "LOCAL_ROOT_DIR": BasicConfig.LOCAL_ROOT_DIR,
            "LOCAL_TMP_DIR": str(exp_tmp_dir),
            "LOCAL_ASLOG_DIR": str(aslogs_dir),
        }
        platform = SlurmPlatform(
            expid=expid, name="slurm_platform", config=platform_config
        )
        platform.job_status = {
            "COMPLETED": [],
            "RUNNING": [],
            "QUEUING": [],
            "FAILED": [],
        }
        submit_platform_script = aslogs_dir.joinpath("submit_local.sh")
        submit_platform_script.touch(exist_ok=True)

        if create:
            create_fn(
                expid, noplot=True, hide=False, force=True, check_wrappers=wrapper
            )
            config.set_last_as_command("create")
        else:
            config.set_last_as_command("expid")

        return AutosubmitExperiment(
            expid=expid,
            as_conf=config,
            exp_path=exp_path,
            tmp_dir=exp_tmp_dir,
            aslogs_dir=aslogs_dir,
            status_dir=status_dir,
            platform=platform,
        )

    return _create_autosubmit_exp


@pytest.fixture(scope="function")
def git_server(
    request, tmp_path
) -> Generator[tuple["DockerContainer", Path, str], Any, None]:
    # Start a container to serve it -- otherwise, we would have to use
    # `git -c protocol.file.allow=always submodule ...`, and we cannot
    # change how Autosubmit uses it in `autosubmit create` (due to bad
    # code design choices).
    base_path = tmp_path / "git_repos_base"
    git_repos_path = base_path / "git_repos"
    git_repos_path.mkdir(exist_ok=True, parents=True)

    container, http_port = get_git_container(git_repos_path)
    # http_port = int(container.ports['80/tcp'][0]['HostPort'])  # type: ignore

    repo_url = f"http://localhost:{http_port}/git"

    with container:
        prepare_and_test_git_container(container, http_port)
        yield container, git_repos_path, repo_url
        copy_content_from_containers(request, "git_server", "/opt/git-server")


@pytest.fixture(scope="function")
def svn_server(
    request, tmp_path
) -> Generator[tuple["DockerContainer", Path, str], Any, None]:
    # Start a container to serve it -- otherwise, we would have to use
    # `svn -c protocol.file.allow=always submodule ...`, and we cannot
    # change how Autosubmit uses it in `autosubmit create` (due to bad
    # code design choices).
    base_path = tmp_path / "svn_repos_base"
    svn_repos_path = base_path / "svn_repos"
    svn_repos_path.mkdir(exist_ok=True, parents=True)

    container, http_port = get_svn_container(svn_repos_path)
    # http_port = int(container.ports['80/tcp'][0]['HostPort'])  # type: ignore

    repo_url = f"http://localhost:{http_port}/svn"

    with container:
        prepare_and_test_svn_container(container, http_port)
        yield container, svn_repos_path, repo_url
        # copy_content_from_containers(request, 'svn_server', 'svn-project')


@pytest.fixture
def ps_platform() -> PsPlatform:
    platform = PsPlatform(expid="a000", name="ps", config={})
    return platform


@pytest.fixture(scope="function")
def ssh_server(
    request, tmp_path: "LocalPath", monkey_patch: "MonkeyPatch"
) -> Generator["Container", Any, None]:
    """Start a single Docker container serving SSH for integration tests."""
    container, ssh_port = get_ssh_container(mfa=False, x11=False)
    with container:
        prepare_and_test_ssh_container(
            container, ssh_port, Path(tmp_path, "ssh/"), monkey_patch
        )
        yield container.get_wrapped_container()
        copy_content_from_containers(request, "ssh_server", "app/")


@pytest.fixture(scope="function")
def ssh_x11_server(
    request, tmp_path: "LocalPath", monkey_patch: "MonkeyPatch"
) -> Generator["Container", Any, None]:
    """Get a running SSH server with X11 enabled (no MFA)."""
    container, ssh_port = get_ssh_container(mfa=False, x11=True)
    with container:
        prepare_and_test_ssh_container(
            container, ssh_port, Path(tmp_path, "ssh/"), monkey_patch
        )
        yield container.get_wrapped_container()
        copy_content_from_containers(request, "ssh_server", "app/")


@pytest.fixture(scope="function")
def ssh_x11_mfa_server(
    request, tmp_path: "LocalPath", monkey_patch: "MonkeyPatch"
) -> Generator["Container", Any, None]:
    """Get a running SSH server with X11 and MFA enabled."""
    container, ssh_port = get_ssh_container(mfa=True, x11=True)
    with container:
        prepare_and_test_ssh_container(
            container, ssh_port, Path(tmp_path, "ssh/"), monkey_patch
        )
        yield container.get_wrapped_container()
        copy_content_from_containers(request, "ssh_server", "app/")


@pytest.fixture(scope="function")
def slurm_server(
    request, tmp_path, mocker: "MockerFixture"
) -> Generator["Container", Any, None]:
    """Function-scoped fixture that creates a Slurm server container per test."""
    # Patch multiprocessing start method to 'fork' in test environment so child worker processes
    # inherit active pytest fixtures, monkeypatches, and in-memory mock dispatchers (Platform defaults to 'spawn').
    from time import perf_counter

    fork_context = multiprocessing.get_context("fork")

    mocker.patch(
        "autosubmit.platforms.platform.multiprocessing.get_context",
        return_value=fork_context,
    )

    start = perf_counter()
    container, ssh_port = get_slurm_container()
    print(f"get_slurm_container: {perf_counter() - start:.2f}s")

    with container:
        start = perf_counter()
        prepare_and_test_slurm_container(
            container, ssh_port, Path(tmp_path, "ssh/"), mocker
        )
        print(f"prepare_and_test_slurm_container: {perf_counter() - start:.2f}s")

        yield container.get_wrapped_container()


@pytest.fixture(autouse=True)
def clear_platform_worker_events() -> Generator[None, None, None]:
    """Clear Platform.worker_events after each test to prevent state leakage."""
    yield
    with suppress(Exception):
        from autosubmit.platforms.platform import Platform

        Platform.worker_events.clear()


@pytest.fixture
def ssh_fixture(request):
    """Used for indirect Pytest parameters resolution.

    See ``test_paramiko_platform.py`` for an example use case.
    """
    if hasattr(request, "param"):
        return request.getfixturevalue(request.param)
    return None


@pytest.fixture(scope="session", autouse=True)
def postgres_server(
    request: "FixtureRequest",
) -> Generator[PostgresContainer | None, None, None]:
    """Fixture to set up and tear down a Postgres database for testing.

    Enabled only if the mark 'postgres' was specified.

    The container is available throughout the whole testing session.
    """
    # ref: https://stackoverflow.com/a/58142403
    has_postgres_marker = any(
        item.get_closest_marker("postgres") is not None
        for item in request.session.items
    )
    if not has_postgres_marker:
        # print("Skipping Postgres setup because -m 'postgres' was not specified")
        yield None
    else:
        pg_random_port = get_free_port()
        conn_url = f"postgresql://{_PG_USER}:{_PG_PASSWORD}@localhost:{pg_random_port}/{_PG_USER}"

        image = "postgres:18.6-bookworm"
        with PostgresContainer(
            image=image,
            port=5432,
            username=_PG_USER,
            password=_PG_PASSWORD,
            dbname=_PG_DATABASE,
        ).with_bind_ports(5432, pg_random_port) as container:
            # Set up database
            with create_engine(conn_url).connect() as conn:
                setup_pg_db(conn)
                conn.commit()

            yield container


@pytest.fixture(params=["postgres", "sqlite"])
def as_db(
    request: "FixtureRequest",
    tmp_path: "LocalPath",
    postgres_server: "DockerContainer",
    autosubmit_exp,
    monkeypatch,
):
    """A parametrised fixture that creates the autosubmitrc file for databases.

    Works with sqlite and PostgreSQL. To use only PostgreSQL, for instance, you
    can add this to your test:

    .. code-block:: python

      @pytest.mark.docker
      @pytest.mark.postgres
      @pytest.mark.parametrize("as_db", ["postgres"], indirect=True)
      ...

    The database created is exclusive for the current test. It is not shared
    with other tests.

    At the end, it calls ``autosubmit_exp`` just to get ``Autosubmit.install``
    called, which populates the database and creates other directories.

    The ``BasicConfig`` properties will have been updated too.

    :return: The current database name.
    """
    backend = request.param
    autosubmitrc_file = Path(tmp_path) / "autosubmitrc"
    if not autosubmitrc_file.exists():
        raise ValueError(f"Missing autosubmitrc file: {autosubmitrc_file}")

    monkeypatch.setenv("AUTOSUBMIT_CONFIGURATION", str(autosubmitrc_file))

    if backend == "postgres":
        # Replace the backend with postgres (default is sqlite)
        user = postgres_server.env["POSTGRES_USER"]
        password = postgres_server.env["POSTGRES_PASSWORD"]
        port: int = cast(int, postgres_server.ports["5432"])
        db = request.node.name
        if "[" in db:
            db = db.split("[")[0]
        db = f"{db}_{time_ns()}"

        # Create a new DB to run the current test completely isolated from others.
        # We use the test name, minus the [params], appending the current nanoseconds
        # instead to distinguish parametrised tests too -- really isolated.
        engine = create_engine(f'postgresql://{user}:{password}@localhost:{port}/postgres')
        with engine.connect() as conn:
            conn.execution_options(isolation_level="AUTOCOMMIT").execute(
                text(f"CREATE DATABASE {db}")
            )

        # And now replace the INI settings that have the default value set to SQLite.
        config = configparser.ConfigParser()
        config.read(autosubmitrc_file)
        to_delete = ["path", "filename"]
        for to_del in to_delete:
            if config.has_option("database", to_del):
                config.remove_option("database", to_del)
        config.set("database", "backend", "postgres")
        connection_url = f"postgresql://{user}:{password}@localhost:{port}/{db}"
        config.set("database", "connection_url", connection_url)
        with open(autosubmitrc_file, "w") as f:
            config.write(f)
    elif backend == "sqlite":
        ...
    else:
        raise ValueError(f"Unsupported database backend: {backend}")

    BasicConfig.read()
    # TODO: check which functions call as_db twice or if this is used in
    #  combination other fixture that calls autosubmit.install)
    with suppress(AutosubmitCritical):
        install()

    return backend


@pytest.fixture(scope="function", autouse=True)
def setup_as_logs_pytest(tmp_path: "LocalPath") -> None:
    """Sets up Autosubmit logs to redirect to a Pytest directory."""
    Log.set_file(str(Path(tmp_path, "as_log_out.txt")), "out", level="STATUS")
    Log.set_file(str(Path(tmp_path, "as_log_err.txt")), "err")
    Log.set_file(str(Path(tmp_path, "as_log_status.txt")), "status")
    Log.set_file(str(Path(tmp_path, "as_log_status_failed.txt")), "status_failed")


def copy_content_from_containers(request, log_name, path_to_docker=""):
    """Copy data from the experiment from within the container to export.

    Only executed on GitHub Actions.
    """
    if "GITHUB_ACTIONS" not in os.environ:
        return
    has_failures = request.session.testsfailed
    func_args = request.node.funcargs
    if has_failures and log_name in func_args and func_args[log_name]:
        container_in_use: Container
        if log_name == "git_server":
            container_in_use = func_args[log_name][0].get_wrapped_container()
        else:
            container_in_use = func_args[log_name]

        std_out: bytes | Iterator[bytes] = container_in_use.exec_run(
            f"ls {path_to_docker}"
        ).output
        if isinstance(std_out, bytes):
            std_out_text = std_out.decode("utf-8")
        else:
            std_out_text = b"".join(std_out).decode("utf-8")

        if "No such file" not in std_out_text:
            stream = (container_in_use.get_archive(path_to_docker))[0]
            file_object = io.BytesIO()

            for chunk in stream:
                file_object.write(chunk)
            file_object.seek(0)

            target_path = Path(f"../container_logs_{log_name}/")
            target_path.mkdir(parents=True, exist_ok=True)
            with open(target_path / f"{request.node.name}.tar.gz", "w") as f:
                f.buffer.write(file_object.read())


@pytest.fixture
def fake_smtp_server() -> Generator[tuple[int, str], None, None]:
    """Start a fake SMTP server container.
    :return: A tuple with the SMTP port, and the SMTP test server API base URL"""
    container, smtp_port, api_base = get_mail_container()
    with container:
        prepare_and_test_mail_container(container)

        yield smtp_port, api_base
        # requests.delete(f"{api_base}/api/v2/messages")


@pytest.fixture
def configured_mail(
    fake_smtp_server: tuple[int, str], monkeypatch
) -> Callable[["AutosubmitExperiment"], tuple[int, str]]:
    """Factory that points an experiment's ``BasicConfig`` at the fake SMTP server.

    Usage::

        smtp_port, api_base = configured_mail(exp)

    Mutates ``BasicConfig`` class attributes (``exp.as_conf.basic_config`` is
    the class itself, not an instance). Auto-revert is not performed; rely on
    every consumer re-assigning before reading, as the rest of this module does.
    Inbox is fresh for free since ``fake_smtp_server`` is function-scoped.
    """
    smtp_port, api_base = fake_smtp_server

    def _configure(autosubmit_experiment: "AutosubmitExperiment") -> tuple[int, str]:
        monkeypatch.setattr(BasicConfig, "MAIL_FROM", "notifier@localhost")
        monkeypatch.setattr(BasicConfig, "SMTP_SERVER", f"127.0.0.1:{smtp_port}")
        return smtp_port, api_base

    return _configure
