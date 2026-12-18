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

import pytest

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.database.managers.history import (
    SqlAlchemyExperimentHistoryDbManager,
)
from autosubmit.experiment.manage import create
from autosubmit.helpers.utils import build_and_connect_platform
from autosubmit.job.job_common import Status
from autosubmit.job.job_list import load_job_list
from autosubmit.job.job_packages import JobPackageSimple
from autosubmit.log.log import Log


@pytest.mark.parametrize("noplot", [True, False])
def test_create_noplot_calls_generate_output(as_exp, mocker, noplot):
    """Test that create calls generate_output when noplot is False and does not call it when noplot is True."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )

    db_manager.initialize()

    mock_generate_output = mocker.patch(
        "autosubmit.monitor.monitor.Monitor.generate_output"
    )

    create(
        as_exp.expid,
        noplot=noplot,
        hide=True,
    )

    if noplot:
        mock_generate_output.assert_not_called()
    else:
        mock_generate_output.assert_called_once()


def test_create_cw_calls_generate_scripts_andor_wrappers_without_plt(
    autosubmit_exp, general_data, mocker
):
    """create -cw must call generate_scripts_andor_wrappers even without -plt.

    Before the fix the wrapper generation was nested inside ``if not noplot:``
    so ``create -cw`` without ``-plt`` silently skipped preview-table
    population.
    """
    mock_gen = mocker.patch(
        "autosubmit.experiment.manage.generate_scripts_andor_wrappers"
    )

    exp_data = {
        "EXPERIMENT": {
            "DATELIST": "20200101",
            "MEMBERS": "fc0",
            "CHUNKSIZEUNIT": "month",
            "CHUNKSIZE": 1,
            "NUMCHUNKS": 1,
            "CALENDAR": "standard",
        },
        "JOBS": {
            "SLURMJOB": {
                "SCRIPT": "sleep 0",
                "RUNNING": "chunk",
                "WALLCLOCK": "02:00",
                "PLATFORM": "TEST_SLURM",
            },
        },
        "WRAPPERS": {
            "SIMPLE_WRAPPER": {
                "TYPE": "vertical",
                "JOBS_IN_WRAPPER": "SLURMJOB",
                "MAX_WRAPPED_V": 2,
                "MIN_WRAPPED_V": 2,
            },
        },
    }
    config_data = general_data | exp_data

    exp = autosubmit_exp(experiment_data=config_data, include_jobs=False, create=True)

    create(
        exp.expid,
        noplot=True,
        hide=True,
        check_wrappers=True,
    )

    mock_gen.assert_called_once()


@pytest.mark.parametrize(
    "autosubmit_totaljobs, platforms_totaljobs",
    [
        (None, None),
        (None, 10),
        (None, -10),
        (None, 0),
        (10, None),
        (10, 10),
        (10, -10),
        (10, 0),
        (-10, None),
        (-10, 10),
        (-10, -10),
        (-10, 0),
        (0, None),
        (0, 10),
        (0, -10),
        (0, 0),
    ],
    ids=[
        "CONFIG.TOTALJOBS=None, PLATFORMS.TOTALJOBS=None logs warning",
        "CONFIG.TOTALJOBS=None, PLATFORMS.TOTALJOBS=10 logs warning",
        "CONFIG.TOTALJOBS=None, PLATFORMS.TOTALJOBS=-10 logs warning",
        "CONFIG.TOTALJOBS=None, PLATFORMS.TOTALJOBS=0 logs warning",
        "CONFIG.TOTALJOBS=10, PLATFORMS.TOTALJOBS=None correct",
        "CONFIG.TOTALJOBS=10, PLATFORMS.TOTALJOBS=10 correct",
        "CONFIG.TOTALJOBS=10, PLATFORMS.TOTALJOBS=-10 correct",
        "CONFIG.TOTALJOBS=10, PLATFORMS.TOTALJOBS=0 logs warning",
        "CONFIG.TOTALJOBS=-10, PLATFORMS.TOTALJOBS=None logs warning",
        "CONFIG.TOTALJOBS=-10, PLATFORMS.TOTALJOBS=10 logs warning",
        "CONFIG.TOTALJOBS=-10, PLATFORMS.TOTALJOBS=-10 logs warning",
        "CONFIG.TOTALJOBS=-10, PLATFORMS.TOTALJOBS=0 logs warning",
        "CONFIG.TOTALJOBS=0, PLATFORMS.TOTALJOBS=None logs warning",
        "CONFIG.TOTALJOBS=0, PLATFORMS.TOTALJOBS=10 logs warning",
        "CONFIG.TOTALJOBS=0, PLATFORMS.TOTALJOBS=-10 logs warning",
        "CONFIG.TOTALJOBS=0, PLATFORMS.TOTALJOBS=0 logs warning",
    ],
)
def test_create_cw_totaljobs_cases(
    autosubmit_exp,
    general_data,
    autosubmit_totaljobs,
    platforms_totaljobs,
    mocker,
):
    """Test create -cw command with different combinations of CONFIG.TOTALJOBS and PLATFORMS.TOTALJOBS values."""
    exp_data = {
        "EXPERIMENT": {
            "DATELIST": "20200101",
            "MEMBERS": "fc0",
            "CHUNKSIZEUNIT": "month",
            "CHUNKSIZE": 1,
            "NUMCHUNKS": 1,
            "CALENDAR": "standard",
        },
        "CONFIG": {
            "SAFETYSLEEPTIME": 3,
            "MAXWAITINGJOBS": 20,
            "TOTALJOBS": autosubmit_totaljobs,
        },
        "JOBS": {
            "SLURMJOB": {
                "SCRIPT": "sleep 0",
                "RUNNING": "chunk",
                "WALLCLOCK": "02:00",
                "PLATFORM": "TEST_SLURM",
            },
            "LOCALJOB": {
                "SCRIPT": "sleep 0",
                "RUNNING": "chunk",
                "WALLCLOCK": "02:00",
            }
        },
        "WRAPPERS": {
            "SIMPLE_WRAPPER": {
                "TYPE": "vertical",
                "JOBS_IN_WRAPPER": "SLURMJOB",
                "MAX_WRAPPED_V": 2,
                "MIN_WRAPPED_V": 2,
            },
        },
    }
    config_data = general_data | exp_data

    if platforms_totaljobs is not None:
        config_data["PLATFORMS"] = dict(config_data.get("PLATFORMS", {}))
        config_data["PLATFORMS"]["TEST_SLURM"] = dict(
            config_data["PLATFORMS"].get("TEST_SLURM", {})
        )
        config_data["PLATFORMS"]["TEST_SLURM"]["TOTALJOBS"] = platforms_totaljobs

    exp = autosubmit_exp(experiment_data=config_data, include_jobs=False, create=False)

    spy_warning = mocker.spy(Log, "warning")
    create(
        exp.expid,
        noplot=True,
        hide=True,
        check_wrappers=True,
    )

    expect_config_warning = autosubmit_totaljobs is None or (
        autosubmit_totaljobs is not None and autosubmit_totaljobs <= 0
    )
    expect_platform_warning = platforms_totaljobs is not None and platforms_totaljobs == 0

    warning_text = " ".join(str(call) for call in spy_warning.call_args_list)
    if expect_config_warning:
        assert "TOTALJOBS parameter not found or not strictly positive integer" in warning_text
    if expect_platform_warning:
        assert "PLATFORMS.TEST_SLURM.TOTALJOBS must be greater than 0" in warning_text


def test_create_force_removes_stale_checkpoints(autosubmit_exp, general_data):
    """create -f resets the checkpoint attempt and the next submission removes old files."""
    config_data = general_data | {
        "EXPERIMENT": {
            "DATELIST": "20200101",
            "MEMBERS": "fc0",
            "CHUNKSIZEUNIT": "month",
            "CHUNKSIZE": 1,
            "NUMCHUNKS": 1,
            "CALENDAR": "standard",
        },
        "JOBS": {
            "SIM": {
                "SCRIPT": "echo %AS_CHECKPOINT%",
                "RUNNING": "once",
                "WALLCLOCK": "00:10",
                "PLATFORM": "LOCAL",
            },
            "POST": {
                "SCRIPT": "echo post",
                "RUNNING": "once",
                "WALLCLOCK": "00:10",
                "PLATFORM": "LOCAL",
                "DEPENDENCIES": {
                    "SIM": {"STATUS": "RUNNING", "FROM_STEP": 1},
                },
            },
        },
    }
    exp = autosubmit_exp(
        experiment_data=config_data, include_jobs=False, create=True
    )

    job_list = load_job_list(exp.expid, exp.as_conf, new=False, full_load=True)
    parent = next(job for job in job_list.get_job_list() if job.section == "SIM")
    parent.fail_count = 1
    parent.checkpoint_attempt = 1
    parent.current_checkpoint_step = 1
    job_list.dbmanager.save_jobs([parent])

    platform = build_and_connect_platform("LOCAL", exp.as_conf, exp.expid)
    stale_checkpoint = platform.files_path / f"{parent.name}_CHECKPOINT_1_1"
    stale_checkpoint.parent.mkdir(parents=True, exist_ok=True)
    stale_checkpoint.touch()

    create(exp.expid, noplot=True, hide=True, force=True)

    job_list = load_job_list(exp.expid, exp.as_conf, new=False, full_load=True)
    parent = next(job for job in job_list.get_job_list() if job.section == "SIM")
    assert parent.fail_count == 0
    assert parent.checkpoint_attempt == 1
    assert parent.current_checkpoint_step == 0

    parent.platform = platform
    parent.update_parameters(exp.as_conf, set_attributes=True, reset_logs=False)
    package = JobPackageSimple([parent])
    package.generate_scripts(exp.as_conf)

    assert not stale_checkpoint.exists()
    parent.status = Status.RUNNING
    job_list._refresh_checkpoint_steps()
    assert parent.current_checkpoint_step == 0
