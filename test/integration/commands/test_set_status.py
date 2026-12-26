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


from typing import TYPE_CHECKING

import pytest
from bscearth.utils.date import date2str

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.database.managers.history import (
    SqlAlchemyExperimentHistoryDbManager,
)
from autosubmit.history.data_classes.experiment_run import ExperimentRun
from autosubmit.job.job_common import Status
from autosubmit.job.job_list import load_job_list
from autosubmit.job.manage import set_status
from autosubmit.log.log import AutosubmitCritical, AutosubmitUserError

if TYPE_CHECKING:
    from integration.conftest import AutosubmitExperiment


def reset(as_exp_, target="WAITING"):
    job_list_ = load_job_list(
        as_exp_.expid, as_exp_.as_conf, new=False, full_load=True,
        check_failed_jobs=True)

    if target.upper() == "RUNNING":
        # Active statuses cannot be set via set_status, so emulate the online state directly.
        for job in job_list_.get_job_list():
            job.status = Status.RUNNING
        job_list_.save_jobs(reset_log_counters=True)
        return job_list_

    job_names = " ".join([job.name for job in job_list_.get_job_list()])
    do_setstatus(as_exp_, fl=job_names, target=target)
    return job_list_


def do_setstatus(
    as_exp_: "AutosubmitExperiment", fl=None, fc=None, fct=None, ftcs=None, fs=None, ft=None, target="WAITING"
):
    target = target.upper()
    set_status(
        as_exp_.expid,
        noplot=True,
        save=True,
        final=target,
        filter_list=fl,
        filter_chunks=fc,
        filter_status=fs,
        filter_section=ft,
        filter_type_chunk=fct,
        filter_type_chunk_split=ftcs,
        hide=False,
        group_by=None,
        expand=[],
        expand_status=[],
        check_wrapper=False,
        detail=False,
    )
    return load_job_list(
        as_exp_.expid, as_exp_.as_conf, new=False, full_load=True,
        check_failed_jobs=True)


@pytest.mark.docker
@pytest.mark.ssh
@pytest.mark.slurm
@pytest.mark.parametrize(
    "reset_target", ["RUNNING", "WAITING"], ids=["Online", "Offline"]
)
def test_set_status(as_exp, slurm_server, reset_target):
    """Tests the setstatus command with various filters in an offline scenario."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()
    fl_filter_names = f"{as_exp.expid}_20200101_fc0_1_1_LOCALJOB {as_exp.expid}_20200101_fc0_1_1_PSJOB {as_exp.expid}_20200101_fc0_1_1_SLURMJOB"
    fc_filter = "[20200101 [ fc0 [1] ] ]"
    fct_filter = "[20200101 [ fc0 [1] ] ],LOCALJOB"
    ftcs_filter = "[20200101 [ fc0 [1] ] ],LOCALJOB [2]"
    ft_filter = "LOCALJOB"
    fs = "WAITING"
    target = "COMPLETED"

    job_list_ = do_setstatus(as_exp, fl=fl_filter_names, target=target)
    completed_jobs = [
        job.name
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED and job.name in fl_filter_names
    ]
    assert len(completed_jobs) == 3
    reset(as_exp, reset_target)

    job_list_ = do_setstatus(as_exp, fc=fc_filter, target=target)
    completed_jobs = [
        job.name
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED and job.chunk == 1
    ]
    assert len(completed_jobs) == 9
    reset(as_exp, reset_target)

    job_list_ = do_setstatus(as_exp, fct=fct_filter, target=target)
    completed_jobs = [
        job.name
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED and job.section == "LOCALJOB"
    ]
    assert len(completed_jobs) == 3
    reset(as_exp, reset_target)

    job_list_ = do_setstatus(as_exp, ftcs=ftcs_filter, target=target)
    completed_jobs = [
        job.name
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED
        and job.split == 2
        and job.section == "LOCALJOB"
    ]
    assert len(completed_jobs) == 1
    reset(as_exp, reset_target)

    job_list_ = do_setstatus(as_exp, ft=ft_filter, target=target)
    completed_jobs = [
        job.name
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED and job.section == "LOCALJOB"
    ]
    assert len(completed_jobs) == 24
    reset(as_exp, reset_target)

    if reset_target == "RUNNING":
        with pytest.raises(AutosubmitCritical):
            do_setstatus(as_exp, fs=fs, target=target)
    else:
        job_list_ = do_setstatus(as_exp, fs=fs, target=target)
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
        ]
        assert len(completed_jobs) == len(job_list_.get_job_list())


def test_set_status_filter_chunks_matches_exact_job_fields(as_exp):
    """``-fc`` must only match the exact date/member/chunk combination."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    job_list_ = do_setstatus(
        as_exp,
        fc="[20200101 [ fc0 [1] ] ]",
        target="COMPLETED",
    )

    completed_jobs = [
        job
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED
    ]

    assert len(completed_jobs) == 9
    # datetime object
    assert all(date2str(job.date) == "20200101" for job in completed_jobs)
    assert all(job.member == "fc0" for job in completed_jobs)
    assert all(job.chunk == 1 for job in completed_jobs)


def test_set_status_combined_filters(as_exp):
    """Test setstatus when multiple filters are used, selected jobs must match the intersection of the filters."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    # reset all the jobs to waiting
    reset(as_exp, "WAITING")

    # define filters to match only one job
    target_job = f"{as_exp.expid}_20200101_fc0_1_1_LOCALJOB"
    no_matching_job = f"{as_exp.expid}_20200101_fc0_1_1_PSJOB"
    filter_list = f"{target_job} {no_matching_job}"

    job_list = do_setstatus(
        as_exp,
        fl=filter_list,
        fc="[20200101 [ fc0 [1] ] ]",  # force the intersection to be the target job
        ft="LOCALJOB",
        target="COMPLETED",
    )

    completed_jobs = [
        job.name for job in job_list.get_job_list() if job.status == Status.COMPLETED
    ]

    # assert
    assert target_job in completed_jobs
    assert no_matching_job not in completed_jobs
    assert len(completed_jobs) == 1


@pytest.mark.parametrize(
    "setstatus_kwargs, expected_jobs, expected_selector, expect_multiple_filters_warning",
    [
        pytest.param(
            {
                "fc": "[20200101 [ fc0 [1] ] ]",
                "fct": "[20200101 [ fc0 [1] ] ],LOCALJOB",
                "ftcs": "[20200101 [ fc0 [1] ] ],LOCALJOB [2]",
            },
            9,
            "chunk",
            True,
        ),
        pytest.param(
            {
                "fct": "[20200101 [ fc0 [1] ] ],LOCALJOB",
                "ftcs": "[20200101 [ fc0 [1] ] ],LOCALJOB [2]",
            },
            3,
            "legacy_chunk",
            True,
        ),
        pytest.param(
            {
                "ftcs": "[20200101 [ Any [1] ] ],LOCALJOB [1]",
            },
            2,
            "ftcs_specific",
            False,
        ),
    ],
)
def test_set_status_multiple_chunk_filters_priority(
    as_exp,
    mocker,
    setstatus_kwargs,
    expected_jobs,
    expected_selector,
    expect_multiple_filters_warning,
):
    """Test that when multiple chunk filters are used, the one with the highest priority is applied."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")
    mocked_warning = mocker.patch("autosubmit.job.manage.Log.warning")

    job_list_ = do_setstatus(
        as_exp,
        target="COMPLETED",
        **setstatus_kwargs,
    )
    # highest priority is filtered by chunk
    if expected_selector == "chunk":
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED and job.chunk == 1
        ]
    # highest priority is filtered by chunk split
    elif expected_selector == "legacy_chunk":
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
            and job.section == "LOCALJOB"
            and job.chunk == 1
        ]
    # highest priority is filtered by chunk split section
    elif expected_selector == "ftcs_specific":
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
            and job.section == "LOCALJOB"
            and job.chunk == 1
            and job.split == 1
        ]

    # assertions
    assert len(completed_jobs) == expected_jobs

    warning_messages = [
        str(call.args[0]) for call in mocked_warning.call_args_list if call.args
    ]

    # If at least 2 chunk filters are provided, check warning for overlapping chunk filters.
    if expect_multiple_filters_warning:
        assert any(
            "Multiple chunk filters provided" in message for message in warning_messages
        )

    # If any deprecated filters are used, check deprecation warnings are raised.
    if "fct" in setstatus_kwargs:
        assert any(
            "--filter_type_chunk is deprecated" in message
            for message in warning_messages
        )
    if "ftcs" in setstatus_kwargs:
        assert any(
            "--filter_type_chunk_split is deprecated" in message
            for message in warning_messages
        )


def test_set_status_section_any_with_chunk_filter_does_not_restrict(as_exp):
    """When ``-ft Any`` is combined with chunk filtering, section filtering must be a no-op."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    job_list_ = do_setstatus(
        as_exp,
        fc="[20200101 [ fc0 [1] ] ]",
        ft="Any",
        target="COMPLETED",
    )

    completed_jobs = [
        job for job in job_list_.get_job_list() if job.status == Status.COMPLETED
    ]
    assert len(completed_jobs) == 9


@pytest.mark.parametrize(
    "ft_filter, expected_jobs",
    [
        ("LOCALJOB [2]", 8),
        ("LOCALJOB [2-3]", 16),
        ("LOCALJOB [2:3]", 16),
        ("LOCALJOB [ANY]", 24),
        ("LOCALJOB [2], LOCALJOB [3]", 16),
        ("SLURMJOB, PSJOB [2]", 0),
        ("SLURMJOB [2], PSJOB", 0),
    ],
)
def test_set_status_filter_type_with_splits(as_exp, ft_filter, expected_jobs):
    """Test ``-ft`` with splits per section."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    job_list_ = do_setstatus(
        as_exp,
        ft=ft_filter,
        target="COMPLETED",
    )

    completed_jobs = [
        job
        for job in job_list_.get_job_list()
        if job.status == Status.COMPLETED and job.section == "LOCALJOB"
    ]
    assert len(completed_jobs) == expected_jobs


@pytest.mark.parametrize(
    "ft_filter",
    [
        "DOES NOT EXIST [1]",
        " ",
        "LOCALJOB [[2:3]",
        "LOCALJOB [ANY]]",
    ],
)
def test_set_status_filter_type_invalid_section_raises_validation_error(as_exp, ft_filter):
    """Invalid sections in ``-ft`` raises AutosubmitCritical."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    with pytest.raises(AutosubmitCritical):
        do_setstatus(
            as_exp,
            ft=ft_filter,
            target="COMPLETED",
        )

@pytest.mark.parametrize(
    "ft_filter, expected_jobs",
    [
        ("LOCALJOB [999]", 0),
        ("LOCALJOB [2-999]", 16),
        ("LOCALJOB [2:999]", 16),
    ],
)
def test_set_status_filter_type_with_splits_invalid_split_logs_warning(as_exp, mocker, ft_filter, expected_jobs):
    """Unknown split in ``-ft`` logs a warning and does not stop execution."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    mocked_warning = mocker.patch("autosubmit.job.manage.Log.warning")

    job_list_ = do_setstatus(
        as_exp,
        ft=ft_filter,
        target="COMPLETED",
    )

    completed_jobs = [
        job for job in job_list_.get_job_list() if job.status == Status.COMPLETED
    ]
    assert len(completed_jobs) == expected_jobs

    warning_messages = [
        str(call.args[0]) for call in mocked_warning.call_args_list if call.args
    ]
    assert any(
        "Some jobs do not exist in section 'LOCALJOB' with the requested splits." in message
        for message in warning_messages
    )


def test_set_status_filter_chunks_invalid_section_raises_validation_error(as_exp):
    """Unknown sections in ``-fc`` raises AutosubmitCritical."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    with pytest.raises(AutosubmitCritical):
        do_setstatus(
            as_exp,
            fc="[20200101 [ fc0 [1] ] ],DOES_NOT_EXIST [1]",
            target="COMPLETED",
        )


@pytest.mark.parametrize(
    "job_filter, diagnostic",
    [
        ("  ", "Empty input. No changes performed."),
        ("job[1] job[2]", "Perhaps you were trying to use -fc instead."),
    ],
)
def test_set_status_rejects_bad_job_filter_input(as_exp, job_filter, diagnostic):
    with pytest.raises(AutosubmitCritical) as exc_info:
        do_setstatus(as_exp, fl=job_filter, target="COMPLETED")

    assert exc_info.value.code == 7011
    assert diagnostic in exc_info.value.trace


@pytest.mark.parametrize(
    "invalid_job_pattern",
    [
        "9999_20200101_fc0_1_1_LOCALJOB",
        "{expid}_20200101_fc9_1_1_LOCALJOB",
        "{expid}_20200101_fc0_99_1_LOCALJOB",
    ],
)
def test_set_status_invalid_job_in_list_raises_validation_error(as_exp, invalid_job_pattern):
    """Invalid job IDs ``-fl`` raises AutosubmitCritical."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    valid_job = f"{as_exp.expid}_20200101_fc0_1_1_LOCALJOB"
    invalid_job = invalid_job_pattern.format(expid=as_exp.expid)
    filter_list = f"{valid_job} {invalid_job}"

    with pytest.raises(AutosubmitUserError) as exc_info:
        do_setstatus(
            as_exp,
            fl=filter_list,
            fs="WAITING",
            target="COMPLETED",
        )

    error = exc_info.value
    assert error.code == 7011
    assert error.message == f"Job(s) not found in experiment {as_exp.expid}: {invalid_job}."
    assert f"autosubmit monitor {as_exp.expid}" in error.trace
    job_list = load_job_list(
        as_exp.expid, as_exp.as_conf, new=False, full_load=True, check_failed_jobs=True
    )
    assert next(job.status for job in job_list.get_job_list() if job.name == valid_job) == Status.WAITING


def test_set_status_combined_any_tokens_do_nothing(as_exp):
    """Any tokens in -ft, -fs and -fl should not restrict selection when used together."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    job_list_ = do_setstatus(
        as_exp,
        fl="Any",
        fs="Any",
        ft="Any",
        target="COMPLETED",
    )

    completed_jobs = [
        job for job in job_list_.get_job_list() if job.status == Status.COMPLETED
    ]
    assert len(completed_jobs) == len(job_list_.get_job_list())


@pytest.mark.parametrize(
    "ftcs_filter, expected_jobs",
    [
        # # Bad ones
        ("", 0),
        ("Any", 0),
        ("LOCALJOB", 0),
        ("[", 0),
        ("]", 0),
        ("[20200101", 0),
        ("[20200101 [", 0),
        ("[20200101 [ fc0", 0),
        ("[20200101 [ fc0 [", 0),
        ("[20200101 [ fc0 ]", 0),
        ("[20200101 [ fc0 1", 0),
        ("[20200101 [ fc0 [1] ", 0),
        ("[ fc0 [1] ] ", 0),
        ("[1]", 0),
        (",LOCALJOB", 0),
        ("20200101 [ fc0 [1] ] ]", 0),
        ("[20200101]", 0),
        ("[20200101 [fc0] ]", 0),
        ("[[20200101 [fc0] ]]", 0),
        ("[[20200101 [ fc0 [1] ] ]]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB ]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB 1", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [[1]]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [1-]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [1:]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [-]", 0),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [:]", 0),
        #
        # # Good ones // Testing chunk_formula
        ("[20200101 [ fc0 [1] ] ]", 9),
        ("[20200101 [ fc0 [1] fc1 [1] ] ]", 18),
        ("[20200101 [ fc0 [1] fc1 [1] ] 20200102 [ fc0 [1] fc1 [1] ] ]", 36),
        ("[20200101 [ fc0 [1-2] ] ]", 18),
        ("[20200101 [ fc0 [1-2] fc1 [1-2] ] ]", 36),
        ("[20200101 [ fc0 [1-2] fc1 [1-2] ] 20200102 [ fc0 [1-2] fc1 [1-2] ] ]", 72),
        ("[20200101 [ Any [1] ] ]", 18),
        ("[20200101 [ Any [1-2] ] ]", 36),
        ("[20200101 [ fc0 [Any] ] ]", 18),
        ("[20200101 [ fc0 [Any] fc1 [Any] ] ]", 36),
        ("[20200101 [ fc0 [Any] fc1 [Any] ] 20200102 [ fc0 [Any] fc1 [Any] ] ]", 72),
        ("[ Any [ fc0 [1] ] ]", 18),
        ("[ Any [ fc0 [1-2] ] ]", 36),
        ("[ Any [ fc0 [Any] ] ]", 36),
        ("[ Any [ fc0 [Any] fc1 [Any] ] ]", 72),
        ("[ Any [ fc0 [Any] fc1 [Any] ] 20200102 [ fc0 [Any] fc1 [Any] ] ]", 72),
        # Good ones // Testing sections and splits
        ("[20200101 [ fc0 [1] ] ],LOCALJOB", 3),
        ("[20200101 [ fc0 [1] ] ],Any", 9),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [2]", 1),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [1-2]", 2),
        ("[20200101 [ fc0 [1] ] ],LOCALJOB [1:2]", 2),
        ("[20200101 [ fc0 [1] ] ],Any [2]", 3),
        ("[20200101 [ fc0 [1] ] ],Any [1-2]", 6),
        ("[20200101 [ fc0 [1] ] ],Any [1:2]", 6),
        ("[20200101 [ fc0 [1] ] ],Any [Any]", 9),
        ("[20200101 [ fc0 [1] ] ],Any []", 9),
    ],
)
def test_set_status_ftcs(as_exp: "AutosubmitExperiment", ftcs_filter: str, expected_jobs: int):
    """Tests the setstatus command with various filters in an offline scenario.

    The conftest as_exp fixture has:
    - 2 dates: 20200101, 20200102
    - 2 members: fc0, fc1
    - Jobs sections: LOCALJOB, PSJOB, SLURMJOB
    - Each job has 3 splits

    :param as_exp: The autosubmit experiment fixture.
    :param ftcs_filter: The filter to apply.
    :param expected_jobs: The expected number of jobs to be set to COMPLETED.
    """

    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()
    target = "COMPLETED"

    # TODO: We should have one single filter ( fc or fct or ftcs ). Or a different name as they now do the same.
    if not expected_jobs:
        with pytest.raises(AutosubmitCritical) as validation_err:
            do_setstatus(as_exp, fc=ftcs_filter, target=target)
        print(validation_err.value)
    else:
        job_list_ = do_setstatus(as_exp, fc=ftcs_filter, target=target)
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
        ]
        assert len(completed_jobs) == expected_jobs

    reset(as_exp, "WAITING")

    if not expected_jobs:
        with pytest.raises(AutosubmitCritical) as validation_err:
            do_setstatus(as_exp, fct=ftcs_filter, target=target)
        print(validation_err.value)
    else:
        job_list_ = do_setstatus(as_exp, fct=ftcs_filter, target=target)
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
        ]
        assert len(completed_jobs) == expected_jobs

    reset(as_exp, "WAITING")

    if not expected_jobs:
        with pytest.raises(AutosubmitCritical) as validation_err:
            do_setstatus(as_exp, ftcs=ftcs_filter, target=target)
        print(validation_err.value)
    else:
        job_list_ = do_setstatus(as_exp, ftcs=ftcs_filter, target=target)
        completed_jobs = [
            job.name
            for job in job_list_.get_job_list()
            if job.status == Status.COMPLETED
        ]
        assert len(completed_jobs) == expected_jobs


@pytest.mark.parametrize("noplot", [True, False])
def test_set_status_noplot_calls_generate_output(as_exp, mocker, noplot):
    """Test that set_status calls generate_output when noplot is False and does not call it when noplot is True."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    mock_generate_output = mocker.patch(
        "autosubmit.monitor.monitor.Monitor.generate_output"
    )

    set_status(
        as_exp.expid,
        noplot=noplot,
        save=True,
        final="COMPLETED",
        filter_list="Any",
        filter_chunks=None,
        filter_status=None,
        filter_section=None,
        filter_type_chunk=None,
        filter_type_chunk_split=None,
        hide=False,
        group_by=None,
        expand=[],
        expand_status=[],
        check_wrapper=False,
        detail=False,
    )

    if noplot:
        mock_generate_output.assert_not_called()
    else:
        mock_generate_output.assert_called_once()


@pytest.mark.parametrize(
    "target, recovery_expected",
    [
        ("COMPLETED", True),
        ("FAILED", True),
        ("WAITING", False),
        ("READY", False),
    ],
    ids=["completed", "failed", "waiting", "ready"],
)
def test_set_status_recovery_only_for_final_targets(
    as_exp, mocker, target, recovery_expected
):
    """Stale-job data recovery must only run when the target status is a final status."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()

    reset(as_exp, "WAITING")

    mock_recover_last_data = mocker.patch(
        "autosubmit.job.job_list.JobList.recover_last_data"
    )

    do_setstatus(as_exp, fl="Any", target=target)

    assert mock_recover_last_data.called is recovery_expected


def test_set_status_does_not_create_a_run(as_exp):
    """set_status must not open the pending run. Only run does."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()
    assert db_manager.get_experiment_run_dc_with_max_id_or_none() is None

    do_setstatus(
        as_exp,
        fl=f"{as_exp.expid}_20200101_fc0_1_1_LOCALJOB",
        target="COMPLETED",
    )

    assert db_manager.get_experiment_run_dc_with_max_id_or_none() is None


def test_set_status_keeps_the_pending_run_pending(as_exp):
    """A pending create is opened by run, not by set_status."""
    db_manager = SqlAlchemyExperimentHistoryDbManager(
        as_exp.expid, BasicConfig.JOBDATA_DIR, f"job_data_{as_exp.expid}.db"
    )
    db_manager.initialize()
    pending_run = db_manager.register_experiment_run_dc(
        ExperimentRun(0, pending_create=1)
    )

    do_setstatus(
        as_exp,
        fl=f"{as_exp.expid}_20200101_fc0_1_1_LOCALJOB",
        target="COMPLETED",
    )

    current_run = db_manager.get_experiment_run_dc_with_max_id_or_none()
    assert current_run is not None
    assert current_run.run_id == pending_run.run_id
    assert current_run.pending_create == 1
