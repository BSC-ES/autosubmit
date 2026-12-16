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

import contextlib
import datetime
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import networkx
import pytest
from sqlalchemy import create_engine, event

from autosubmit.config.yamlparser import YAMLParserFactory
from autosubmit.database.models.tables import ExperimentStructureTable, JobsTable
from autosubmit.job.job import Job
from autosubmit.job.job_common import DEFAULT_START_CONDITION, Status, is_edge_satisfied
from autosubmit.job.job_dict import DicJobs
from autosubmit.job.job_list import JobList
from autosubmit.job.job_packages import JobPackageThread
from autosubmit.job.template import Language
from test._oldschema import old_experiment_run_table, old_job_data_table
from test.unit.conftest import FakePlatform

"""Tests for the ``JobList`` class."""

_EXPID = 'a000'


@pytest.fixture
def as_conf(autosubmit_config):
    return autosubmit_config(_EXPID, experiment_data={
        'JOBS': {},
        'PLATFORMS': {}
    })


@pytest.fixture
def setup_job_list(as_conf):
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    job_list.graph = networkx.DiGraph()
    jobs = [
        Job('job1', 1, Status.COMPLETED, 0),
        Job('job2', 2, Status.RUNNING, 0),
        Job('job3', 3, Status.READY, 0),
        Job('job4', 4, Status.FAILED, 0),
        Job('job5', 5, Status.WAITING, 0),
        Job('job6', 6, Status.WAITING, 0),
    ]
    edges = [
        {
            "e_to": "job2",
            "e_from": "job1",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        },
        {
            "e_to": "job3",
            "e_from": "job2",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        },
        {
            "e_to": "job5",
            "e_from": "job4",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        },
        {
            "e_to": "job6",
            "e_from": "job5",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        }
    ]
    for job in jobs:
        job_list.add_job(job)
    for edge in edges:
        job_list._add_edge_and_parent(edge)
    return jobs, edges, job_list

def test_save_jobs(as_conf, setup_job_list, tmp_path):
    jobs, _edges, job_list = setup_job_list
    job_list.save_jobs()
    job_list.save_edges()
    job_list.save_sections()
    db_jobs = job_list.dbmanager.select_all_jobs()
    db_edges = job_list.dbmanager.select_edges(db_jobs)
    assert len(db_jobs) == len(jobs)
    assert len(db_edges) == len(job_list.graph.edges)


def test_save_jobs_persists_current_checkpoint_step(as_conf):
    """The parent checkpoint counter is persisted and loaded from the jobs table."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job = Job("cp", 1, Status.RUNNING, 0)
    job.current_checkpoint_step = 2
    job.max_checkpoint_step = 3
    job.checkpoint_attempt = 4
    job_list.dbmanager.save_jobs([job])

    row = job_list.dbmanager.load_job_by_name("cp")

    assert row["current_checkpoint_step"] == 2
    assert row["max_checkpoint_step"] == 3
    assert row["checkpoint_attempt"] == 4


@pytest.mark.parametrize(
    "parent_status, accepted_statuses, from_step, parent_step, expected_status",
    [
        (Status.SKIPPED, DEFAULT_START_CONDITION, 0, 0, Status.COMPLETED),
        (Status.RUNNING, "RUNNING", 1, 0, Status.WAITING),
    ],
    ids=["parent-skipped-succeeded", "parent-running-from-step-pending"],
)
def test_sync_completed_jobs_parent_edges(
        as_conf, parent_status, accepted_statuses, from_step, parent_step, expected_status
):
    """A completed synchronize job resets only when a parent edge is unsatisfied."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job = Job("sync", 1, Status.COMPLETED, 0)
    job.synchronize = "true"
    parent = Job("parent", 2, parent_status, 0)
    parent.current_checkpoint_step = parent_step
    child = Job("child", 3, Status.WAITING, 0)
    for item in (parent, job, child):
        job_list.add_job(item)
    job_list._add_edge_and_parent({
        "e_from": "parent", "e_to": "sync",
        "accepted_statuses": accepted_statuses, "from_step": from_step, "is_satisfied": False,
    })
    job_list._add_edge_and_parent({
        "e_from": "sync", "e_to": "child",
        "accepted_statuses": DEFAULT_START_CONDITION, "from_step": 0, "is_satisfied": True,
    })
    job_list.save_edges()
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    assert job_list._sync_completed_jobs() is (expected_status == Status.WAITING)

    assert job.status == expected_status
    expected_satisfied = expected_status == Status.COMPLETED
    assert job_list.graph.edges["sync", "child"]["is_satisfied"] is expected_satisfied
    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "sync"})[0]
    assert dict(edge)["is_satisfied"] is expected_satisfied


def test_get_status_counts(as_conf, setup_job_list, tmp_path):
    """get_status_counts counts jobs from the DB, including jobs not in memory."""
    _jobs, _edges, job_list = setup_job_list
    job_list.save_jobs()
    counts = job_list.get_status_counts()
    assert counts["COMPLETED"] == 1  # job1
    assert counts["RUNNING"] == 1  # job2
    assert counts["FAILED"] == 1  # job4
    assert counts["QUEUING"] == 0
    assert counts["SUBMITTED"] == 0
    assert counts["SUSPENDED"] == 0
    # READY (job3) and WAITING (job5, job6) still count.
    assert counts["TOTAL"] == 6


@pytest.mark.parametrize(
    "full_load,load_failed_jobs",
    [
        (True, True),
        (True, False),
        (False, True),
        (False, False)
    ],
    ids=[
        "full_load_and_failed",
        "full_load_no_failed",
        "no_full_load_failed",
        "no_full_load_no_failed"
    ]
)
def test_load(as_conf: Any, setup_job_list: Any, tmp_path: Any, full_load: bool, load_failed_jobs) -> None:
    """
    Test loading the job list with different full_load options.

    :param as_conf: Autosubmit configuration fixture.
    :param setup_job_list: Fixture to set up job list.
    :param tmp_path: Temporary path fixture.
    :param full_load: Whether to fully load the graph.
    """
    _jobs, _edges, job_list = setup_job_list
    job_list.save_jobs()
    job_list.save_edges()
    job_list.save_sections()
    job_list.fill_parents_children()
    loaded_job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    loaded_job_list._load_graph(full_load=full_load, load_failed_jobs=load_failed_jobs)
    if not full_load:
        statuses = [Status.READY, Status.SUBMITTED, Status.RUNNING, Status.QUEUING]
        if load_failed_jobs:
            statuses.append(Status.FAILED)
        # Active jobs
        view_original = [job for job in job_list.get_job_list() if job.status in statuses]
        childs = []
        for job in view_original:
            for child in job.children:
                if child.name in {j.name for j in view_original}:
                    continue
                edge = job_list.graph.edges.get((job.name, child.name), {})
                if is_edge_satisfied(
                    parent_status=Status.VALUE_TO_KEY.get(job.status, ''),
                    accepted_statuses=edge.get("accepted_statuses", DEFAULT_START_CONDITION),
                    from_step=edge.get("from_step", 0),
                    parent_checkpoint_step=job.current_checkpoint_step or 0,
                ):
                    childs.append(child)
        view_original = list(set(view_original) | set(childs))
        view_original = sorted(view_original, key=lambda j: j.name)
    else:
        view_original = sorted(job_list.get_job_list(), key=lambda j: j.name)

    view_loaded = sorted(loaded_job_list.get_job_list(), key=lambda j: j.name)
    for i in range(len(view_original)):
        assert view_original[i].name == view_loaded[i].name
        assert view_original[i].id == view_loaded[i].id
        assert view_original[i].status == view_loaded[i].status
        assert view_original[i].section == view_loaded[i].section
    assert len(view_loaded) == len(view_original)


def test_get_completed_returns_only_the_completed(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    completed = job_list.get_completed()
    for job in completed:
        assert job.status == Status.COMPLETED


def test_get_in_queue(setup_job_list):
    _jobs, _edges, job_list = setup_job_list

    in_queue = job_list.get_in_queue()

    for job in in_queue:
        assert job.status in [Status.QUEUING, Status.SUBMITTED, Status.RUNNING, Status.UNKNOWN, Status.HELD]


def test_get_active(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    active = job_list.get_active()
    for job in active:
        assert job.status in [Status.QUEUING, Status.SUBMITTED, Status.RUNNING, Status.UNKNOWN, Status.HELD,
                              Status.READY, Status.DELAYED]


def test_get_job_by_name_returns_the_expected_job(setup_job_list):
    jobs, _edges, job_list = setup_job_list

    for job in jobs:
        retrieved_job = job_list.get_job_by_name(job.name)
        assert retrieved_job is not None
        assert retrieved_job.name == job.name
        assert retrieved_job.id == job.id
        assert retrieved_job.status == job.status


def test_sort_by_name_returns_the_list_of_jobs_well_sorted(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    sorted_by_name = job_list.sort_by_name()

    for i in range(len(sorted_by_name) - 1):
        assert sorted_by_name[i].name <= sorted_by_name[i + 1].name


def test_sort_by_id_returns_the_list_of_jobs_well_sorted(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    sorted_by_id = job_list.sort_by_id()

    for i in range(len(sorted_by_id) - 1):
        assert sorted_by_id[i].id <= sorted_by_id[i + 1].id


def test_sort_by_type_returns_the_list_of_jobs_well_sorted(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    sorted_by_type = job_list.sort_by_type()

    for i in range(len(sorted_by_type) - 1):
        assert sorted_by_type[i].type <= sorted_by_type[i + 1].type


def test_sort_by_status_returns_the_list_of_jobs_well_sorted(setup_job_list):
    _jobs, _edges, job_list = setup_job_list
    sorted_by_status = job_list.sort_by_status()

    for i in range(len(sorted_by_status) - 1):
        assert sorted_by_status[i].status <= sorted_by_status[i + 1].status


def test_that_create_job_method_calls_dic_jobs_method_with_increasing_priority(mocker):
    # arrange
    dic_mock = mocker.Mock()
    dic_mock.read_section = mocker.Mock()
    dic_mock.experiment_data = {"JOBS": {'fake-section-1': {}, 'fake-section-2': {}}}
    # act
    JobList._create_jobs(dic_mock, 0, Language.BASH)

    # arrange
    dic_mock.read_section.assert_any_call('fake-section-1', 0, Language.BASH)
    dic_mock.read_section.assert_any_call('fake-section-2', 1, Language.BASH)


def test_run_only_selected_members(setup_job_list, as_conf):
    """
    Test that only jobs with members in the run_members list are loaded. ( autosubmit run $expid -rom --run_only_members)
    """
    _, _, job_list = setup_job_list

    for job in job_list.get_job_list():
        job.status = Status.READY
        job.member = "fake-memberX"

    job_list.job_list[0].status = Status.READY
    job_list.job_list[1].status = Status.READY
    job_list.job_list[2].status = Status.READY
    job_list.job_list[0].member = "fake-member1"
    job_list.job_list[1].member = "fake-member2"
    job_list.job_list[2].member = None
    job_list.save_jobs()
    job_list.save_edges()
    job_list.save_sections()
    loaded_job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    allowed_members = ["fake-member1", "fake-member2"]
    loaded_job_list.run_members = allowed_members
    loaded_job_list._load_graph(full_load=False, load_failed_jobs=False)

    for job in loaded_job_list.get_job_list():
        assert job.member in allowed_members or job.member is None

    assert len(loaded_job_list.get_job_list()) == 3


def test_find_and_delete_redundant_relations(setup_job_list):
    _, _, job_list = setup_job_list

    for job in job_list.get_job_list():
        job.status = Status.READY
        job.section = "TEST"
    job_list.graph.clear_edges()
    # modfy job_list to add some redundant edges
    redundant = [
        {"e_to": "job1",
         "e_from": "job2",
         "from_step": "0",
         "accepted_statuses": "COMPLETED",
         "is_satisfied": False
         },
        {
            "e_to": "job1",
            "e_from": "job3",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        },
        {
            "e_to": "job2",
            "e_from": "job3",
            "from_step": "0",
            "accepted_statuses": "COMPLETED",
            "is_satisfied": False
        },
    ]
    for edge in redundant:
        job_list._add_edge_and_parent(edge)

    assert len(job_list.graph.edges) == 3

    # job3 -> job2
    # job2 -> job1
    # job3 -> job1 <- redundant as job2 depends on job1 and this one depends on job2
    # the format is:
    # {'one_section': {'one_job': {'parent_one', 'parent_two'..}}, ...}
    problematic_jobs = {'TEST': {'job2': {'job1', 'job3'},
                                 'job3': {'job2'}}}
    job_list.find_and_delete_redundant_relations(problematic_jobs)

    # job3 -> job2
    # job2 -> job1
    assert len(job_list.graph.edges) == 2


def test_add_edge_and_parent_normalizes_null_from_step(setup_job_list):
    """A NULL from_step loaded from the database becomes zero in the graph."""
    _jobs, _edges, job_list = setup_job_list
    job_list._add_edge_and_parent({
        "e_from": "job1",
        "e_to": "job3",
        "from_step": None,
        "accepted_statuses": DEFAULT_START_CONDITION,
        "is_satisfied": False,
    })

    assert job_list.graph.edges["job1", "job3"]["from_step"] == 0


def test_normalize_to_filters(setup_job_list):
    """
    validating behaviour of _normalize_to_filters
    """
    _, _, job_list = setup_job_list

    dict_filter = [
        {"DATES_TO": ""},
        {"DATES_TO": "all"},
        {"DATES_TO": "20020205,[20020207:20020208],"},
        {"DATES_TO": ",20020205,[20020207:20020208]"}
        # ,{"DATES_TO": 123} # Error Case
    ]
    filter_type = "DATES_TO"

    for filter_to in dict_filter:
        try:
            job_list._normalize_to_filters(filter_to, filter_type)
        except Exception as e:
            print(f'Unexpected exception raised: {e}')
            assert not bool(e)


def test_manage_dependencies(as_conf, setup_job_list):
    _, _, job_list = setup_job_list

    """testing function _manage_dependencies from job_list."""
    dependencies_keys = {
        'dummy=1': {'test', 'test2'},
        'dummy-2': {'test', 'test2'},
        'dummy+3': "",
        'dummy*4': "",
        'dummy?5': ""
    }

    job = {
        'dummy':
            {
                'dummy': 'SIM.sh',
                'RUNNING': 'once'
            },
        'RUNNING': 'once',
        'dummy*4': {}
    }

    dic_jobs_fake = DicJobs(
        ['fake-date1', 'fake-date2'],
        ['fake-member1', 'fake-member2'],
        list(range(2, 10 + 1)),
        'H',
        1,
        as_conf)
    dic_jobs_fake.experiment_data["JOBS"] = job
    dependency = job_list._manage_dependencies(dependencies_keys, dic_jobs_fake)
    assert len(dependency) == 3
    for job in dependency:
        assert job in dependencies_keys


@pytest.mark.parametrize(
    "section_list, banned_jobs, get_only_non_completed, expected_length, expected_section",
    [
        (["SECTION1"], [], False, 2, "SECTION1"),
        (["SECTION2"], [], False, 1, "SECTION2"),
        (["SECTION1"], [], True, 1, "SECTION1"),
        (["SECTION2"], [], True, 0, "SECTION2"),
        (["SECTION1"], ["job1"], True, 1, "SECTION1"),
    ],
    ids=[
        "all_jobs_in_section1",
        "all_jobs_in_section2",
        "non_completed_jobs_in_section1",
        "non_completed_jobs_in_section2",
        "ban_job1"
    ]
)
def test_get_jobs_by_section(setup_job_list, section_list, banned_jobs, get_only_non_completed, expected_length,
                             expected_section):
    _, _, job_list = setup_job_list
    job_list.graph.clear()
    # Add jobs to sections
    job1 = Job('job1', 1, Status.COMPLETED, 0)
    job1.section = "SECTION1"
    job2 = Job('job2', 2, Status.READY, 0)
    job2.section = "SECTION1"
    job3 = Job('job3', 3, Status.COMPLETED, 0)
    job3.section = "SECTION2"
    job_list.add_job(job1)
    job_list.add_job(job2)
    job_list.add_job(job3)

    result = job_list.get_jobs_by_section(section_list, banned_jobs, get_only_non_completed)
    assert len(result) == expected_length
    assert all(job.section == expected_section for job in result)


def test_get_jobs_by_section_db(setup_job_list):
    """get_jobs_by_section_db delegates to dbmanager with correct parameters."""
    _, _, job_list = setup_job_list
    with patch.object(job_list.dbmanager, 'select_job_names_by_sections', return_value={"job1"}) as mock:
        result = job_list.get_jobs_by_section_db(
            ["SEC1"], banned_jobs=["banned"], get_only_non_completed=True, status_filter="READY",
        )
        assert result == {"job1"}
        mock.assert_called_once_with(
            sections=["SEC1"],
            exclude_names={"banned"},
            exclude_completed=True,
            status_filter="READY",
        )


def test_remaining_blocked_by_package_in_memory(as_conf):
    """In-memory counterpart of the DB check: blocked only when no non-COMPLETED
    parent outside the package/remaining chain can still feed the wrapper."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    job_list.graph = networkx.DiGraph()
    job_list.disable_save = True  # preview mode: resolve in memory, not via the DB

    external = Job('external', 1, Status.WAITING, 0)
    root = Job('root', 2, Status.WAITING, 0)
    child = Job('child', 3, Status.WAITING, 0)
    root.add_parent(external)
    child.add_parent(root)
    for job in (external, root, child):
        job_list.add_job(job)

    # `root` depends on a non-completed external job -> more jobs can still come.
    assert job_list.remaining_blocked_by_package({'root', 'child'}, {'child'}) is False
    # A pending job that is not loaded in memory cannot be proven blocked.
    assert job_list.remaining_blocked_by_package({'root', 'not_loaded'}, {'root'}) is False

    external.status = Status.COMPLETED
    assert job_list.remaining_blocked_by_package({'root', 'child'}, {'child'}) is True


def test_get_pending_job_names_in_memory(as_conf):
    """Preview mode resolves pending names from memory, not from the database."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    job_list.graph = networkx.DiGraph()
    job_list.disable_save = True

    done = Job('done', 1, Status.COMPLETED, 0)
    done.section = 'SIM'
    pending = Job('pending', 2, Status.WAITING, 0)
    pending.section = 'SIM'
    other = Job('other', 3, Status.WAITING, 0)
    other.section = 'OTHER'
    for job in (done, pending, other):
        job_list.add_job(job)

    assert job_list.get_pending_job_names(['SIM']) == {'pending'}
    assert job_list.get_pending_job_names(['SIM'], ['pending']) == set()


def test_get_pending_job_names_uses_db(setup_job_list):
    """In a real run the pending names come from the database."""
    _, _, job_list = setup_job_list
    job_list.disable_save = False
    with patch.object(job_list, 'get_jobs_by_section_db', return_value={'job2'}) as mock:
        assert job_list.get_pending_job_names(['SEC1'], ['banned']) == {'job2'}
        mock.assert_called_once_with(['SEC1'], ['banned'], get_only_non_completed=True)


def test_remaining_blocked_by_package_uses_db(setup_job_list):
    """In a real run the blocked check is delegated to the database."""
    _, _, job_list = setup_job_list
    job_list.disable_save = False
    with patch.object(
            job_list.dbmanager, 'remaining_blocked_by_package', return_value=True) as mock:
        assert job_list.remaining_blocked_by_package({'job2'}, {'job1'}) is True
        mock.assert_called_once_with({'job2'}, {'job1'})


@pytest.mark.parametrize(
    'make_exception,seconds',
    [
        (True, True),
        (False, True),
        (True, False),
        (False, False)
    ]
)
def test_retrieve_times(setup_job_list, tmp_path, make_exception, seconds):
    """testing function retrieve_times from job_list."""
    jobs, _, job_list = setup_job_list
    for job in jobs:
        job.status = Status.COMPLETED
        retrieve_data = job_list.retrieve_times(job.status, job.name, job._tmp_path, make_exception=make_exception,
                                                job_times=None, seconds=seconds, job_data_collection=None)
        assert retrieve_data.name == job.name
        assert retrieve_data.status == Status.VALUE_TO_KEY[job.status]


def test_unload_after_confirmed_recovery(setup_job_list):
    """Verify job is unloaded once updated_log > fail_count."""
    jobs, _, job_list = setup_job_list
    job = jobs[0]  # job1, COMPLETED
    job.fail_count = 0
    job.retrials = 0
    job.log_recovery_call_count = 1
    job.updated_log = 1  # Confirmed recovered
    job.packed = False
    job_list.job_package_map = {}
    job_list.unload_finished_jobs()
    assert job.name not in job_list.graph.nodes


@pytest.mark.parametrize(
    "fail_count, expected_status",
    [
        (1, Status.FAILED),
        (0, Status.READY),
    ],
    ids=["retried-in-wrapper", "never-ran"],
)
def test_vertical_wrapper_retry_guard(setup_job_list, as_conf, fail_count, expected_status):
    """Vertical wrapper inner jobs are not retried externally after the wrapper retried them."""
    jobs, _, job_list = setup_job_list
    job = jobs[3]  # job4, originally FAILED
    job.status = Status.FAILED
    job.fail_count = fail_count
    job.retrials = 3
    job.wrapper_type = "vertical"
    job.packed = False
    job.id = 123
    job.section = "TEST"
    as_conf.experiment_data["JOBS"]["TEST"] = {"RETRIALS": "3"}
    # Simulate wrapper is gone
    job_list.job_package_map = {}

    assert job_list._update_failed_jobs(as_conf) is True

    assert job.status == expected_status


@pytest.mark.parametrize(
    'job_id,job_status,wrapper_status,in_map,expected',
    [
        # Wrapper is active — is_wrapper_still_running should return True.
        (100, Status.RUNNING,   Status.RUNNING,   True,  True),
        (100, Status.RUNNING,   Status.SUBMITTED, True,  True),
        (100, Status.RUNNING,   Status.QUEUING,   True,  True),
        # Job id not in map — never returns True regardless of status.
        (100, Status.RUNNING,   None,             False, False),
        # Wrapper finished — should return False even though id is in map.
        (100, Status.COMPLETED, Status.COMPLETED, True,  False),
        (100, Status.FAILED,    Status.FAILED,    True,  False),
    ],
    ids=[
        'running-in-map',
        'submitted-in-map',
        'queuing-in-map',
        'not-in-map',
        'wrapper-completed',
        'wrapper-failed',
    ],
)
def test_is_wrapper_still_running(
    fake_job_list,
    mocker,
    job_id: int,
    job_status: Status,
    wrapper_status: Status,
    in_map: bool,
    expected: bool,
) -> None:
    """is_wrapper_still_running must return True only when the wrapper is still active.

    :param fake_job_list: Minimal JobList fixture.
    :param mocker: pytest-mock mocker fixture.
    :param job_id: Numeric job id.
    :param job_status: Status of the inner job.
    :param wrapper_status: Status of the wrapper job in ``job_package_map``.
    :param in_map: Whether to place the wrapper in ``job_package_map``.
    :param expected: Expected return value.
    """
    inner_job = Job('a000_20000101_fc0_1_SIM', job_id, job_status, 0)
    if in_map:
        wrapper_job = mocker.MagicMock()
        wrapper_job.status = wrapper_status
        fake_job_list.job_package_map[job_id] = wrapper_job
    assert fake_job_list.is_wrapper_still_running(inner_job) is expected


def test_save_wrappers_casts_id_to_int(fake_job_list, mocker) -> None:
    """save_wrappers must store the job id as an ``int`` in ``job_package_map``.

    Slurm platform returns job ids as strings.  If ``save_wrappers`` stored
    them without casting, ``is_wrapper_still_running`` (which looks up by the
    *inner* job's id, also an int after parsing) would silently miss the entry.

    :param fake_job_list: Minimal JobList fixture.
    :param mocker: pytest-mock mocker fixture.
    """
    as_conf = mocker.MagicMock()


    job = Job('a000_20000101_fc0_1_SIM', '999', Status.SUBMITTED, 0)
    package = mocker.MagicMock(spec=JobPackageThread)
    package.is_wrapped = True
    package.jobs = [job]
    package.name = 'wrapper_1'
    package._wallclock = '00:30'
    package.platform = FakePlatform()
    package.sections = "bla"
    package.method = "bla"
    package.wrapper_type = "bla"
    package._num_processors = 1



    submitted_scripts = {'section': {'pkg': package}}
    fake_job_list.save_wrappers(submitted_scripts, as_conf)

    # Key must be int (999), not string ('999'), so that subsequent id-based
    # lookups with integer job ids work correctly.
    assert 999 in fake_job_list.job_package_map, (
        "save_wrappers did not cast job id to int; "
        f"map keys: {list(fake_job_list.job_package_map.keys())}"
    )
    assert '999' not in fake_job_list.job_package_map


@pytest.mark.parametrize(
    "parent_statuses,accepted_statuses,expected",
    [
        ([], "COMPLETED", True),
        ([Status.COMPLETED], "COMPLETED", True),
        ([Status.COMPLETED, Status.COMPLETED], "COMPLETED", True),
        ([Status.COMPLETED, Status.SKIPPED], "COMPLETED", False),
        ([Status.COMPLETED, Status.SKIPPED], "SUCCEEDED", True),
        ([Status.FAILED], "COMPLETED", False),
        ([Status.FAILED, Status.COMPLETED], "COMPLETED", False),
        ([Status.FAILED], "FINISHED", True),
        ([Status.FAILED], "FAILED,COMPLETED", True),
        ([Status.SKIPPED], "COMPLETED,FAILED", False),
        ([Status.RUNNING], "RUNNING", True),
        ([Status.COMPLETED], "RUNNING", False),
        ([Status.COMPLETED], "RUNNING,SUCCEEDED", True),
        ([Status.SKIPPED], "RUNNING", False),
        ([Status.SKIPPED], "RUNNING,SUCCEEDED", True),
        ([Status.FAILED], "RUNNING", False),
        ([Status.FAILED], "RUNNING,SUCCEEDED", False),
        ([Status.QUEUING], "RUNNING", False),
        ([Status.READY], "RUNNING", False),
        ([Status.QUEUING], "QUEUING", True),
        ([Status.COMPLETED], "QUEUING", False),
        ([Status.COMPLETED], "QUEUING,SUCCEEDED", True),
        ([Status.RUNNING], "QUEUING", False),
        ([Status.FAILED], "FAILED", True),
        ([Status.COMPLETED], "FAILED", False),
        ([Status.COMPLETED], "FAILED,SUCCEEDED", True),
        ([Status.RUNNING], "RUNNING,FAILED", True),
        ([Status.FAILED], "RUNNING,FAILED", True),
        ([Status.COMPLETED], "RUNNING,FAILED", False),
    ],
    ids=[
        "no_parents",
        "all_completed",
        "all_completed_multiple",
        "completed_and_skipped_block_strict",
        "completed_and_skipped_meet_succeeded",
        "single_failed_strict",
        "mixed_failed_strict",
        "failed_parent_meets_finished",
        "failed_parent_meets_failed_or_completed",
        "skipped_parent_blocks_failed_or_completed",
        "running_parent_strict",
        "completed_parent_blocks_strict_running",
        "completed_parent_meets_relaxed_running",
        "skipped_parent_blocks_strict_running",
        "skipped_parent_meets_relaxed_running",
        "failed_parent_blocks_strict_running",
        "failed_parent_blocks_relaxed_running",
        "queuing_parent_blocks_running",
        "ready_parent_blocks_running",
        "queuing_parent_strict",
        "completed_parent_blocks_strict_queuing",
        "completed_parent_meets_relaxed_queuing",
        "running_parent_blocks_queuing",
        "failed_parent_meets_failed",
        "completed_parent_blocks_strict_failed",
        "completed_parent_meets_failed_or_succeeded",
        "running_parent_meets_running_or_failed",
        "failed_parent_meets_running_or_failed",
        "completed_parent_blocks_running_or_failed",
    ]
)
def test_update_waiting_and_delayed_jobs(
    as_conf,
    tmp_path,
    parent_statuses: Any,
    accepted_statuses: str,
    expected: bool,
) -> None:
    """Test _update_waiting_and_delayed_jobs with different parent/edge combinations."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job_list.graph = networkx.DiGraph()
    child = Job("child", 99, Status.WAITING, 0)
    job_list.add_job(child)

    for i, status in enumerate(parent_statuses):
        parent = Job(f"parent{i}", i, status, 0)
        job_list.add_job(parent)
        job_list.graph.add_edge(
            parent.name, child.name, accepted_statuses=accepted_statuses
        )

    job_list.fill_parents_children()
    job_list._update_waiting_and_delayed_jobs()

    if expected:
        assert child.status == Status.READY
    else:
        assert child.status == Status.WAITING


@pytest.mark.parametrize(
    "parents,expected",
    [
        pytest.param(
            [("COMPLETED", "COMPLETED"), ("RUNNING", "RUNNING")],
            True,
            id="all_conditions_met",
        ),
        pytest.param(
            [("COMPLETED", "COMPLETED"), ("QUEUING", "RUNNING")],
            False,
            id="one_condition_not_met",
        ),
        pytest.param(
            [("RUNNING", "RUNNING"), ("FAILED", "FAILED")],
            True,
            id="running_and_failed_edges_met",
        ),
        pytest.param(
            [("RUNNING", "RUNNING"), ("FAILED", "COMPLETED")],
            False,
            id="failed_parent_blocks_completed_edge",
        ),
        pytest.param(
            [("COMPLETED", "RUNNING,SUCCEEDED"), ("SKIPPED", "QUEUING,SUCCEEDED")],
            True,
            id="relaxed_completed_and_skipped_satisfy",
        ),
        pytest.param(
            [("COMPLETED", "RUNNING,SUCCEEDED"), ("SKIPPED", "QUEUING")],
            False,
            id="strict_edge_not_met_blocks",
        ),
        pytest.param(
            [("COMPLETED", "COMPLETED"), ("SKIPPED", "COMPLETED")],
            False,
            id="skipped_parent_blocks_strict_completed",
        ),
        pytest.param(
            [("COMPLETED", "SUCCEEDED"), ("SKIPPED", "SUCCEEDED")],
            True,
            id="succeeded_edge_accepts_both_success_endings",
        ),
    ],
)
def test_update_waiting_and_delayed_jobs_mixed_conditions(as_conf, tmp_path, parents, expected):
    """A job starts only when every parent satisfies its own edge condition."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job_list.graph = networkx.DiGraph()
    child = Job("child", 99, Status.WAITING, 0)
    job_list.add_job(child)

    for i, (status, accepted_statuses) in enumerate(parents):
        parent = Job(f"parent{i}", i, getattr(Status, status), 0)
        job_list.add_job(parent)
        job_list.graph.add_edge(
            parent.name, child.name, accepted_statuses=accepted_statuses
        )

    job_list.fill_parents_children()
    job_list._update_waiting_and_delayed_jobs()

    assert child.status == (Status.READY if expected else Status.WAITING)


def test_recover_last_data_on_old_schema(tmp_path, as_conf):
    """recover_last_data migrates and queries an old-schema database without crashing."""
    db_dir = tmp_path / "metadata" / "data"
    db_dir.mkdir(parents=True, exist_ok=True)
    db_file = db_dir / "job_data_a000.db"
    engine = create_engine(f"sqlite:///{db_file}")
    old_job_data_table.create(engine)
    old_experiment_run_table.create(engine)
    engine.dispose()

    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job_list.add_job(Job("test_job", "1", Status.COMPLETED, 0))

    job_list.recover_last_data()


def test_recover_logs_skips_jobs_without_valid_id_or_submit_time(as_conf, mocker):
    """Jobs without a valid scheduler id or submit time are not handed to log recovery."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    invalid = Job("bad_job", None, Status.COMPLETED, 0)
    valid = Job("good_job", "42", Status.FAILED, 0)
    valid.submit_time_timestamp = "20200101000000"
    for job in (invalid, valid):
        job_list.add_job(job)

    mocked_recover_log = mocker.patch.object(Job, "recover_log", return_value=None)
    mocked_save = mocker.patch.object(job_list, "save_jobs")

    assert job_list.recover_logs() is True

    assert invalid.updated_log == invalid.fail_count + 1
    assert valid.updated_log == 0
    assert mocked_recover_log.call_count == 1
    mocked_save.assert_called_once()


class _RecoveryPlatform:
    """Minimal platform stand-in for the ``recover_logs`` wake logic."""

    def __init__(self, work_event, recovery_queue):
        self.work_event = work_event
        self.recovery_queue = recovery_queue
        self.keep_alive_timeout = 60
        self.serial_platform = self


def _recovery_platform(mocker, *, recovery_queue=True):
    """Build a fake platform with the attributes used by ``recover_logs``."""
    return _RecoveryPlatform(
        work_event=mocker.Mock(),
        recovery_queue=mocker.Mock() if recovery_queue else None,
    )


@pytest.mark.parametrize(
    "platform_config,has_recovery_queue,expected_wake",
    [
        ({}, True, True),
        ({"DISABLE_RECOVERY_THREADS": True}, True, False),
        ({}, False, False),
    ],
    ids=["enabled", "disabled", "no-queue"],
)
def test_recover_logs_wakes_only_platforms_with_recovery_threads(
    as_conf, mocker, platform_config, has_recovery_queue, expected_wake
):
    """Persisted jobs wake the separate recovery process only when it can be used."""
    platform_name = "platform"
    as_conf.experiment_data["PLATFORMS"] = {platform_name: platform_config}
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory(), disable_save=True)
    job_list.dbmanager = mocker.Mock()
    job_list.dbmanager.select_finished_jobs_needing_log_recovery.return_value = [
        {"name": "job", "platform_name": platform_name},
    ]
    platform = _recovery_platform(mocker, recovery_queue=has_recovery_queue)
    job = Job("job", "42", Status.COMPLETED, 0)
    job.submit_time_timestamp = "20200101000000"
    job.platform = platform
    job.platform_name = platform_name
    job_list.graph.add_node("job", job=job)

    mocker.patch.object(job_list, "_add_job_node_with_platform")
    mocker.patch.object(Job, "recover_log")

    assert job_list.recover_logs(from_db=True) is True

    if expected_wake:
        platform.work_event.set.assert_called_once()
    else:
        platform.work_event.set.assert_not_called()


def test_recover_logs_does_not_wake_disabled_platform(as_conf, mocker):
    """A disabled platform is not woken when another platform is enabled."""
    as_conf.experiment_data["PLATFORMS"] = {
        "enabled": {},
        "disabled": {"DISABLE_RECOVERY_THREADS": True},
    }
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory(), disable_save=True)
    job_list.dbmanager = mocker.Mock()
    job_list.dbmanager.select_finished_jobs_needing_log_recovery.return_value = [
        {"name": "job_enabled", "platform_name": "enabled"},
        {"name": "job_disabled", "platform_name": "disabled"},
    ]
    enabled_platform = _recovery_platform(mocker)
    disabled_platform = _recovery_platform(mocker)

    for name, platform, platform_name in (
        ("job_enabled", enabled_platform, "enabled"),
        ("job_disabled", disabled_platform, "disabled"),
    ):
        job = Job(name, "42", Status.COMPLETED, 0)
        job.submit_time_timestamp = "20200101000000"
        job.platform = platform
        job.platform_name = platform_name
        job_list.graph.add_node(name, job=job)

    mocker.patch.object(job_list, "_add_job_node_with_platform")
    mocker.patch.object(Job, "recover_log")

    assert job_list.recover_logs(from_db=True) is True

    enabled_platform.work_event.set.assert_called_once()
    disabled_platform.work_event.set.assert_not_called()


def test_recover_last_data_restores_and_marks_finished_jobs(as_conf, mocker):
    """recover_last_data leaves meaningful jobs untouched and restores/marks the rest."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    meaningful = Job("meaningful", "5", Status.COMPLETED, 0)
    meaningful.submit_time_timestamp = "20200101000000"
    meaningful.updated_log = 0
    lost = Job("lost", None, Status.FAILED, 0)
    job_list.add_job(meaningful)
    job_list.add_job(lost)

    mocked_history = mocker.patch("autosubmit.job.job_list.ExperimentHistory")
    mocked_history.return_value.manager.get_jobs_data_last_row.return_value = {
        lost.name: {"job_id": 7, "out": "out.log", "err": "err.log", "submit": 1600000000},
    }

    job_list.recover_last_data([meaningful, lost])

    assert meaningful.id == "5"
    assert meaningful.updated_log == 0
    assert lost.id == 7
    assert lost.local_logs == ("out.log", "err.log")
    assert lost.has_valid_submit_time()
    assert lost.updated_log == lost.fail_count + 1


def _mock_platform(mocker, connected: bool = True, name: str = "pl"):
    platform = mocker.MagicMock()
    platform.name = name
    platform.connected = connected
    platform.serial_platform = platform
    return platform


def test_update_from_file_applies_case_insensitive_changes(as_conf, mocker, tmp_path):
    """update_from_file parses job names and statuses case-insensitively and archives the file."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    job = Job("MyJob", "1", Status.WAITING, 0)
    job_list.add_job(job)
    update_path = tmp_path / "updated_list_a000.txt"
    job_list._update_file_path = update_path
    update_path.write_text("myjob COMPLETED\n", encoding="utf-8")
    mocked_change = mocker.patch("autosubmit.job.job_list.change_jobs_status")

    assert job_list.update_from_file() is True
    assert mocked_change.call_args.args[0] == [(job, Status.COMPLETED)]
    assert not update_path.exists()
    assert list(tmp_path.glob("updated_list_a000.txt_*"))


@pytest.mark.parametrize(
    "line, expected_status",
    [
        ("job1 RUNNING", Status.WAITING),  # active targets are rejected
        ("job1 BOGUS", Status.WAITING),  # unknown status is skipped
        ("ghost COMPLETED", None),  # unknown job is skipped
    ],
    ids=["active-target-rejected", "unknown-status", "unknown-job"],
)
def test_update_from_file_skips_invalid_entries(as_conf, mocker, tmp_path, line, expected_status):
    """update_from_file warns and skips entries it cannot apply."""
    mocker.patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path))
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    job = Job("job1", "1", Status.WAITING, 0)
    job_list.add_job(job)
    update_path = tmp_path / "updated_list_a000.txt"
    job_list._update_file_path = update_path
    update_path.write_text(f"{line}\n", encoding="utf-8")

    assert job_list.update_from_file(store_change=False) is True
    if expected_status is not None:
        assert job.status == expected_status
    else:
        assert job.status == Status.WAITING


@pytest.mark.parametrize(
    "store_change, connected, expected_status, cancel_expected",
    [
        (True, True, Status.COMPLETED, True),
        (True, False, Status.RUNNING, False),
        (False, True, Status.COMPLETED, False),
        (False, False, Status.RUNNING, False),
    ],
    ids=[
        "persist-connected",
        "persist-not-connected",
        "dry-run-connected",
        "dry-run-not-connected",
    ],
)
def test_update_from_file_handles_active_job_by_connection(
    as_conf, mocker, tmp_path, store_change, connected, expected_status, cancel_expected
):
    """Active jobs are cancelled only when persisting and their platform is reachable."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    platform = _mock_platform(mocker, connected=connected)
    active = Job("job_active", "77", Status.RUNNING, 0)
    active.platform = platform
    job_list.add_job(active)
    update_path = tmp_path / "updated_list_a000.txt"
    job_list._update_file_path = update_path
    update_path.write_text("job_active COMPLETED\n", encoding="utf-8")

    assert job_list.update_from_file(store_change=store_change) is True
    assert active.status == expected_status
    if cancel_expected:
        platform.cancel_jobs.assert_called_once_with(["77"])
    else:
        platform.cancel_jobs.assert_not_called()


def test_update_from_file_applies_change_to_job_stored_only_in_database(as_conf, mocker, tmp_path):
    """update_from_file resolves jobs absent from memory against the database, resets the
    per-attempt state for re-runnable targets and does not load them into the graph."""
    mocker.patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path))
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    stored = Job("a000_STOREDJOB", 9, Status.COMPLETED, 0)
    stored.checkpoint_attempt = 3
    job_list.dbmanager.save_jobs([stored])
    update_path = tmp_path / "updated_list_a000.txt"
    job_list._update_file_path = update_path
    update_path.write_text("a000_STOREDJOB WAITING\n", encoding="utf-8")

    assert job_list.update_from_file() is True

    row = job_list.dbmanager.load_job_by_name("a000_STOREDJOB")
    assert row["status"] == "WAITING"
    assert row["id"] is None
    assert row["fail_count"] == 0
    assert row["updated_log"] == 0
    assert row["checkpoint_attempt"] == 4
    assert job_list.get_job_by_name("a000_STOREDJOB") is None
    assert not update_path.exists()


@pytest.mark.parametrize(
    "line, expected",
    [
        ("", None),
        ("   \n", None),
        ("# a comment", None),
        ("   # indented comment", None),
        ("job1", None),
        ("job1 COMPLETED trailing", ("job1", "COMPLETED")),
        ("myjob waiting", ("myjob", "WAITING")),
    ],
    ids=["blank", "whitespace", "comment", "indented-comment", "missing-status",
         "extra-tokens", "keeps-name-case"],
)
def test_parse_update_line(line, expected):
    """_parse_update_line strips, uppercases the status and ignores blank/comment/malformed lines."""
    assert JobList._parse_update_line(line, "updated_list_a000.txt") == expected


@pytest.mark.parametrize(
    "memory_job, db_node, lookup_name, expected_name, expected_from_db",
    [
        pytest.param(Job("MEM", 1, Status.WAITING, 0), None, "MEM", "MEM", False,
                     id="in-memory-first"),
        pytest.param(None, Job("ONLYDB", 9, Status.COMPLETED, 0).__getstate__(),
                     "ONLYDB", "ONLYDB", True, id="from-database"),
        pytest.param(None, None, "GHOST", None, False, id="unknown-everywhere"),
    ],
)
def test_resolve_update_job(as_conf, mocker, memory_job, db_node, lookup_name,
                            expected_name, expected_from_db):
    """_resolve_update_job checks memory first, then the database, and yields None when unknown."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    index = {memory_job.name.upper(): memory_job} if memory_job else {}
    mocked_db = mocker.patch.object(job_list.dbmanager, "load_job_by_name", return_value=db_node)

    job, from_db = job_list._resolve_update_job(lookup_name, index)

    assert from_db is expected_from_db
    if expected_name is None:
        assert job is None
    elif memory_job is not None:
        assert job is memory_job
        mocked_db.assert_not_called()
    else:
        assert job is not None
        assert job.name == expected_name
        assert job.status == Status.COMPLETED


def test_resolve_update_job_falls_back_to_case_insensitive(as_conf):
    """A database-only job resolves when the update file uses a different case."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job_list.dbmanager.create_table(JobsTable.name)
    job_list.dbmanager.upsert_many(
        JobsTable.name,
        [{"name": "a000_20000101_fc0_SIM", "status": "COMPLETED", "fail_count": 0}],
        ["name"],
    )

    job, from_db = job_list._resolve_update_job("a000_20000101_FC0_SIM", {})

    assert from_db is True
    assert job is not None
    assert job.name == "a000_20000101_fc0_SIM"


def test_persist_unloaded_job_changes_splits_reset_and_edge_updates(as_conf, mocker):
    """Unloaded changes are saved with reset counters for re-runnable targets and reconcile
    the DB edges of final targets, keeping everything else untouched."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    mocked_save = mocker.patch.object(job_list.dbmanager, "save_jobs")
    mocked_edges = mocker.patch.object(job_list.dbmanager, "update_outgoing_edges_satisfied")
    mocked_reset = mocker.patch.object(job_list.dbmanager, "reset_outgoing_edges_satisfied")
    rerunnable = Job("RERUN", None, Status.READY, 0)
    final = Job("DONE", 5, Status.COMPLETED, 0)
    other = Job("UNKNOWN_STATE", None, Status.UNKNOWN, 0)
    pairs = [(rerunnable, Status.READY), (final, Status.COMPLETED), (other, Status.UNKNOWN)]

    job_list._persist_unloaded_job_changes(pairs)

    mocked_save.assert_has_calls([
        mocker.call([rerunnable], reset_log_counters=True),
        mocker.call([final, other], reset_log_counters=False),
    ])
    mocked_reset.assert_has_calls([
        mocker.call("RERUN"),
        mocker.call("UNKNOWN_STATE"),
    ])
    mocked_edges.assert_called_once_with("DONE", "COMPLETED", 0)


def test_persist_unloaded_job_changes_skipped_when_saving_disabled(as_conf, mocker):
    """Unloaded changes are not persisted when saving is disabled."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    mocked_save = mocker.patch.object(job_list.dbmanager, "save_jobs")
    mocked_edges = mocker.patch.object(job_list.dbmanager, "update_outgoing_edges_satisfied")

    job_list._persist_unloaded_job_changes([(Job("X", None, Status.COMPLETED, 0), Status.COMPLETED)])

    mocked_save.assert_not_called()
    mocked_edges.assert_not_called()


def test_refresh_checkpoint_steps_uses_parent_checkpoint_files(as_conf, mocker):
    """The parent checkpoint counter advances by checking its own checkpoint files."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    parent = Job("parent", 1, Status.RUNNING, 0)
    parent.max_checkpoint_step = 3
    parent.current_checkpoint_step = 0
    platform = mocker.MagicMock()
    platform.connected = True
    platform.serial_platform = platform
    platform.check_file_exists.side_effect = lambda name, **_: name in {
        "parent_CHECKPOINT_0_1", "parent_CHECKPOINT_0_2"
    }
    parent.platform = platform
    job_list.graph.add_node(parent.name, job=parent)

    assert job_list._refresh_checkpoint_steps() is True
    assert parent.current_checkpoint_step == 2
    assert platform.check_file_exists.call_args_list[0].args[0] == "parent_CHECKPOINT_0_1"

    assert job_list._refresh_checkpoint_steps() is False


def test_refresh_checkpoint_steps_warns_once_per_job_attempt(as_conf, mocker):
    """Repeated polling errors log one warning per job and no debug spam for the same attempt."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    platform = mocker.MagicMock()
    platform.connected = True
    platform.serial_platform = platform
    platform.check_file_exists.side_effect = RuntimeError("node flaky")
    parents = [Job(name, job_id, Status.RUNNING, 0) for job_id, name in [(1, "parent"), (2, "parent2")]]
    for parent in parents:
        parent.checkpoint_attempt = 1
        parent.max_checkpoint_step = 2
        parent.platform = platform
        job_list.graph.add_node(parent.name, job=parent)
    warning = mocker.patch("autosubmit.job.job_list.Log.warning")
    debug = mocker.patch("autosubmit.job.job_list.Log.debug")

    job_list._refresh_checkpoint_steps()
    job_list._refresh_checkpoint_steps()

    assert warning.call_count == 2
    assert {call.args[0] for call in warning.call_args_list} == {
        "Could not refresh the checkpoint step of job 'parent': node flaky",
        "Could not refresh the checkpoint step of job 'parent2': node flaky",
    }
    assert all(parent.current_checkpoint_step == 0 for parent in parents)
    debug.assert_not_called()


def test_refresh_checkpoint_steps_rearms_warning_after_success_and_new_attempt(as_conf, mocker):
    """A successful poll or a new attempt allows a future error to warn again."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    parent = Job("parent", 1, Status.RUNNING, 0)
    parent.checkpoint_attempt = 1
    parent.max_checkpoint_step = 2
    platform = mocker.MagicMock()
    platform.connected = True
    platform.serial_platform = platform
    parent.platform = platform
    job_list.graph.add_node(parent.name, job=parent)
    warning = mocker.patch("autosubmit.job.job_list.Log.warning")

    platform.check_file_exists.side_effect = RuntimeError("node flaky")
    job_list._refresh_checkpoint_steps()
    platform.check_file_exists.side_effect = None
    platform.check_file_exists.return_value = False
    job_list._refresh_checkpoint_steps()
    platform.check_file_exists.side_effect = RuntimeError("node flaky")
    job_list._refresh_checkpoint_steps()
    assert warning.call_count == 2

    parent.checkpoint_attempt = 2
    job_list._refresh_checkpoint_steps()
    assert warning.call_count == 3


@pytest.mark.parametrize(
    "edges",
    [
        None,
        [{"e_from": "parent", "e_to": "missing_child", "from_step": 3,
          "accepted_statuses": "RUNNING"}],
    ],
    ids=["from-graph", "from-raw-edges-with-unloaded-child"],
)
def test_recompute_checkpoint_limits(as_conf, edges):
    """max_checkpoint_step is derived from outgoing edges, including edges to unloaded children."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    parent = Job("parent", 1, Status.RUNNING, 0)
    child = Job("child", 2, Status.WAITING, 0)
    job_list.graph.add_node(parent.name, job=parent)
    if edges is None:
        job_list.graph.add_node(child.name, job=child)
        job_list.graph.add_edge(parent.name, child.name, accepted_statuses="RUNNING", from_step=3)
    parent.max_checkpoint_step = None

    job_list._recompute_checkpoint_limits(edges)

    assert parent.max_checkpoint_step == 3
    if edges is None:
        assert child.max_checkpoint_step == 0


def test_retry_resets_parent_checkpoint_step(as_conf):
    """A retried parent starts its checkpoint counter from zero again."""
    as_conf.experiment_data["JOBS"] = {"SIM": {}}
    as_conf.experiment_data["CONFIG"] = {"RETRIALS": "1", "DELAY_RETRY_TIME": "0"}
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    parent = Job("parent", 1, Status.FAILED, 0)
    parent.section = "SIM"
    parent.fail_count = 0
    parent.retrials = 1
    parent.current_checkpoint_step = 2
    parent.max_checkpoint_step = 2
    child = Job("child", 2, Status.WAITING, 0)
    for item in (parent, child):
        job_list.add_job(item)
    job_list._add_edge_and_parent({
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": "RUNNING", "from_step": 1, "is_satisfied": True,
    })
    job_list.save_edges()
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    job_list._update_failed_jobs(as_conf)

    assert parent.current_checkpoint_step == 0
    assert parent.checkpoint_attempt == 1
    assert job_list.graph.edges["parent", "child"]["is_satisfied"] is False
    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is False


def test_reset_outgoing_edges_satisfied_updates_edges(as_conf):
    """Resetting a parent clears the stored and in-memory outgoing edge flags."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    parent = Job("parent", 1, Status.FAILED, 0)
    child = Job("child", 2, Status.WAITING, 0)
    for item in (parent, child):
        job_list.add_job(item)
    job_list._add_edge_and_parent({
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": DEFAULT_START_CONDITION, "from_step": 0, "is_satisfied": True,
    })
    job_list.save_edges()
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    job_list.reset_outgoing_edges_satisfied("absent")
    job_list.reset_outgoing_edges_satisfied(child.name)
    assert job_list.graph.edges["parent", "child"]["is_satisfied"] is True

    job_list.reset_outgoing_edges_satisfied(parent.name)

    assert job_list.graph.edges["parent", "child"]["is_satisfied"] is False
    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is False


def test_reset_outgoing_edges_satisfied_is_noop_when_disabled(as_conf):
    """Resetting outgoing edges is a no-op when saving is disabled."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    parent = Job("parent", 1, Status.FAILED, 0)
    child = Job("child", 2, Status.WAITING, 0)
    for item in (parent, child):
        job_list.add_job(item)
    job_list._add_edge_and_parent({
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": DEFAULT_START_CONDITION, "from_step": 0, "is_satisfied": True,
    })

    job_list.reset_outgoing_edges_satisfied(parent.name)

    assert job_list.graph.edges["parent", "child"]["is_satisfied"] is True


@pytest.mark.parametrize("from_set_status", [False, True], ids=["update-list", "set-status"])
def test_update_list_dry_run_does_not_write_edges(as_conf, from_set_status):
    """persist_edges=False must not touch the edge satisfaction tables."""
    as_conf.experiment_data["JOBS"] = {"SIM": {}}
    as_conf.experiment_data["CONFIG"] = {"RETRIALS": "0"}
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    for name, status in (("done", Status.COMPLETED), ("running", Status.RUNNING)):
        job = Job(name, name, status, 0)
        job.section = "SIM"
        job_list.add_job(job)
    job_list.dbmanager.save_edges([
        {
            "e_from": "done", "e_to": "final_child",
            "accepted_statuses": DEFAULT_START_CONDITION, "from_step": 0, "is_satisfied": False,
        },
        {
            "e_from": "running", "e_to": "running_child",
            "accepted_statuses": "RUNNING", "from_step": 0, "is_satisfied": False,
        },
    ])
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    job_list.update_list(as_conf, from_set_status=from_set_status, persist_edges=False)

    for parent_name in ("done", "running"):
        edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": parent_name})[0]
        assert dict(edge)["is_satisfied"] is False


@pytest.mark.parametrize(
    "status, accepted_statuses, expected_satisfied",
    [
        (Status.COMPLETED, DEFAULT_START_CONDITION, True),
        (Status.SKIPPED, DEFAULT_START_CONDITION, True),
        (Status.FAILED, "FINISHED", True),
        (Status.FAILED, "COMPLETED", False),
    ],
    ids=["completed", "skipped", "failed-accepted", "failed-not-accepted"],
)
def test_update_list_reconciles_final_job_with_unloaded_children(
        as_conf, status, accepted_statuses, expected_satisfied
):
    """A final job reconciles its DB edges by the edge condition with unloaded children."""
    as_conf.experiment_data["JOBS"]["SIM"] = {}
    as_conf.experiment_data["CONFIG"] = {"RETRIALS": "0"}
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job = Job("parent", 1, status, 0)
    job.section = "SIM"
    job_list.graph.add_node(job.name, job=job)
    job_list.dbmanager.save_edges([{
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": accepted_statuses, "from_step": 0, "is_satisfied": False,
    }])
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    job_list.update_list(as_conf, store_change=False, from_set_status=True)

    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is expected_satisfied


def test_refresh_reconciles_running_job_with_unloaded_children(as_conf):
    """A RUNNING parent persists its checkpoint step early even with unloaded children."""
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job = Job("parent", 1, Status.RUNNING, 0)
    job.current_checkpoint_step = 1
    job_list.graph.add_node(job.name, job=job)
    job_list.dbmanager.save_edges([{
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": "RUNNING", "from_step": 1, "is_satisfied": False,
    }])
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    job_list._refresh_checkpoint_steps()

    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is True


def test_failed_checkpoint_step_waits_for_update_list(as_conf, mocker):
    """A FAILED parent checkpoint step is persisted only by the update_list reconciliation."""
    as_conf.experiment_data["JOBS"]["SIM"] = {}
    as_conf.experiment_data["CONFIG"] = {"RETRIALS": "0"}
    job_list = JobList("a000", as_conf, YAMLParserFactory())
    job = Job("parent", 1, Status.FAILED, 0)
    job.section = "SIM"
    job.max_checkpoint_step = 1
    platform = mocker.MagicMock()
    platform.connected = True
    platform.check_file_exists.return_value = True
    job.platform = platform
    job_list.graph.add_node(job.name, job=job)
    job_list.dbmanager.save_edges([{
        "e_from": "parent", "e_to": "child",
        "accepted_statuses": "FAILED", "from_step": 1, "is_satisfied": False,
    }])
    structure = job_list.dbmanager.table_registry.get(ExperimentStructureTable.name)

    assert job_list._refresh_checkpoint_steps() is True
    assert job.current_checkpoint_step == 1
    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is False

    job_list.update_list(as_conf, store_change=False, from_set_status=False)

    edge = job_list.dbmanager.select_where_with_columns(structure, {"e_from": "parent"})[0]
    assert dict(edge)["is_satisfied"] is True


def test_update_from_file_returns_false_without_update_file(as_conf, tmp_path):
    """update_from_file returns False and changes nothing when no update file exists."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    job_list._update_file_path = tmp_path / "updated_list_a000.txt"

    assert job_list.update_from_file() is False


@pytest.mark.parametrize("store_change, file_kept", [(False, True), (True, False)])
def test_update_from_file_store_change_controls_archiving(as_conf, tmp_path, store_change, file_kept):
    """store_change controls whether the update file is archived after processing."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    job = Job("job1", "1", Status.WAITING, 0)
    job_list.add_job(job)
    update_path = tmp_path / "updated_list_a000.txt"
    job_list._update_file_path = update_path
    update_path.write_text("job1 COMPLETED\n", encoding="utf-8")

    assert job_list.update_from_file(store_change=store_change) is True
    assert job.status == Status.COMPLETED
    assert update_path.exists() is file_kept
    assert bool(list(tmp_path.glob("updated_list_a000.txt_*"))) is not file_kept


def test_collect_update_changes_ignores_unchanged_targets(as_conf, mocker):
    """Lines targeting the job's current status are ignored, producing no change."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    update_path = mocker.MagicMock()
    update_path.name = "updated_list_a000.txt"
    job_list._update_file_path = update_path
    stored = Job("DUP", 5, Status.COMPLETED, 0)
    mocker.patch.object(job_list.dbmanager, "load_job_by_name", return_value=stored.__getstate__())

    pairs, unloaded_pairs = job_list._collect_update_changes(["DUP COMPLETED"])

    assert pairs == []
    assert unloaded_pairs == []


def test_collect_update_changes_duplicate_lines_last_wins(as_conf, mocker):
    """When a job appears more than once only the last line is applied."""
    job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
    update_path = mocker.MagicMock()
    update_path.name = "updated_list_a000.txt"
    job_list._update_file_path = update_path
    stored = Job("DUP", 5, Status.WAITING, 0)
    mocker.patch.object(job_list.dbmanager, "load_job_by_name", return_value=stored.__getstate__())

    pairs, unloaded_pairs = job_list._collect_update_changes(
        ["DUP COMPLETED", "dup WAITING", "DUP FAILED"]
    )

    assert pairs == []
    assert len(unloaded_pairs) == 1
    assert unloaded_pairs[0][0] is not None
    assert unloaded_pairs[0][1] == Status.FAILED


@pytest.fixture
def failed_job(as_conf):
    """Build a FAILED job in a real JobList with optional graph parent edges."""
    def _build(delay_retry_time="0", fail_count=0, retrials=4, parents=None):
        as_conf.experiment_data["JOBS"] = {"SIM": {}}
        as_conf.experiment_data["CONFIG"] = {
            "RETRIALS": str(retrials),
            "DELAY_RETRY_TIME": delay_retry_time,
        }
        job = Job("t000_SIM", "1", Status.FAILED, 0)
        job.section = "SIM"
        job.fail_count = fail_count
        job_list = JobList("a000", as_conf, YAMLParserFactory(), disable_save=True)
        job_list.add_job(job)
        for index, (parent_status, accepted_statuses, from_step, parent_step) in enumerate(parents or []):
            parent = Job(f"t000_INI_{index}", "2", parent_status, 0)
            parent.section = "SIM"
            parent.current_checkpoint_step = parent_step
            job_list.add_job(parent)
            job_list._add_edge_and_parent({
                "e_from": parent.name,
                "e_to": job.name,
                "accepted_statuses": accepted_statuses,
                "from_step": from_step,
                "is_satisfied": False,
            })
        return job_list, as_conf, job

    return _build


@pytest.mark.parametrize(
    "delay_retry_time, expected",
    [
        ("11", [11, 11, 11, 11]),    
        ("+11", [11, 22, 33, 44]),
        ("*11", [11, 110, 1100, 11000]),
        ("+5", [5, 10, 15, 20]),
        ("*2", [2, 20, 200, 2000]),
    ],
    ids=["constant", "linear", "exponential", "linear_single_digit", "exponential_single_digit"],
)
def test_delay_retry_time_matches_documented_sequence(
        failed_job, mocker, delay_retry_time, expected
):
    """DELAY_RETRY_TIME must produce the sequences documented in the configuration reference."""
    fixed_now = datetime.datetime(2020, 1, 1)

    class FrozenDatetime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now

    mocker.patch(
        "autosubmit.job.job_list.datetime",
        SimpleNamespace(datetime=FrozenDatetime, timedelta=datetime.timedelta),
    )
    job_list, as_conf, job = failed_job(delay_retry_time, retrials=len(expected) + 1)
    delays = []
    for _ in expected:
        job.status = Status.FAILED
        job_list._update_failed_jobs(as_conf)
        delays.append(round((job.delay_end - fixed_now).total_seconds()))
    assert delays == expected


def test_zero_delay_sets_job_to_ready(failed_job):
    """A job with no delay configured is retried immediately."""
    job_list, as_conf, job = failed_job("0")
    assert job_list._update_failed_jobs(as_conf) is True
    assert job.status == Status.READY
    assert job.id is None


@pytest.mark.parametrize(
    "parent_status, accepted_statuses, from_step, parent_step, expected_status",
    [
        (Status.SKIPPED, DEFAULT_START_CONDITION, 0, 0, Status.READY),
        (Status.FAILED, "FINISHED", 0, 0, Status.READY),
        (Status.FAILED, DEFAULT_START_CONDITION, 0, 0, Status.WAITING),
        (Status.RUNNING, "RUNNING", 1, 0, Status.WAITING),
        (Status.RUNNING, "RUNNING", 1, 1, Status.READY),
    ],
    ids=[
        "parent-skipped-succeeded",
        "parent-failed-finished",
        "parent-failed-succeeded",
        "parent-running-from-step-pending",
        "parent-running-from-step-reached",
    ],
)
def test_failed_job_parent_edges(
        failed_job, parent_status, accepted_statuses, from_step, parent_step, expected_status
):
    """A failed retry runs only when every parent edge is satisfied."""
    job_list, as_conf, job = failed_job(
        parents=[(parent_status, accepted_statuses, from_step, parent_step)],
    )
    assert job_list._update_failed_jobs(as_conf) is True
    assert job.status == expected_status


@pytest.mark.parametrize(
    "parent_status, expected_status",
    [
        (Status.SKIPPED, Status.READY),
        (Status.FAILED, Status.WAITING),
    ],
    ids=["skipped-default-satisfied", "failed-default-unsatisfied"],
)
def test_failed_job_parent_without_edge_uses_default(failed_job, parent_status, expected_status):
    """Parents without a graph edge use the default start condition."""
    job_list, as_conf, job = failed_job()
    job.add_parent(Job("t000_INI", "2", parent_status, 0))
    assert job_list._update_failed_jobs(as_conf) is True
    assert job.status == expected_status


def test_failed_job_waits_with_one_unsatisfied_parent(failed_job):
    """The retry contract requires every parent edge to be satisfied."""
    job_list, as_conf, job = failed_job(parents=[
        (Status.SKIPPED, DEFAULT_START_CONDITION, 0, 0),
        (Status.RUNNING, DEFAULT_START_CONDITION, 0, 0),
    ])
    assert job_list._update_failed_jobs(as_conf) is True
    assert job.status == Status.WAITING


def test_job_stays_failed_when_retrials_are_exhausted(failed_job):
    """Once fail_count reaches RETRIALS the job is not retried again."""
    job_list, as_conf, job = failed_job(fail_count=4, retrials=4)
    assert job_list._update_failed_jobs(as_conf) is True
    assert job.status == Status.FAILED
    assert job.fail_count == 4


@pytest.mark.parametrize("unparsed_jobs,expected", [
    ("job1 job3&", {"job1", "job3"}),
    ("SIM;", {"job1", "job2"}),
], ids=["by-name", "by-section"])
def test_parse_jobs_by_filter(setup_job_list, unparsed_jobs, expected):
    """``parse_jobs_by_filter`` must fill the rerun job list (issue #3295)."""
    jobs, _edges, job_list = setup_job_list
    for job in jobs:
        job.section = "SIM" if job.name in ("job1", "job2") else "POST"

    job_list.parse_jobs_by_filter(unparsed_jobs)

    assert {job.name for job in job_list.rerun_job_list} == expected


def test_finished_job_log_recovery_keeps_local_logs_in_db(as_conf, mocker, tmp_path):
    """Restoring logs from job_data must keep an (out, err) tuple so save_jobs persists both (#3176)."""
    mocker.patch("autosubmit.config.basicconfig.BasicConfig.LOCAL_ROOT_DIR", str(tmp_path))
    job_list = JobList("a000", as_conf, YAMLParserFactory())

    job = Job("a000_SIM", 0, Status.COMPLETED, 0)
    job.platform_name = "LOCAL"

    history = mocker.patch("autosubmit.job.job_list.ExperimentHistory")
    history.return_value.manager.get_jobs_data_last_row.return_value = {
        "a000_SIM": {
            "job_id": 123,
            "out": "a000_SIM.20260101000000.out",
            "err": "a000_SIM.20260101000000.err",
            "submit": 0,
        }
    }

    job_list.recover_last_data(finished_jobs=[job])

    assert job.local_logs == ("a000_SIM.20260101000000.out", "a000_SIM.20260101000000.err")

    job_list.dbmanager.save_jobs([job])
    row = job_list.dbmanager.load_job_by_name("a000_SIM")

    assert row["local_logs_out"] == "a000_SIM.20260101000000.out"
    assert row["local_logs_err"] == "a000_SIM.20260101000000.err"
    assert row["platform_name"] == "LOCAL"


def _job_list_with_stale_parent_edge(as_conf) -> JobList:
    """Return a JobList whose child is only in the DB and whose parent edge is stale."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())

    parent = Job("op4", 1, Status.COMPLETED, 0)
    parent.section = "OPERATOR"
    child = Job("app4", 2, Status.WAITING, 0)
    child.section = "APPLICATION"
    job_list.dbmanager.save_jobs([parent, child])
    job_list.dbmanager.save_edges([{
        "e_from": "op4",
        "e_to": "app4",
        "from_step": 0,
        "accepted_statuses": "COMPLETED",
        "is_satisfied": False,
    }])

    job_list.add_job(parent)
    return job_list


@pytest.mark.parametrize("load", [
    pytest.param(
        lambda job_list: job_list.load_wrappable_jobs_by_section("APPLICATION", set()),
        id="parent-in-memory",
    ),
    pytest.param(
        lambda job_list: job_list.load_inner_jobs_by_section(["APPLICATION"]),
        id="parent-in-db",
    ),
])
def test_wrappable_child_loaded_when_parent_completed_in_memory(
    as_conf, load: Callable[[JobList], None]
):
    """Load a wrappable child when its parent is COMPLETED in memory, not only in the DB.

    Regression test for the DestinE vertical-wrapper race: the parent job is
    already COMPLETED in memory, but its edge ``is_satisfied`` has not been
    persisted yet (``update_list`` runs after the packager). Neither loader may
    skip the child in that window.
    """
    job_list = _job_list_with_stale_parent_edge(as_conf)

    load(job_list)

    assert job_list.get_job_by_name("app4") is not None


def test_load_inner_jobs_by_section_tracks_loaded_jobs(as_conf):
    """The loader reports the names it brought from the DB so they can be unloaded."""
    job_list = _job_list_with_stale_parent_edge(as_conf)
    loaded_tracker = set()

    job_list.load_inner_jobs_by_section(["APPLICATION"], loaded_tracker)

    assert loaded_tracker == {"app4"}


@contextlib.contextmanager
def _capture_statements(job_list: JobList):
    statements: list[str] = []
    engine = job_list.dbmanager.engine

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)
    event.listen(engine, "before_cursor_execute", record)
    try:
        yield statements
    finally:
        event.remove(engine, "before_cursor_execute", record)


def _count_selects(statements: list[str], table: str) -> int:
    return sum(1 for s in statements if s.lstrip().upper().startswith("SELECT") and f"FROM {table}" in s)


def test_load_jobs_by_names_prefers_existing_graph_jobs(as_conf):
    """load_jobs_by_names reuses graph jobs and queries only absent names."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    db_existing = Job("shared", 1, Status.WAITING, 0)
    db_new = Job("new_job", 2, Status.RUNNING, 0)
    for job in (db_existing, db_new):
        job.section = "APP"
    job_list.dbmanager.save_jobs([db_existing, db_new])
    job_list.dbmanager.save_edges([{
        "e_from": "shared", "e_to": "new_job", "from_step": 0,
        "accepted_statuses": "COMPLETED", "is_satisfied": False,
    }])
    existing = Job("shared", 99, Status.COMPLETED, 0)
    job_list.add_job(existing)

    job_selects: list[list[Any]] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "FROM jobs" in statement:
            job_selects.append(list(parameters or ()))

    engine = job_list.dbmanager.engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        loaded = job_list.load_jobs_by_names(["shared", "new_job", "missing", "shared"])
        first_selects = [list(params) for params in job_selects]
        job_selects.clear()
        reloaded = job_list.load_jobs_by_names(["shared"])
        second_selects = [list(params) for params in job_selects]
        job_selects.clear()
        empty = job_list.load_jobs_by_names([])
        empty_selects = [list(params) for params in job_selects]
    finally:
        event.remove(engine, "before_cursor_execute", record)

    assert [job.name for job in loaded] == ["shared", "new_job"]
    assert loaded[0] is existing
    assert job_list.get_job_by_name("shared") is existing
    assert loaded[0].id == 99
    assert loaded[0].status == Status.COMPLETED
    assert existing.id == 99
    assert existing.status == Status.COMPLETED
    assert loaded[1].name == "new_job"
    assert loaded[1].id == 2
    assert job_list.graph.has_edge("shared", "new_job")
    assert {parent.name for parent in loaded[1].parents} == {"shared"}
    first_bound = {name for params in first_selects for name in params}
    assert "shared" not in first_bound
    assert "new_job" in first_bound
    assert reloaded == [existing]
    assert second_selects == []
    assert empty == []
    assert empty_selects == []


def test_load_jobs_by_names_orders_nodes_and_filters_edges(as_conf):
    """Bulk job load keeps first-seen order, skips missing names, and filters edges."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    jobs = [Job(name, index, Status.WAITING, 0) for index, name in enumerate(["job_b", "job_a", "job_c"], 1)]
    for job in jobs:
        job.section = "APP"
    job_list.dbmanager.save_jobs(jobs)
    job_list.dbmanager.save_edges([
        {"e_from": e_from, "e_to": e_to, "accepted_statuses": "COMPLETED",
         "from_step": 0, "is_satisfied": satisfied}
        for e_from, e_to, satisfied in [
            ("job_a", "job_b", False), ("job_b", "job_c", True),
            ("job_a", "outside", False), ("outside", "job_a", False)]])
    loaded = job_list.load_jobs_by_names(["job_b", "job_a", "missing", "job_b"])
    assert [job.name for job in loaded] == ["job_b", "job_a"]
    assert list(job_list.graph.nodes) == ["job_b", "job_a"]
    assert set(job_list.graph.edges) == {("job_a", "job_b")}
    assert job_list.graph.edges["job_a", "job_b"]["is_satisfied"] is False
    assert {parent.name for parent in loaded[0].parents} == {"job_a"}
    assert loaded[1].platform_name == "LOCAL"
    assert job_list.load_job_by_name("job_b") is loaded[0]
    loaded_c = job_list.load_job_by_name("job_c")
    assert loaded_c.name == "job_c"
    assert job_list.get_job_by_name("job_c") is loaded_c
    fallback = Job("graph_only", 99, Status.WAITING, 0)
    job_list.add_job(fallback)
    assert job_list.load_job_by_name("graph_only") is fallback
    assert job_list.load_job_by_name("missing") is None


def test_load_inner_jobs_by_section_batches_candidates(as_conf):
    """load_inner_jobs_by_section bulk-loads all candidates with one edge read."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    jobs = [Job(f"inner_{name}", index, Status.WAITING, 0) for index, name in enumerate("abc", 1)]
    existing = Job("inner_existing", 9, Status.WAITING, 0)
    for job in [*jobs, existing]:
        job.section = "APP"
    job_list.dbmanager.save_jobs([*jobs, existing])
    job_list.dbmanager.save_edges([{"e_from": "inner_a", "e_to": "inner_b",
                                    "accepted_statuses": "COMPLETED", "from_step": 0,
                                    "is_satisfied": True}])
    existing.id = 99
    existing.status = Status.COMPLETED
    job_list.add_job(existing)
    tracker: set[str] = set()
    with _capture_statements(job_list) as statements:
        job_list.load_inner_jobs_by_section(["APP"], tracker)
    assert {job.name for job in job_list.job_list} == {"inner_existing", "inner_a", "inner_b", "inner_c"}
    graph_existing = job_list.get_job_by_name("inner_existing")
    assert graph_existing is existing
    assert graph_existing.id == 99
    assert graph_existing.status == Status.COMPLETED
    assert tracker == {"inner_a", "inner_b", "inner_c"}
    assert job_list.graph.has_edge("inner_a", "inner_b")
    assert _count_selects(statements, "jobs") <= 2
    assert _count_selects(statements, "experiment_structure") <= 3


def test_load_wrappable_jobs_by_section_batches_and_preserves_semantics(as_conf):
    """Wrappable loader bulk-prefetches parents and loads only eligible children."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    app_names = ["app_ok", "app_ok2", "app_blocked", "app_missing_parent", "app_tracked_parent", "app_mem_parent", "app_in_graph", "app_tracked"]
    app_jobs = [Job(name, index, Status.WAITING, 0) for index, name in enumerate(app_names, 1)]
    for job in app_jobs:
        job.section = "APP"
    parents = [Job("par_shared", 10, Status.RUNNING, 0), Job("par_blocking", 11, Status.RUNNING, 0),
               Job("par_mem", 12, Status.RUNNING, 0), Job("par_tracked", 13, Status.RUNNING, 0)]
    for index, job in enumerate(parents):
        job.section = "APP" if index == 0 else "OTHER"
    edges = [("par_shared", "app_ok"), ("par_shared", "app_ok2"),
             ("par_blocking", "app_blocked"), ("par_absent", "app_missing_parent"),
             ("par_tracked", "app_tracked_parent"), ("par_mem", "app_mem_parent")]
    job_list.dbmanager.save_jobs([*app_jobs, *parents])
    job_list.dbmanager.save_edges([
        {"e_from": e_from, "e_to": e_to, "from_step": 0,
         "accepted_statuses": "COMPLETED", "is_satisfied": False}
        for e_from, e_to in edges])
    parents[2].status = Status.COMPLETED
    job_list.add_job(parents[2])
    job_list.add_job(Job("app_in_graph", 99, Status.WAITING, 0))
    tracker = {"app_tracked", "par_tracked"}
    with _capture_statements(job_list) as statements:
        job_list.load_wrappable_jobs_by_section("APP", tracker)
    loaded = {"par_shared", "app_ok", "app_ok2", "par_blocking",
              "app_missing_parent", "app_tracked_parent", "app_mem_parent"}
    assert set(job_list.graph.nodes) == {"par_mem", "app_in_graph"} | loaded
    assert list(job_list.graph.nodes) == ["par_mem", "app_in_graph", "par_shared", "app_ok",
                                         "app_ok2", "par_blocking", "app_missing_parent",
                                         "app_tracked_parent", "app_mem_parent"]
    assert job_list.get_job_by_name("app_in_graph").id == 99
    assert tracker == {"app_tracked", "par_tracked"} | loaded
    assert set(job_list.graph.edges) == {
        ("par_shared", "app_ok"), ("par_shared", "app_ok2"), ("par_mem", "app_mem_parent")}
    assert {p.name for p in job_list.get_job_by_name("app_mem_parent").parents} == {"par_mem"}
    assert _count_selects(statements, "jobs") <= 3
    assert _count_selects(statements, "experiment_structure") <= 4


def test_load_wrappable_does_not_load_unneeded_parents(as_conf):
    """Skipped candidates do not prefetch or load parents, eligible jobs load only once."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    db_jobs = [Job("skip_graph", 7, Status.WAITING, 0), Job("skip_tracked", 8, Status.WAITING, 0),
               Job("load_ok", 9, Status.WAITING, 0), Job("unused_parent", 10, Status.RUNNING, 0),
               Job("tracked_unused", 11, Status.RUNNING, 0), Job("completed_parent", 12, Status.COMPLETED, 0)]
    for job in db_jobs[:3]:
        job.section = "APP"
    for job in db_jobs[3:]:
        job.section = "OTHER"
    job_list.dbmanager.save_jobs(db_jobs)
    edges = [("unused_parent", "skip_graph"), ("tracked_unused", "skip_tracked"),
             ("completed_parent", "load_ok")]
    job_list.dbmanager.save_edges([
        {"e_from": e_from, "e_to": e_to, "from_step": 0,
         "accepted_statuses": "COMPLETED", "is_satisfied": False} for e_from, e_to in edges])
    existing = Job("skip_graph", 99, Status.WAITING, 0)
    job_list.add_job(existing)
    tracker = {"skip_tracked"}
    bound: set[str] = set()
    def record(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and "FROM jobs" in statement:
            bound.update(parameters or ())
    engine = job_list.dbmanager.engine
    event.listen(engine, "before_cursor_execute", record)
    try:
        job_list.load_wrappable_jobs_by_section("APP", tracker)
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert not {"unused_parent", "tracked_unused"} & bound
    assert {"completed_parent", "load_ok"} <= bound
    assert job_list.get_job_by_name("skip_graph") is existing
    assert existing.id == 99
    assert list(job_list.graph.nodes) == ["skip_graph", "completed_parent", "load_ok"]
    assert tracker == {"skip_tracked", "completed_parent", "load_ok"}


def test_load_wrappers_prefetches_inner_jobs_and_filters_packages(as_conf):
    """load_wrappers bulk-loads missing inner jobs and preserves package id filtering."""
    job_list = JobList(_EXPID, as_conf, YAMLParserFactory())
    db_jobs = [Job("a1", 10, Status.WAITING, 0), Job("a2", 10, Status.WAITING, 0),
               Job("a_wrong", 11, Status.WAITING, 0), Job("b1", 20, Status.WAITING, 0),
               Job("orphan1", 30, Status.WAITING, 0)]
    job_list.dbmanager.save_jobs(db_jobs)
    wrapper_infos = [{"name": name, "id": wrapper_id, "status": Status.READY, "wallclock": "01:00", "num_processors": 4}
                     for name, wrapper_id in [("pkg_a", 10), ("pkg_b", 20)]]
    inner_pairs = [(10, "pkg_a", "a1"), (10, "pkg_a", "a2"), (10, "pkg_a", "a_wrong"),
                   (20, "pkg_b", "b1"), (30, "pkg_orphan", "orphan1")]
    inner_jobs = [{"package_id": package_id, "package_name": package_name, "job_name": job_name,
                   "timestamp": "2023-01-01T00:00:00", "run_id": None}
                  for package_id, package_name, job_name in inner_pairs]
    job_list.dbmanager.save_wrappers([(wrapper_infos, inner_jobs)], preview=True, run_id=None)
    existing_a1 = Job("a1", 10, Status.WAITING, 0)
    job_list.add_job(existing_a1)
    with _capture_statements(job_list) as statements:
        job_list.load_wrappers(preview=True)
    assert set(job_list.packages_dict) == {"pkg_a", "pkg_b"}
    assert {job.name for job in job_list.packages_dict["pkg_a"]} == {"a1", "a2"}
    assert existing_a1 in job_list.packages_dict["pkg_a"]
    assert {job.name for job in job_list.packages_dict["pkg_b"]} == {"b1"}
    assert set(job_list.job_package_map) == {10, 20}
    assert {w.name for w in job_list.job_package_map.values()} == {"pkg_a", "pkg_b"}
    assert job_list.get_job_by_name("orphan1") is None
    assert job_list.get_job_by_name("a_wrong") is not None
    assert _count_selects(statements, "jobs") == 1
    assert _count_selects(statements, "experiment_structure") == 2
