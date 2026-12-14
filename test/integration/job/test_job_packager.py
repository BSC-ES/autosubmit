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

from typing import Optional, Protocol

import pytest

from autosubmit.config.yamlparser import YAMLParserFactory
from autosubmit.job.job_common import Status
from autosubmit.job.job_list import JobList
from autosubmit.job.job_packager import JobPackager
from autosubmit.job.job_packages import JobPackageVertical


class CreatePackagerFixture(Protocol):

    def __call__(
            self,
            experiment_data: Optional[dict] = None,
            total_jobs: Optional[int] = 20,
            use_jobs_platform: bool = False,
    ) -> JobPackager:
        ...


@pytest.fixture
def create_packager(autosubmit_exp, autosubmit, local) -> CreatePackagerFixture:
    def _job_packager(experiment_data: Optional[dict], total_jobs: Optional[int] = 20,
                      use_jobs_platform: bool = False) -> JobPackager:
        """Build a job packager for an experiment created from ``experiment_data``.

        Wrapper ordering is derived from any ``WRAPPERS`` section in the
        configuration so wrapper packaging tests work without mocking it.

        :param experiment_data: Experiment configuration overrides.
        :param total_jobs: Value assigned to the packager platform's ``total_jobs``.
        :param use_jobs_platform: If ``True``, use the platform resolved for the
            generated jobs instead of the local fixture platform.
        :return: The configured job packager.
        """
        exp = autosubmit_exp(experiment_data=experiment_data)
        as_conf = exp.as_conf
        parameters = as_conf.load_parameters()

        job_list_persistence = autosubmit._get_job_list_persistence(exp.expid, as_conf)
        job_list = JobList(exp.expid, exp.as_conf, YAMLParserFactory(), job_list_persistence)

        wrapper_jobs = {
            wrapper_section: as_conf.get_wrapper_jobs(wrapper_data)
            for wrapper_section, wrapper_data in as_conf.experiment_data.get('WRAPPERS', {}).items()
            if isinstance(wrapper_data, dict)
        }

        job_list.generate(
            as_conf,
            as_conf.get_date_list(),
            as_conf.get_member_list(),
            as_conf.get_num_chunks(),
            as_conf.get_chunk_ini(),
            parameters,
            '',
            as_conf.get_retrials(),
            as_conf.get_default_job_type(),
            wrapper_jobs,
            run_only_members=[],
            force=False,
            create=True)

        if use_jobs_platform:
            platform = job_list.get_job_list()[0].platform
            platform.total_jobs = total_jobs
        else:
            local.total_jobs = total_jobs
            platform = local

        return JobPackager(exp.as_conf, platform, job_list)

    return _job_packager


def test_check_if_packages_are_ready_to_build_simple_job_is_ready(create_packager: CreatePackagerFixture):
    """Test that a simple package is ready to be built."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"'
                }
            }
        }
    )
    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert jobs
    assert flag


def test_check_if_packages_are_ready_to_build_simple_job_not_ready_if_hold(create_packager: CreatePackagerFixture):
    """Test that a simple package is NOT ready when ``hold`` is ``True``."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"'
                }
            }
        }
    )
    # Hold will make the packager to get prepared jobs, instead of ready.
    # And as ``A`` is ``READY``, it must not return it.
    job_packager.hold = True
    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert not jobs
    assert not flag


def test_check_if_packages_are_ready_hold(create_packager: CreatePackagerFixture):
    """Test that the packager handles prepared jobs when ``hold`` is ``True``."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'max_waiting_jobs': '1984'
                }
            }
        }
    )

    for job in job_packager._jobs_list.get_job_list():
        job.status = Status.PREPARED

    job_packager.hold = True
    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert jobs
    assert flag


def test_check_if_packages_are_ready_to_build_empty_job_list(create_packager: CreatePackagerFixture):
    """Test that an empty job list results in no jobs and a flag indicating it is not ready."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {}
        }
    )
    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert not jobs
    assert not flag


def test_check_if_packages_are_ready_to_build_max_waiting_time(create_packager: CreatePackagerFixture):
    """Test that a platform with total jobs 0 results in packages not being ready to be built."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'max_waiting_jobs': '1984'
                }
            }
        },
        total_jobs=0
    )

    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert jobs
    assert not flag


def test_check_if_packages_are_ready_to_build_jobs_to_run_first(create_packager: CreatePackagerFixture):
    """TODO: Looks like this might be removed when two_way_step is removed? Old auto-monarch was using that?"""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'max_waiting_jobs': '1984'
                }
            }
        }
    )

    jobs = job_packager._jobs_list.get_job_list()
    job_packager._jobs_list.jobs_to_run_first = jobs

    jobs, flag = job_packager.check_if_packages_are_ready_to_build()

    assert jobs
    assert flag


@pytest.mark.parametrize(
    "total_jobs, max_jobs_to_submit",
    [
        (None, float('inf')),
        (-10, float('inf')),
        (-1, float('inf')),
        (20, 20),
    ]
)
def test_calculate_job_limits_total_jobs_inf(create_packager: CreatePackagerFixture, total_jobs: int, max_jobs_to_submit: float):
    """Test that the job limits are calculated correctly based on total jobs."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                }
            }
        },
        total_jobs=total_jobs
    )
    job_packager.calculate_job_limits(job_packager._platform)
    assert job_packager._max_jobs_to_submit == max_jobs_to_submit


@pytest.mark.parametrize(
    "max_waiting_jobs, expected_max_waiting_jobs",
    [
        (None, float('inf')),
        (-10, float('inf')),
        (-1, float('inf')),
        (20, 20),
    ]
)
def test_calculate_job_limits_max_waiting_jobs(create_packager: CreatePackagerFixture, max_waiting_jobs: int, expected_max_waiting_jobs: float):
    """Test that the job limits are calculated correctly based on max waiting jobs."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                }
            }
        }
    )
    job_packager._platform.max_waiting_jobs = max_waiting_jobs
    job_packager.calculate_job_limits(job_packager._platform)
    assert job_packager._max_wait_jobs_to_submit == expected_max_waiting_jobs


@pytest.mark.parametrize(
    "active_status, job_id",
    [
        (Status.RUNNING, "running"),
        (Status.QUEUING, "queuing"),
        (Status.SUBMITTED, "submitted"),
    ],
    ids=["running", "queuing", "submitted"],
)
def test_section_total_jobs_ignores_other_sections(
        create_packager: CreatePackagerFixture,
        active_status: int,
        job_id: str,
):
    """A section TOTALJOBS limit ignores active jobs from other sections."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'LIMITED': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'TOTALJOBS': 1,
                },
                'OTHER': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                },
            }
        }
    )
    jobs = {job.section: job for job in job_packager._jobs_list.get_job_list()}
    limited_job = jobs['LIMITED']
    other_job = jobs['OTHER']
    other_job.status = active_status
    other_job.id = job_id

    packages = job_packager.build_packages()

    assert len(packages) == 1
    assert packages[0].jobs == [limited_job]


@pytest.mark.parametrize(
    "total_jobs, active_status, expected_packages",
    [
        (2, Status.RUNNING, 1),
        (1, Status.RUNNING, 0),
        (1, Status.QUEUING, 0),
        (1, Status.SUBMITTED, 0),
    ],
    ids=["partial-running", "running", "queuing", "submitted"],
)
def test_section_total_jobs_counts_own_active_statuses(
        create_packager: CreatePackagerFixture,
        total_jobs: int,
        active_status: int,
        expected_packages: int,
):
    """A section TOTALJOBS limit counts its own queuing, running, and submitted jobs."""
    job_packager = create_packager(
        experiment_data={
            'EXPERIMENT': {'NUMCHUNKS': '2'},
            'JOBS': {
                'LIMITED': {
                    'running': 'chunk',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'TOTALJOBS': total_jobs,
                },
            },
        }
    )
    active_job, ready_job = job_packager._jobs_list.get_job_list()
    active_job.id = 1
    active_job.status = active_status

    packages = job_packager.build_packages()

    assert len(packages) == expected_packages
    if expected_packages:
        assert packages[0].jobs == [ready_job]


def test_multiple_limited_sections_keep_their_limits(create_packager: CreatePackagerFixture):
    """Each section keeps its own TOTALJOBS limit when more than one is set."""
    job_packager = create_packager(
        experiment_data={
            'EXPERIMENT': {'NUMCHUNKS': '2'},
            'JOBS': {
                'A': {
                    'running': 'chunk',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'TOTALJOBS': 1,
                },
                'B': {
                    'running': 'chunk',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'TOTALJOBS': 1,
                },
            },
        }
    )
    jobs_by_section: dict[str, list] = {}
    for job in job_packager._jobs_list.get_job_list():
        jobs_by_section.setdefault(job.section, []).append(job)
    for job_id, section in enumerate(('A', 'B'), start=1):
        running_job, ready_job = jobs_by_section[section]
        running_job.id = job_id
        running_job.status = Status.RUNNING
        ready_job.status = Status.READY

    assert job_packager.build_packages() == []


def test_platform_limit_applies_across_sections(create_packager: CreatePackagerFixture):
    """The platform TOTALJOBS cap applies even when sections have their own limits."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'A': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                },
                'B': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                },
            },
        },
        total_jobs=1,
    )

    assert len(job_packager.build_packages()) == 1


def test_platform_total_jobs_counts_submitted(create_packager: CreatePackagerFixture):
    """A submitted job counts against the platform TOTALJOBS cap like a queuing job."""
    job_packager = create_packager(
        experiment_data={
            'EXPERIMENT': {'NUMCHUNKS': '2'},
            'JOBS': {
                'A': {
                    'running': 'chunk',
                    'platform': 'local',
                    'script': '"sleep 0"',
                },
            },
        },
        total_jobs=1,
    )
    submitted_job, _ = job_packager._jobs_list.get_job_list()
    submitted_job.id = 1
    submitted_job.status = Status.SUBMITTED

    assert job_packager.build_packages() == []


def test_section_maxwaiting_jobs_isolated(create_packager: CreatePackagerFixture):
    """A section MAXWAITINGJOBS limit ignores waiting jobs from other sections."""
    job_packager = create_packager(
        experiment_data={
            'JOBS': {
                'LIMITED': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                    'MAXWAITINGJOBS': 1,
                },
                'OTHER': {
                    'running': 'once',
                    'platform': 'local',
                    'script': '"sleep 0"',
                },
            }
        }
    )
    jobs = {job.section: job for job in job_packager._jobs_list.get_job_list()}
    other_job = jobs['OTHER']
    other_job.status = Status.SUBMITTED
    other_job.id = 1

    packages = job_packager.build_packages()

    assert len(packages) == 1
    assert packages[0].jobs == [jobs['LIMITED']]


def test_vertical_wrapper_counts_as_one_job(create_packager: CreatePackagerFixture):
    """A multi-section vertical wrapper counts as one job in each of its sections."""
    job_packager = create_packager(
        experiment_data={
            'EXPERIMENT': {'NUMCHUNKS': '2'},
            'PLATFORMS': {
                'TEST_SLURM': {
                    'TYPE': 'slurm',
                    'HOST': '127.0.0.1',
                    'PROJECT': 'group',
                    'USER': 'user',
                    'SCRATCH_DIR': '/tmp/scratch',
                    'MAX_WALLCLOCK': '48:00',
                },
            },
            'WRAPPERS': {
                'WRAPPER': {
                    'TYPE': 'vertical',
                    'JOBS_IN_WRAPPER': ['SIM', 'POST'],
                    'POLICY': 'flexible',
                },
            },
            'JOBS': {
                'SIM': {
                    'running': 'chunk',
                    'platform': 'TEST_SLURM',
                    'script': '"sleep 0"',
                    'wallclock': '00:05',
                },
                'POST': {
                    'running': 'once',
                    'platform': 'TEST_SLURM',
                    'script': '"sleep 0"',
                    'wallclock': '00:05',
                },
            },
        },
        use_jobs_platform=True,
    )
    all_jobs = [job for job in job_packager._jobs_list.get_job_list() if job.section in ('SIM', 'POST')]
    sim_jobs = [job for job in all_jobs if job.section == 'SIM']
    assert len(sim_jobs) == 2

    packages = job_packager.build_packages()

    assert len(packages) == 1
    assert isinstance(packages[0], JobPackageVertical)
    assert set(packages[0].jobs) == set(all_jobs)

    packages[0].process_jobs_to_submit(1)
    assert all(job.id == 1 for job in all_jobs)
    assert all(job.status == Status.SUBMITTED for job in all_jobs)

    job_packager.calculate_job_limits(job_packager._platform)
    for section in ('SIM', 'POST'):
        assert job_packager._section_active_job_ids[section] == {1}
        assert job_packager._section_waiting_job_ids[section] == {1}
    assert job_packager.active_jobs == 1
    assert job_packager.waiting_jobs == 1

    sim_jobs[0].status = Status.RUNNING
    job_packager.calculate_job_limits(job_packager._platform)
    for section in ('SIM', 'POST'):
        assert job_packager._section_active_job_ids[section] == {1}

