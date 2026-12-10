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

"""Regression test for the variables documented in userguide/variables.rst.

Keep this inventory in sync with the public documentation. The test intentionally
compares the complete mapping, rather than only group/variable counts, so it
catches missing variables, unexpected variables, incorrect groups and changed
variable descriptions.
"""

import re
from pathlib import Path

import pytest

from autosubmit.helpers.parameters import get_parameters, parse_parameter_names

EXPECTED_DOCUMENTED_PARAMETERS: dict[str, dict[str, str | None]] = {
    "JOB": {
        "ALLOW_ARRAYS": "Whether array jobs are allowed.",
        "ALLOW_WRAPPERS": "Whether wrappers are allowed.",
        "ALLOW_PYTHON_JOBS": "Whether python jobs are allowed.",
        "CHECKPOINT": "Generates a checkpoint step for this job based on 'job.type'.",
        "CHUNK": "Current chunk.",
        "CHUNK_SIZE": "Chunk size used to compute CPMIP metrics.",
        "CHUNK_SIZE_UNIT": "Chunk size unit used to compute CPMIP metrics.",
        "CPMIP_THRESHOLDS": "Thresholds for CPMIP metrics.",
        "CPUS_PER_TASK": "Number of threads that the job will use.",
        "CURRENT_QUEUE": "Returns the queue to be used by the job. Chooses between serial and parallel platforms.",
        "CUSTOM_DIRECTIVES": "List of custom directives.",
        "DELAY": "Current delay.",
        "DELAY_RETRIALS": "TODO",
        "DEPENDENCIES": "Current job dependencies.",
        "EXPORT": "TODO.",
        "FAIL_COUNT": "Number of failed attempts to run this job.",
        "FREQUENCY": "TODO.",
        "HYPERTHREADING": 'Hyperthreading setting ("true"/"false") for this platform.',
        "JOBNAME": "Current job full name.",
        "MEMBER": "Current member.",
        "MEMORY": "Memory requested for the job.",
        "MEMORY_PER_TASK": "Memory requested per task.",
        "NODES": "Number of nodes that the job will use.",
        "NOTIFY_ON": "Send mail notification on job status change.",
        "NUMMEMBERS": "Number of members of the experiment.",
        "NUMPROC": "Number of processors that the job will use.",
        "NUMTASK": "Number of tasks that the job will use.",
        "NUMTHREADS": "Number of threads that the job will use.",
        "PACKED": "TODO",
        "PROCESSORS": "Number of processors that the job will use.",
        "PROCESSORS_PER_NODE": "Number of processors per node that the job can use.",
        "PROJDIR": "Project folder path.",
        "RETRIALS": "Max amount of retrials to run this job.",
        "ROOTDIR": "Experiment folder path.",
        "SCRATCH_FREE_SPACE": "Percentage of free space required on the ``scratch``.",
        "SCRIPT": "Allows to launch inline code instead of using the file parameter",
        "SDATE": "Current start date.",
        "SPLIT": "Current split.",
        "SPLITS": "Max number of splits.",
        "STATUS": "Sets the status of the job",
        "SYNCHRONIZE": "TODO.",
        "TASKS": "Number of tasks that the job will use.",
        "TASKS_PER_NODE": "Number of tasks that the job will use.",
        "TASKTYPE": "Type of the job, as given on job configuration file.",
        "THREADS": "Number of threads that the job will use.",
        "VALIDATE_TEMPLATE": "Whether to print validate information about the job.",
        "WALLCLOCK": "Duration for which nodes used by job will remain allocated.",
        "X11": "Whether to use X11 forwarding",
        "X11_OPTIONS": "Allows to set salloc parameters for x11",
    },
    "EDGE": {
        "CHUNK_END_DATE": "Chunk end date.",
        "CHUNK_END_DATE_LAST": "End date of the last chunk, i.e. the experiment end boundary. Available to any date-aware job (notably RUNNING: date jobs).",
        "CHUNK_END_DAY": "Chunk end day.",
        "CHUNK_END_HOUR": "Chunk end hour.",
        "CHUNK_END_IN_DAYS": "Days passed from the start of the simulation until the end of the chunk.",
        "CHUNK_END_MONTH": "Chunk end month.",
        "CHUNK_END_YEAR": "Chunk end year.",
        "CHUNK_FIRST": "True if the current chunk is the first, false otherwise.",
        "CHUNK_LAST": "True if the current chunk is the last, false otherwise.",
        "CHUNK_SECOND_TO_LAST_DATE": "Chunk second to last date.",
        "CHUNK_SECOND_TO_LAST_DAY": "Chunk second to last day.",
        "CHUNK_SECOND_TO_LAST_HOUR": "Chunk second to last hour.",
        "CHUNK_SECOND_TO_LAST_MONTH": "Chunk second to last month.",
        "CHUNK_SECOND_TO_LAST_YEAR": "Chunk second to last year.",
        "CHUNK_START_DATE": "Chunk start date.",
        "CHUNK_START_DAY": "Chunk start day.",
        "CHUNK_START_HOUR": "Chunk start hour.",
        "CHUNK_START_MONTH": "Chunk start month.",
        "CHUNK_START_YEAR": "Chunk start year.",
        "DAY_BEFORE": "Day before the start date.",
        "LDATE": "Last date of the experiment (the run’s final day, parallel to SDATE).",
        "NOTIFY_ON": "Determine the job statuses you want to be notified.",
        "PREV": "Days since start date at the chunk’s start.",
        "RUN_DAYS": "Chunk length in days.",
    },
    "PLATFORM": {
        "CURRENT_ARCH": "Platform name.",
        "CURRENT_BUDG": "Platform budget.",
        "CURRENT_EXCLUSIVITY": "True if you want to request exclusivity nodes.",
        "CURRENT_HOST": "Platform url.",
        "CURRENT_HYPERTHREADING": 'Hyperthreading setting ("true"/"false") for this platform.',
        "CURRENT_LOGDIR": "The platform's LOG directory.",
        "CURRENT_PARTITION": "Partition to use for jobs.",
        "CURRENT_PROJ": "Platform project.",
        "CURRENT_PROJ_DIR": "Platform's project folder path.",
        "CURRENT_RESERVATION": "You can configure your reservation id for the given platform.",
        "CURRENT_ROOTDIR": "Platform's experiment folder path.",
        "CURRENT_SCRATCH_DIR": "Platform's scratch folder path.",
        "CURRENT_USER": "Platform user.",
    },
    "CONFIG": {
        "AUTOSUBMIT_VERSION": "Current version of Autosubmit.",
        "MAXWAITINGJOBS": "Maximum number of jobs permitted in the waiting status.",
        "TOTALJOBS": "Total number of jobs in the workflow.",
    },
    "DEFAULT": {
        "CUSTOM_CONFIG": "Custom configuration location.",
        "EXPID": "Job experiment ID.",
        "HPCARCH": "Default HPC platform name.",
    },
    "EXPERIMENT": {
        "CALENDAR": "Calendar used for the experiment. Can be standard or noleap.",
        "CHUNKSIZE": "Size of each chunk.",
        "CHUNKSIZEUNIT": "Unit of the chunk size. Can be hour, day, month, or year.",
        "DATELIST": "List of start dates",
        "MEMBERS": "List of members.",
        "NUMCHUNKS": "Number of chunks of the experiment.",
    },
    "PROJECT": {
        "PROJECT_DESTINATION": "Folder to hold the project sources.",
        "PROJECT_TYPE": "Type of the project.",
    },
}


EXPECTED_STATIC_HPC_ROWS: dict[str, str] = {
    "HPCARCH": "Name of the default platform (`PS`).",
    "HPCROOTDIR": "<SCRATCH_DIR>/<PROJECT>/<USER>/<EXPID> e.g. `/tmp/scratch/bsc-es/root/a000`.",
    "HPCLOGDIR": "<HPCROOTDIR>/LOG_<EXPID> e.g. `/tmp/scratch/bsc-es/root/a000/LOG_a000`.",
}


def test_documented_parameter_inventory() -> None:
    """The complete parameter mapping must match the generated documentation."""
    actual_parameters = get_parameters()
    assert actual_parameters == EXPECTED_DOCUMENTED_PARAMETERS


def _normalize_rst_text(value: str) -> str:
    """Normalize common inline RST markup and whitespace for source checks."""
    value = re.sub(r"``(.*?)``", r"\1", value)
    value = re.sub(r"`([^`]+)`", r"\1", value)
    value = re.sub(r"\*\*(.*?)\*\*", r"\1", value)
    return " ".join(value.split())


def test_static_hpc_variables_are_documented() -> None:
    """The manually maintained HPC rows must remain present in the user guide."""
    documentation_path = Path("docs/source/userguide/variables.rst")
    documentation = _normalize_rst_text(documentation_path.read_text(encoding="utf-8"))

    for variable, description in EXPECTED_STATIC_HPC_ROWS.items():
        assert f"{variable}" in documentation
        assert _normalize_rst_text(description) in documentation


@pytest.mark.parametrize(
    "raw_names",
    [
        "[TASKS",
        "TASKS]",
        "[]",
        "[TASKS,]",
        "[TASKS,,CHUNKSIZE]",
    ],
)
def test_parse_parameter_names_invalid(raw_names):
    with pytest.raises(ValueError):
        parse_parameter_names(raw_names)


@pytest.mark.parametrize(
    ("raw_names", "expected"),
    [
        ("TASKS", ["TASKS"]),
        ("[TASKS]", ["TASKS"]),
        ("[TASKS, CHUNKSIZE]", ["TASKS", "CHUNKSIZE"]),
        ("[TASKS, CHUNKSIZE, NUMTASK]", ["TASKS", "CHUNKSIZE", "NUMTASK"]),
        ("tasks", ["TASKS"]),
    ],
)
def test_parse_parameter_names(raw_names, expected):
    assert parse_parameter_names(raw_names) == expected
