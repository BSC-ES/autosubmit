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

from autosubmit.helpers.parameters import get_parameters, parse_parameter_names

"""Tests for the ``helpers.parameters`` module."""


def test_get_parameters():
    """Test that Autosubmit parameters are correctly collected and parsed."""

    parameters = get_parameters()

    expected_parameters = {
        "PLATFORM": {
            "name": "CURRENT_ARCH",
            "description": "Platform name.",
            "count": 13,
        },
        "DEFAULT": {
            "name": "EXPID",
            "description": "Returns the experiment identifier",
            "count": 3,
        },
        "EDGE": {
            "name": "CHUNK_END_DATE",
            "description": "Chunk end date",
            "count": 24,
        },
        "CONFIG": {
            "name": "AUTOSUBMIT_VERSION",
            "description": "Current version of Autosubmit.",
            "count": 4,
        },
        "JOB": {
            "name": "TASKTYPE",
            "description": "Type of the job, as given on job configuration file.",
            "count": 49,
        },
        "EXPERIMENT": {
            "name": "CHUNKSIZEUNIT",
            "description": "Unit of the chunk size. Can be hour, day, month, or year.",
            "count": 6,
        },
        "PROJECT": {
            "name": "PROJECT_DESTINATION",
            "description": "Folder to hold the project sources.",
            "count": 2,
        },
    }

    assert set(parameters) == set(expected_parameters)

    for group, expected in expected_parameters.items():
        assert len(parameters[group]) == expected["count"]

        parameter_name = expected["name"]
        assert parameter_name in parameters[group]

        assert parameters[group][parameter_name] == expected["description"]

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
