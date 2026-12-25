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

import pytest

from autosubmit.log.log import AutosubmitCritical, Log


@pytest.mark.parametrize(
    "data,expected_data,must_exists",
    [
        pytest.param(
            {
                "DEFAULT": {
                    "HPCARCH": "local",
                    "CUSTOM_CONFIG": {
                        "PRE": ["configpre", "configpre2"],
                        "POST": ["configpost", "configpost2"]
                    }
                },
                "WRAPPERS": {
                    "wrapper1": {
                        "JOBS_IN_WRAPPER": "job1 job2",
                        "TYPE": "VERTICAL"
                    }
                },
                "JOBS": {
                    "job1": {
                        "DEPENDENCIES": "job2 job3",
                        "CUSTOM_DIRECTIVES": ["directive1", "directive2"],
                        "FILE": "file1 file2"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "DEFAULT": {
                    "HPCARCH": "LOCAL",
                    "CUSTOM_CONFIG": {
                        "PRE": "configpre,configpre2",
                        "POST": "configpost,configpost2"
                    },
                    'EXPID': 't000'
                },
                "WRAPPERS": {
                    "WRAPPER1": {
                        "JOBS_IN_WRAPPER": ["JOB1", "JOB2"],
                        "TYPE": "vertical"
                    }
                },
                "JOBS": {
                    "JOB1": {
                        "DEPENDENCIES": {"JOB2": {}, "JOB3": {}},
                        "CUSTOM_DIRECTIVES": "['directive1', 'directive2']",
                        "FILE": "file1",
                        "ADDITIONAL_FILES": ["file2"]
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="complete_conf_and_unified"
        ),
        pytest.param(
            {
                "WRAPPERS": {
                    "wrapper1": "job1 job2"
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "WRAPPERS": {
                    "WRAPPER1": "job1 job2"
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            False,
            id="wrappers_new_data"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "DEPENDENCIES": "job2 job3"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        'FILE': '',
                        'ADDITIONAL_FILES': [],
                        "DEPENDENCIES": {"JOB2": {}, "JOB3": {}}
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="jobs_with_dependencies_conf_unified"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "DEPENDENCIES": "job2   job3"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        'FILE': '',
                        'ADDITIONAL_FILES': [],
                        "DEPENDENCIES": {"JOB2": {}, "JOB3": {}}
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="jobs_with_dependencies_repeated_spaces"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "DEPENDENCIES": ""
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        'FILE': '',
                        'ADDITIONAL_FILES': [],
                        "DEPENDENCIES": {}
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="jobs_with_empty_string_dependencies"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {}
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': '',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="jobs_unified_and_empty"
        ),
        pytest.param(
            {
                "JOBS": {
                    "JOB": {
                        "PROCESSORS": 30
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB': {
                        'PROCESSORS': 30
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            False,
            id="jobs_new_data"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "CUSTOM_DIRECTIVES": "directive1 directive2"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        "CUSTOM_DIRECTIVES": "directive1 directive2",
                        "FILE": "",
                        "ADDITIONAL_FILES": [],
                        "DEPENDENCIES": {}
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="custom_directives_unified"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "CUSTOM_DIRECTIVES": "directive1 directive2"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        "CUSTOM_DIRECTIVES": "directive1 directive2",
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            False,
            id="custom_directives_new_data"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "CUSTOM_DIRECTIVES": ["directive1", "directive2"]
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                "JOBS": {
                    "JOB1": {
                        "CUSTOM_DIRECTIVES": "['directive1', 'directive2']",
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            False,
            id="custom_directives_list_new_data"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "file1, file2, file3"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'file1',
                        'ADDITIONAL_FILES': ['file2', 'file3'],
                        'DEPENDENCIES': {},
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="additional_jobs_unified"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "file1, file2, file3"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'file1',
                        'ADDITIONAL_FILES': ['file2', 'file3'],
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            False,
            id="additional_jobs_new_data"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": ["file1", "file2", "file3"]
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'file1',
                        'ADDITIONAL_FILES': ['file2', 'file3'],
                        'DEPENDENCIES': {},
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="file_yaml_list"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "DEPENDENCIES": {
                            "job2": {"ACCEPTED_STATUSES": "FAILED"},
                            "job4": {"ACCEPTED_STATUSES": "RUNNING"},
                            "job5": {"ACCEPTED_STATUSES": "COMPLETED"},
                            "job6": {"ACCEPTED_STATUSES": "SKIPPED"},
                            "job7": {"ACCEPTED_STATUSES": "READY"},
                            "job8": {"ACCEPTED_STATUSES": "DELAYED"},
                            "job9": {"ACCEPTED_STATUSES": "PREPARED"},
                            "job10": {"ACCEPTED_STATUSES": "QUEUING"},
                            "job11": {"ACCEPTED_STATUSES": "SUBMITTED"},
                            "job12": {"ACCEPTED_STATUSES": "HELD"},
                        },
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {
                            'JOB2': {'ACCEPTED_STATUSES': 'FAILED'},
                            'JOB4': {'ACCEPTED_STATUSES': 'RUNNING'},
                            'JOB5': {'ACCEPTED_STATUSES': 'COMPLETED'},
                            'JOB6': {'ACCEPTED_STATUSES': 'SKIPPED'},
                            'JOB7': {'ACCEPTED_STATUSES': 'READY'},
                            'JOB8': {'ACCEPTED_STATUSES': 'DELAYED'},
                            'JOB9': {'ACCEPTED_STATUSES': 'PREPARED'},
                            'JOB10': {'ACCEPTED_STATUSES': 'QUEUING'},
                            'JOB11': {'ACCEPTED_STATUSES': 'SUBMITTED'},
                            'JOB12': {'ACCEPTED_STATUSES': 'HELD'},
                        },
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="dependencies_status"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "NOTIFY_ON": ["running", "COmpLETED"]
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'NOTIFY_ON': ['RUNNING', 'COMPLETED'],
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="notify_on_list"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "NOTIFY_ON": "running, COmpLETED"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'NOTIFY_ON': ['RUNNING', 'COMPLETED'],
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="notify_on_string_with_,"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "NOTIFY_ON": "running COmpLETED"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'NOTIFY_ON': ['RUNNING', 'COMPLETED'],
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="notify_on_string_without_,"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "NOTIFY_ON": "running"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'NOTIFY_ON': ['RUNNING'],
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="notify_on_string_single"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "WALLCLOCK": "00:20:00"
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'WALLCLOCK': "00:20",
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="wallclock"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "WALLCLOCK": "1:00:00"
                    }
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'WALLCLOCK': "1:00",
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="wallclock_single_digit_hour"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "WALLCLOCK": "9:30:45"
                    }
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {},
                        'WALLCLOCK': "9:30",
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="wallclock_single_digit_hour_non_zero_seconds"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "DEPENDENCIES": {
                            "job2": {"STATUS": ["RUNNING", "FINISHED"]},
                            "job3": {"STATUS": "COMPLETED"},
                            "job4": {"STATUS": "SUCCEEDED"},
                            "job5": {"STATUS": ["FAILED", "COMPLETED"]},
                            "job6": {"STATUS": "RUNNING,,FINISHED"},
                        },
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {
                            'JOB2': {'ACCEPTED_STATUSES': 'RUNNING,COMPLETED,SKIPPED,FAILED'},
                            'JOB3': {'ACCEPTED_STATUSES': 'COMPLETED'},
                            'JOB4': {'ACCEPTED_STATUSES': 'COMPLETED,SKIPPED'},
                            'JOB5': {'ACCEPTED_STATUSES': 'FAILED,COMPLETED'},
                            'JOB6': {'ACCEPTED_STATUSES': 'RUNNING,COMPLETED,SKIPPED,FAILED'},
                        },
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="dependencies_start_condition_list_and_aliases"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "DEPENDENCIES": {
                            "job2": {"STATUS": "RUNNING FAILED"},
                            "job3": {"STATUS": "RUNNING, FAILED"},
                            "job4": {"STATUS": "RUNNING,FAILED"},
                            "job5": {"STATUS": ["RUNNING", "FAILED"]},
                            "job6": {"STATUS": ["RUNNING FAILED"]},
                        },
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {
                            'JOB2': {'ACCEPTED_STATUSES': 'RUNNING,FAILED'},
                            'JOB3': {'ACCEPTED_STATUSES': 'RUNNING,FAILED'},
                            'JOB4': {'ACCEPTED_STATUSES': 'RUNNING,FAILED'},
                            'JOB5': {'ACCEPTED_STATUSES': 'RUNNING,FAILED'},
                            'JOB6': {'ACCEPTED_STATUSES': 'RUNNING,FAILED'},
                        },
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="dependencies_start_condition_string_forms"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "DEPENDENCIES": {
                            "job2": {"STATUS": []},
                        },
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {
                            'JOB2': {},
                        },
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="dependencies_empty_status_list"
        ),
        pytest.param(
            {
                "JOBS": {
                    "job1": {
                        "FILE": "FILE1",
                        "DEPENDENCIES": {
                            "job2": {
                                "DATES_FROM": {
                                    "ALL": {
                                        "STATUS": "RUNNING",
                                        "CHUNKS_FROM": {
                                            "ALL": {
                                                "STATUS": ["FAILED", "COMPLETED"],
                                            }
                                        },
                                    }
                                }
                            }
                        },
                    }
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            {
                'JOBS': {
                    'JOB1': {
                        'FILE': 'FILE1',
                        'ADDITIONAL_FILES': [],
                        'DEPENDENCIES': {
                            'JOB2': {
                                'DATES_FROM': {
                                    'ALL': {
                                        'ACCEPTED_STATUSES': 'RUNNING',
                                        'CHUNKS_FROM': {
                                            'ALL': {
                                                'ACCEPTED_STATUSES': 'FAILED,COMPLETED',
                                            }
                                        },
                                    }
                                }
                            }
                        },
                    },
                },
                'STORAGE': {
                    'TYPE': 'sqlite'
                }
            },
            True,
            id="dependencies_nested_start_conditions"
        ),
    ]
)
def test_normalize_variables(autosubmit_config, data, expected_data, must_exists):
    as_conf = autosubmit_config(expid='t000', experiment_data=data)
    normalized_data = as_conf.normalize_variables(data, must_exists=must_exists)
    assert normalized_data == expected_data
    normalized_data = as_conf.normalize_variables(normalized_data, must_exists=must_exists)
    assert normalized_data == expected_data


@pytest.mark.parametrize(
    "status",
    [
        "UNKNOWN",
        "SUSPENDED",
        "unknown",
        "suspended",
        "RUNNIG",
        [1],
        {"RUNNING", "FAILED"},
    ],
    ids=[
        "unknown",
        "suspended",
        "unknown_lowercase",
        "suspended_lowercase",
        "typo",
        "non_string",
        "unordered_set",
    ],
)
def test_normalize_variables_rejects_invalid_start_condition(autosubmit_config, status):
    """Invalid STATUS start conditions raise AutosubmitCritical."""
    data = {
        "JOBS": {
            "job1": {
                "FILE": "FILE1",
                "DEPENDENCIES": {"job2": {"STATUS": status}},
            }
        },
        "STORAGE": {"TYPE": "sqlite"},
    }
    as_conf = autosubmit_config(expid='t000', experiment_data=data)
    with pytest.raises(AutosubmitCritical, match="Invalid STATUS") as exc_info:
        as_conf.normalize_variables(data, must_exists=True)
    assert exc_info.value.code == 7014


@pytest.mark.parametrize(
    "dependencies",
    [
        {"job2": {"STATUS": "COMPLETED?"}},
        {"job2?": {}},
    ],
    ids=["status_suffix", "dependency_suffix"],
)
def test_normalize_variables_rejects_question_mark_suffix(autosubmit_config, dependencies):
    """The weak '?' suffix is rejected for statuses and dependency names."""
    data = {
        "JOBS": {"job1": {"FILE": "FILE1", "DEPENDENCIES": dependencies}},
        "STORAGE": {"TYPE": "sqlite"},
    }
    as_conf = autosubmit_config(expid='t000', experiment_data=data)

    with pytest.raises(AutosubmitCritical, match="no longer supported") as exc_info:
        as_conf.normalize_variables(data, must_exists=True)

    assert exc_info.value.code == 7014


def test_normalize_variables_rejects_status_with_accepted_statuses(autosubmit_config):
    """STATUS and ACCEPTED_STATUSES cannot be set on the same dependency."""
    data = {
        "JOBS": {
            "job1": {
                "FILE": "FILE1",
                "DEPENDENCIES": {
                    "job2": {"STATUS": "COMPLETED", "ACCEPTED_STATUSES": "FAILED"}
                },
            }
        },
        "STORAGE": {"TYPE": "sqlite"},
    }
    as_conf = autosubmit_config(expid='t000', experiment_data=data)

    with pytest.raises(
        AutosubmitCritical, match="Both STATUS and ACCEPTED_STATUSES"
    ) as exc_info:
        as_conf.normalize_variables(data, must_exists=True)

    assert exc_info.value.code == 7014


def test_normalize_wrappers_jobs_in_wrapper(autosubmit_config):
    input_data = {
        "JOBS": {
            "JOB1": {},
            "JOB2": {},
            "JOB3": {},
            "JOB4": {},
            "JOB5": {},
            "JOB6": {},
            "JOB7": {},
            "JOB8": {},
            "JOB9": {},
            "JOB10": {},
        },
        'WRAPPERS': {
            "WRAPPER1": {
                "JOBS_IN_WRAPPER": "job1 job2",
                "TYPE": "VERTICAL"
            },
            "WRAPPER2": {
                "JOBS_IN_WRAPPER": "job3&job4",
                "TYPE": "HORIZONTAL"
            },
            "WRAPPER3": {
                "JOBS_IN_WRAPPER": "job5, job6",
                "TYPE": "HORIZONTAL"
            },
            "WRAPPER4": {
                "JOBS_IN_WRAPPER": ["job7", "job8"],
                "TYPE": "VERTICAL"
            },
            "WRAPPER5": {
                "JOBS_IN_WRAPPER": "[job9, job10]",
                "TYPE": "HORIZONTAL"
            },
        }
    }

    expected_data = {
        "WRAPPER1": {
            "JOBS_IN_WRAPPER": ["JOB1", "JOB2"],
            "TYPE": "vertical"
        },
        "WRAPPER2": {
            "JOBS_IN_WRAPPER": ["JOB3", "JOB4"],
            "TYPE": "horizontal"
        },
        "WRAPPER3": {
            "JOBS_IN_WRAPPER": ["JOB5", "JOB6"],
            "TYPE": "horizontal"
        },
        "WRAPPER4": {
            "JOBS_IN_WRAPPER": ["JOB7", "JOB8"],
            "TYPE": "vertical"
        },
        "WRAPPER5": {
            "JOBS_IN_WRAPPER": ["JOB9", "JOB10"],
            "TYPE": "horizontal"
        },
    }

    as_conf = autosubmit_config(expid='t000', experiment_data=input_data)
    as_conf._normalize_wrappers_section(input_data, raise_exception=True)
    assert as_conf.experiment_data["WRAPPERS"] == expected_data
    as_conf._normalize_wrappers_section(input_data, raise_exception=True)
    assert as_conf.experiment_data["WRAPPERS"] == expected_data


@pytest.mark.parametrize(
    "wrappers",
    [
        pytest.param({"WRAPPER1": {"JOBS_IN_WRAPPER": {"bla": "bla"}, "TYPE": "VERTICAL"}}, id="mapping_not_allowed"),
        pytest.param({"WRAPPER2": {"JOBS_IN_WRAPPER": 12345, "TYPE": "VERTICAL"}}, id="non_string_single_value"),
        pytest.param({"WRAPPER3": {"JOBS_IN_WRAPPER": None, "TYPE": "VERTICAL"}}, id="none_value"),
        pytest.param({"WRAPPER4": {"TYPE": "VERTICAL"}}, id="missing_key"),
        pytest.param({"WRAPPER6": {"JOBS_IN_WRAPPER": [], "TYPE": "VERTICAL"}}, id="empty_list"),
        pytest.param({"WRAPPER7": {"JOBS_IN_WRAPPER": ["", " "], "TYPE": "VERTICAL"}}, id="blank_entries"),
        pytest.param({"WRAPPER8": {"JOBS_IN_WRAPPER": ["JOB1", 123]}, "TYPE": "VERTICAL"}, id="non_string_job_name"),
        pytest.param({"WRAPPER9": {"JOBS_IN_WRAPPER": ["JOB1"]}}, id="type_variable_not_found"),
    ],
)
def test_normalize_wrappers_raise_error(autosubmit_config, wrappers):
    input_data = {
        "JOBS": {"JOB1": {}, "JOB2": {}},
        "WRAPPERS": wrappers,
    }

    as_conf = autosubmit_config(expid='t000', experiment_data=input_data)
    with pytest.raises(AutosubmitCritical):
        as_conf._normalize_wrappers_section(input_data, raise_exception=True)


def test_normalize_wrappers_warning_unknown_job(autosubmit_config, mocker):
    input_data = {
        "JOBS": {"JOB1": {}, "JOB2": {}},
        "WRAPPERS": {"WRAPPER1": {"JOBS_IN_WRAPPER": ["JOB1", "NON_EXISTENT_JOB"], "TYPE": "VERTICAL"}},
    }
    mocker.patch.object(Log, "warning")
    as_conf = autosubmit_config(expid='t000', experiment_data=input_data)
    as_conf._normalize_wrappers_section(input_data, raise_exception=True)
    Log.warning.assert_called_once_with(
        "JOBS_IN_WRAPPER in WRAPPERS.WRAPPER1 contains job: NON_EXISTENT_JOB that is not defined in JOBS section"
    )


@pytest.mark.parametrize(
    "files_input,expected_file,expected_additional",
    [
        pytest.param(
            "templates/synchronize.tmpl.sh platforms/%DEFAULT.HPCARCH,,%/environment.sh "
            "unit_tests/utils.sh platforms/common_functions.sh "
            "platforms/%DEFAULT.HPCARCH,,%/functions.sh %DEFAULT.EXPID%_experiment.yml",
            "templates/synchronize.tmpl.sh",
            [
                "platforms/%DEFAULT.HPCARCH,,%/environment.sh",
                "unit_tests/utils.sh",
                "platforms/common_functions.sh",
                "platforms/%DEFAULT.HPCARCH,,%/functions.sh",
                "%DEFAULT.EXPID%_experiment.yml",
            ],
            id="space_separated_with_lowercase_modifier",
        ),
        pytest.param(
            "templates/synchronize.tmpl.sh, platforms/%DEFAULT.HPCARCH,,%/environment.sh, "
            "platforms/%DEFAULT.HPCARCH,,%/functions.sh",
            "templates/synchronize.tmpl.sh",
            [
                "platforms/%DEFAULT.HPCARCH,,%/environment.sh",
                "platforms/%DEFAULT.HPCARCH,,%/functions.sh",
            ],
            id="comma_separated_with_lowercase_modifier",
        ),
        pytest.param(
            "platforms/%DEFAULT.HPCARCH,,%/synchronize.sh",
            "platforms/%DEFAULT.HPCARCH,,%/synchronize.sh",
            [],
            id="single_file_with_lowercase_modifier",
        ),
        pytest.param(
            "templates/main.sh platforms/%^DEFAULT.HPCARCH,,%/env.sh",
            "templates/main.sh",
            ["platforms/%^DEFAULT.HPCARCH,,%/env.sh"],
            id="space_separated_with_special_lowercase_modifier",
        ),
    ],
)
def test_normalize_files_preserves_lowercase_placeholder_modifier(
    autosubmit_config,
    files_input: str,
    expected_file: str,
    expected_additional: list[str],
) -> None:
    """Normalization does not split ``,,`` lowercase modifiers inside ``FILE``."""
    data = {
        "JOBS": {
            "SYNCHRONIZE": {
                "FILE": files_input,
            }
        }
    }
    as_conf = autosubmit_config(expid="t000", experiment_data=data)
    normalized = as_conf.normalize_variables(data, must_exists=True)

    assert normalized["JOBS"]["SYNCHRONIZE"]["FILE"] == expected_file
    assert normalized["JOBS"]["SYNCHRONIZE"]["ADDITIONAL_FILES"] == expected_additional


@pytest.mark.parametrize(
    "directive,expected_pre,expected_post",
    [
        pytest.param(
            "%PROJDIR%/conf/platforms.yml %PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml",
            ["%PROJDIR%/conf/platforms.yml", "%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml"],
            [],
            id="str_space_separated",
        ),
        pytest.param(
            "%PROJDIR%/conf/platforms.yml,%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml",
            ["%PROJDIR%/conf/platforms.yml", "%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml"],
            [],
            id="str_comma_separated",
        ),
        pytest.param(
            {
                "PRE": "%PROJDIR%/conf/platforms.yml,%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml",
                "POST": "%PROJDIR%/conf/post_%RUN.WORKFLOW,,%.yml",
            },
            ["%PROJDIR%/conf/platforms.yml", "%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml"],
            ["%PROJDIR%/conf/post_%RUN.WORKFLOW,,%.yml"],
            id="dict_pre_and_post",
        ),
    ],
)
def test_parse_custom_conf_directive_preserves_lowercase_placeholder_modifier(
    autosubmit_config,
    directive: str | dict[str, str],
    expected_pre: list[str],
    expected_post: list[str],
) -> None:
    """Custom config parsing keeps ``,,`` modifiers inside placeholders intact."""
    as_conf = autosubmit_config(expid="t000", experiment_data={})
    parsed = as_conf.parse_custom_conf_directive(directive)

    assert parsed["PRE"] == expected_pre
    assert parsed["POST"] == expected_post


def test_normalize_wrappers_and_notify_on_preserve_lowercase_placeholder_modifier(
    autosubmit_config,
) -> None:
    """Wrapper job lists and ``NOTIFY_ON`` do not split on ``,,`` inside placeholders."""
    data = {
        "JOBS": {
            "JOB1": {
                "NOTIFY_ON": "FAILED %ALERT.STATUS,,%",
            },
            "JOB2": {
                "NOTIFY_ON": "FAILED, %ALERT.STATUS,,%",
            },
        },
        "WRAPPERS": {
            "W1": {"JOBS_IN_WRAPPER": "JOB1 %EXTRA.JOB,,%", "TYPE": "vertical"},
            "W2": {"JOBS_IN_WRAPPER": "JOB1, %EXTRA.JOB,,%", "TYPE": "vertical"},
            "W3": {"JOBS_IN_WRAPPER": "['JOB1', '%EXTRA.JOB,,%']", "TYPE": "vertical"},
        },
    }
    as_conf = autosubmit_config(expid="t000", experiment_data=data)
    normalized = as_conf.normalize_variables(data, must_exists=False)

    assert normalized["JOBS"]["JOB1"]["NOTIFY_ON"] == ["FAILED", "%ALERT.STATUS,,%"]
    assert normalized["JOBS"]["JOB2"]["NOTIFY_ON"] == ["FAILED", "%ALERT.STATUS,,%"]
    assert normalized["WRAPPERS"]["W1"]["JOBS_IN_WRAPPER"] == ["JOB1", "%EXTRA.JOB,,%"]
    assert normalized["WRAPPERS"]["W2"]["JOBS_IN_WRAPPER"] == ["JOB1", "%EXTRA.JOB,,%"]
    assert normalized["WRAPPERS"]["W3"]["JOBS_IN_WRAPPER"] == ["JOB1", "%EXTRA.JOB,,%"]


def test_normalize_wrappers_still_rejects_empty_double_comma(autosubmit_config) -> None:
    """Literal ``,,`` outside placeholders is still rejected as an empty job name."""
    data = {
        "JOBS": {"JOB1": {}, "JOB2": {}},
        "WRAPPERS": {
            "W1": {"JOBS_IN_WRAPPER": "JOB1,,JOB2", "TYPE": "vertical"},
        },
    }
    as_conf = autosubmit_config(expid="t000", experiment_data=data)
    with pytest.raises(AutosubmitCritical):
        as_conf._normalize_wrappers_section(data, raise_exception=True)
