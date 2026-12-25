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

from pathlib import Path

import pytest
from ruamel.yaml import YAML

from autosubmit.config.basicconfig import BasicConfig

FOR_CONF = {
    "TEST": "VARIABLEX",
    "TEST2": "VARIABLEY",
    "VAR": ["%NOTFOUND%", "%TEST%", "%TEST2%"],
    "jobs": {
        "job": {
            "FOR": {
                "NAME": "%var%"
            },
            "path": "/something/%NAME%/test.yml"
        }
    }
}

ONE_DIM = {
    "TEST": "VARIABLEX",
    "TEST2": "VARIABLEY",
    "VAR": ["%NOTFOUND%", "%TEST%", "%TEST2%"],
    "JOBS": {
        "JOB": {
            "VARIABLEX": "%TEST%",
            "VARIABLEY": "%TEST2%"
        },
    },
}


def test_substitute_dynamic_variables_yaml_files_short_format_for(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=FOR_CONF)
    as_conf.experiment_data = as_conf.deep_normalize(as_conf.experiment_data)
    as_conf.dynamic_variables = {'VAR': ['%NOTFOUND%', '%TEST%', '%TEST2%']}
    as_conf.experiment_data = as_conf.substitute_dynamic_variables(as_conf.experiment_data)
    assert as_conf.experiment_data['VAR'] == ['%NOTFOUND%', 'VARIABLEX', 'VARIABLEY']


@pytest.mark.skip('no longer references /home/dbeltran/..., but still does not work')
def test_substitute_dynamic_variables_yaml_files_with_for_short_format(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=FOR_CONF)
    as_conf.experiment_data = as_conf.normalize_variables(as_conf.experiment_data, must_exists=True)
    as_conf.experiment_data = as_conf.deep_read_loops(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.substitute_dynamic_variables(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.parse_data_loops(as_conf.experiment_data)

    assert as_conf.experiment_data['VAR'] == ['%NOTFOUND%', 'VARIABLEX', 'VARIABLEY']
    assert as_conf.experiment_data['JOBS']['JOB_VARIABLEX'] == {'ADDITIONAL_FILES': [], 'DEPENDENCIES': {}, 'FILE': '',
                                                                 'NAME': 'VARIABLEX',
                                                                 'PATH': "/something/VARIABLEX/test.yml"}
    assert as_conf.experiment_data['JOBS']['JOB_VARIABLEY'] == {'ADDITIONAL_FILES': [], 'DEPENDENCIES': {}, 'FILE': '',
                                                                 'NAME': 'VARIABLEY',
                                                                 'PATH': "/something/VARIABLEY/test.yml"}
    assert as_conf.experiment_data['JOBS'].get('%NOTFOUND%', None) is None

@pytest.mark.skip('no longer references /home/dbeltran/..., but still does not work')
def test_substitute_dynamic_variables_yaml_files_with_for_short_format_and_custom_config(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=FOR_CONF)
    as_conf.experiment_data = as_conf.normalize_variables(as_conf.experiment_data, must_exists=True)
    as_conf.experiment_data = as_conf.deep_read_loops(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.substitute_dynamic_variables(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.parse_data_loops(as_conf.experiment_data)

    assert as_conf.experiment_data['VAR'] == ['%NOTFOUND%', 'VARIABLEX', 'VARIABLEY']
    assert as_conf.experiment_data['JOBS']['JOB_VARIABLEX'] == {'ADDITIONAL_FILES': [], 'DEPENDENCIES': {}, 'FILE': '',
                                                                 'NAME': 'VARIABLEX',
                                                                 'PATH': "/something/VARIABLEX/test.yml"}
    assert as_conf.experiment_data['JOBS']['JOB_VARIABLEY'] == {'ADDITIONAL_FILES': [], 'DEPENDENCIES': {}, 'FILE': '',
                                                                 'NAME': 'VARIABLEY',
                                                                 'PATH': "/something/VARIABLEY/test.yml"}
    assert as_conf.experiment_data['JOBS'].get('%NOTFOUND%', None) is None


def test_substitute_dynamic_variables_long_format(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=ONE_DIM)
    as_conf.experiment_data = as_conf.normalize_variables(as_conf.experiment_data, must_exists=True)
    as_conf.experiment_data = as_conf.deep_read_loops(as_conf.experiment_data)
    param = as_conf.substitute_dynamic_variables(parameters=as_conf.experiment_data)
    assert param['JOBS']['JOB']['VARIABLEX'] == 'VARIABLEX'
    assert param['JOBS']['JOB']['VARIABLEY'] == 'VARIABLEY'


def test_substitute_keys_short_strings(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=ONE_DIM)
    result = as_conf._substitute_keys(
        ["%A%/bar/%B%"],
        ("FOO", "%A%/bar/%B%"),
        {"FOO": "%A%/bar/%B%", "A": "a", "B": "b"},
        "%[a-zA-Z0-9_.-]*%",
        1,
        "short",
        {"FOO": "%A%/bar/%B%"},
    )

    assert result == ({'FOO': 'a/bar/b'}, {'A': 'a', 'B': 'b', 'FOO': 'a/bar/b'})


@pytest.mark.parametrize("dynamic_var,variable,expected", [
    ("%variables.Z,,%/bar/%VARIABLES.Y%", {"Z": "Z", "Y": "Y"}, "z/bar/Y"),
    ("%variables.Z,,%/bar/%VARIABLES.Y,,%", {"Z": "Z", "Y": "Y"}, "z/bar/y"),
    ("%variables.Z%/bar/%VARIABLES.Y,,%", {"Z": "Z", "Y": "Y"}, "Z/bar/y"),
    ("%variables.Z^^%/bar/%VARIABLES.Y%", {"Z": "z", "Y": "y"}, "Z/bar/y"),
    ("%variables.Z^^%/bar/%VARIABLES.Y^^%", {"Z": "z", "Y": "y"}, "Z/bar/Y"),
    ("%variables.Z%/bar/%VARIABLES.Y^^%", {"Z": "z", "Y": "y"}, "z/bar/Y"),
    ("%variables.Z^^%/bar/%VARIABLES.Y,,%", {"Z": "z", "Y": "Y"}, "Z/bar/y"),
    ("%variables.Z,,%/bar/%VARIABLES.Y^^%", {"Z": "Z", "Y": "y"}, "z/bar/Y"),
    ("%variables.Z%/bar/%VARIABLES.Y%", {"Z": "z", "Y": "Y"}, "z/bar/Y")
], ids=["Lower case at the start", "Lower case all", "Lower case at the end",
        "Upper case at the start", "Upper case all", "Upper case at the end",
        "Upper then Lower case", "Lower then Upper case", "No change case"])
def test_substitute_keys_upper_lower_strings(autosubmit_config, dynamic_var, variable, expected):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=ONE_DIM)
    result = as_conf._substitute_keys(
        [dynamic_var],
        ("FOO", dynamic_var),
        {"FOO": dynamic_var, "VARIABLES": variable},
        r"%[a-zA-Z0-9_.-]*(\^\^|,,)?%",
        1,
        "short",
        {"FOO": dynamic_var},
        True
    )

    assert result[0] == {"FOO": expected}


def test_substitute_keys_short_strings_dict(autosubmit_config):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=ONE_DIM)
    result = as_conf._substitute_keys(
        ["%variables.Z%/bar/%VARIABLES.Y%"],
        ("FOO", "%variables.Z%/bar/%variables.Y%"),
        {"FOO": "%variables.Z%/bar/%variables.Y%", "VARIABLES": {"Z": "z", "Y": "y"}},
        "%[a-zA-Z0-9_.-]*%",
        1,
        "short",
        {"FOO": "%variables.Z%/bar/%variables.Y%"},
    )

    assert result[0] == {'FOO': 'z/bar/y'}


@pytest.mark.parametrize("test_nested_dict, result_var, result_var_string,", [
     (
        {
            "TEST": "VARIABLEX",
            "TEST2": "variabley",
            "FOO": {
                "BAR": {
                    "VAR": ["%NOTFOUND%", "%TEST,,%", "%TEST2^^%"],
                    "VAR_STRING": "%NOTFOUND% %TEST% %TEST2%"
                }
            }
        },
        ['%NOTFOUND%', 'variablex', 'VARIABLEY'],
        '%NOTFOUND% VARIABLEX variabley'),
    (
        {
            "TEST": "VARIABLEX",
            "TEST2": "VARIABLEY",
            "FOO": {
                "BAR": {
                    "VAR": ["%NOTFOUND%", "%TEST%", "%TEST2%"],
                    "VAR_STRING": "%NOTFOUND% %TEST% %TEST2%"
                }
            }
        },
        ['%NOTFOUND%', 'VARIABLEX', 'VARIABLEY'],
        '%NOTFOUND% VARIABLEX VARIABLEY',
    )
])
def test_substitute_dynamic_variables_yaml_files_upper_lower_case(
        autosubmit_config,
        test_nested_dict,
        result_var,
        result_var_string
):
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data=test_nested_dict)
    as_conf.experiment_data = as_conf.normalize_variables(as_conf.experiment_data, must_exists=True)
    as_conf.experiment_data = as_conf.deep_read_loops(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.substitute_dynamic_variables(as_conf.experiment_data, in_the_end=True)
    as_conf.experiment_data = as_conf.parse_data_loops(as_conf.experiment_data)

    assert as_conf.experiment_data['FOO']['BAR']['VAR'] == result_var
    assert as_conf.experiment_data['FOO']['BAR']['VAR_STRING'] == result_var_string


def test_substitute_placeholders_after_all_files_loaded(autosubmit_config, tmpdir):
    """Test substitution of placeholders after all files have been loaded."""
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data={}
    )
    ca_yml = {
        "model": {
            "version": "first"
        }
    }
    conf_yml = {
        "other_variable": "something",
        "test_in_place": "%other_variable%/%model.version%/%another_other_variable%",
        "test_at_the_end": "%other_variable%/%^model.version%/%another_other_variable%",
        "another_other_variable": "something"
    }
    cz_yml = {
        "model": {
            "version": "last"
        }
    }
    as_conf.conf_folder_yaml = Path(BasicConfig.LOCAL_ROOT_DIR, as_conf.expid, 'conf')
    as_conf.conf_folder_yaml.mkdir(parents=True, exist_ok=True)
    ca_yaml_file = as_conf.conf_folder_yaml / "ca.yml"
    conf_yaml_file = as_conf.conf_folder_yaml / "conf.yml"
    cz_yaml_file = as_conf.conf_folder_yaml / "cz.yml"
    with open(ca_yaml_file, 'w', encoding="UTF-8") as yaml_file:
        YAML().dump(ca_yml, yaml_file)
    with open(conf_yaml_file, 'w', encoding="UTF-8") as yaml_file:
        YAML().dump(conf_yml, yaml_file)
    with open(cz_yaml_file, 'w', encoding="UTF-8") as yaml_file:
        YAML().dump(cz_yml, yaml_file)
    as_conf = autosubmit_config(
        expid='a000',
        experiment_data={}
    )

    as_conf.reload()

    assert 'TEST_IN_PLACE' not in as_conf.experiment_data
    assert 'TEST_AT_THE_END' not in as_conf.experiment_data

    # Load the YAML files
    as_conf.reload(force_load=True)

    assert as_conf.experiment_data["TEST_IN_PLACE"] == "something/first/something"
    assert as_conf.experiment_data["TEST_AT_THE_END"] == "something/last/something"


def test_substitute_standalone_upper_lower_placeholders(autosubmit_config) -> None:
    """Placeholders with only ``,,`` or ``^^`` modifiers are detected and substituted."""
    data = {
        "DEFAULT": {"EXPID": "a000", "HPCARCH": "BSC-MARENOSTRUM5"},
        "SECTION": {"MIXED": "Watermelon", "LOWER": "model"},
        "ONLY_LOWER": "%SECTION.MIXED,,%",
        "ONLY_UPPER": "%SECTION.LOWER^^%",
        "ONLY_SPECIAL_LOWER": "%^SECTION.MIXED,,%",
        "ONLY_SPECIAL_UPPER": "%^SECTION.LOWER^^%",
        "JOBS": {
            "SYNCHRONIZE": {
                "FILE": (
                    "templates/synchronize.tmpl.sh "
                    "platforms/%DEFAULT.HPCARCH,,%/environment.sh "
                    "platforms/%DEFAULT.HPCARCH,,%/functions.sh"
                ),
                "SINGLE": "platforms/%DEFAULT.HPCARCH,,%/only.sh",
            },
            "SINGLE_FILE": {
                "FILE": "platforms/%DEFAULT.HPCARCH,,%/run.sh",
            },
        },
    }
    as_conf = autosubmit_config(expid="a000", experiment_data=data)
    as_conf.experiment_data = as_conf.normalize_variables(
        as_conf.experiment_data, must_exists=True
    )
    as_conf.experiment_data = as_conf.deep_read_loops(as_conf.experiment_data)
    as_conf.experiment_data = as_conf.substitute_dynamic_variables(
        as_conf.experiment_data, in_the_end=True
    )

    assert as_conf.experiment_data["ONLY_LOWER"] == "watermelon"
    assert as_conf.experiment_data["ONLY_UPPER"] == "MODEL"
    assert as_conf.experiment_data["ONLY_SPECIAL_LOWER"] == "watermelon"
    assert as_conf.experiment_data["ONLY_SPECIAL_UPPER"] == "MODEL"
    assert as_conf.experiment_data["JOBS"]["SYNCHRONIZE"]["FILE"] == (
        "templates/synchronize.tmpl.sh"
    )
    assert as_conf.experiment_data["JOBS"]["SYNCHRONIZE"]["ADDITIONAL_FILES"] == [
        "platforms/bsc-marenostrum5/environment.sh",
        "platforms/bsc-marenostrum5/functions.sh",
    ]
    assert as_conf.experiment_data["JOBS"]["SYNCHRONIZE"]["SINGLE"] == (
        "platforms/bsc-marenostrum5/only.sh"
    )
    assert as_conf.experiment_data["JOBS"]["SINGLE_FILE"]["FILE"] == (
        "platforms/bsc-marenostrum5/run.sh"
    )
    assert as_conf.experiment_data["JOBS"]["SINGLE_FILE"]["ADDITIONAL_FILES"] == []


def test_reload_with_case_modifiers_in_custom_config_and_job_files(
    autosubmit_config,
) -> None:
    """Reload resolves ``,,`` / ``^^`` placeholders in ``CUSTOM_CONFIG`` and ``JOBS.*.FILE``."""
    as_conf = autosubmit_config(expid="a000", experiment_data={})
    exp_dir = Path(BasicConfig.LOCAL_ROOT_DIR, as_conf.expid)
    conf_dir = exp_dir / "conf"
    proj_conf_dir = exp_dir / "proj" / "project_files" / "conf"
    conf_dir.mkdir(parents=True, exist_ok=True)
    proj_conf_dir.mkdir(parents=True, exist_ok=True)

    minimal_yml = {
        "DEFAULT": {
            "EXPID": "a000",
            "HPCARCH": "BSC-MARENOSTRUM5",
            "CUSTOM_CONFIG": {
                "PRE": [
                    "%PROJDIR%/conf/workflow.yml",
                    "%PROJDIR%/conf/jobs_%RUN.WORKFLOW,,%.yml",
                ]
            },
        },
        "PROJECT": {
            "PROJECT_TYPE": "none",
            "PROJECT_DESTINATION": "project_files",
        },
    }
    workflow_yml = {
        "RUN": {
            "WORKFLOW": "ECEARTH",
        }
    }
    jobs_yml = {
        "JOBS": {
            "SYNCHRONIZE": {
                "FILE": (
                    "templates/synchronize.tmpl.sh "
                    "platforms/%DEFAULT.HPCARCH,,%/environment.sh "
                    "unit_tests/utils.sh "
                    "platforms/common_functions.sh "
                    "platforms/%DEFAULT.HPCARCH,,%/functions.sh "
                    "%DEFAULT.EXPID%_experiment.yml"
                ),
                "UPPER_TAG": "%RUN.WORKFLOW^^%",
                "RUNNING": "once",
            }
        }
    }

    yaml = YAML()
    with (conf_dir / "minimal.yml").open("w", encoding="UTF-8") as fh:
        yaml.dump(minimal_yml, fh)
    with (proj_conf_dir / "workflow.yml").open("w", encoding="UTF-8") as fh:
        yaml.dump(workflow_yml, fh)
    with (proj_conf_dir / "jobs_ecearth.yml").open("w", encoding="UTF-8") as fh:
        yaml.dump(jobs_yml, fh)

    as_conf = autosubmit_config(expid="a000", experiment_data={})
    as_conf.reload(force_load=True)

    sync_job = as_conf.experiment_data["JOBS"]["SYNCHRONIZE"]
    assert sync_job["FILE"] == "templates/synchronize.tmpl.sh"
    assert sync_job["ADDITIONAL_FILES"] == [
        "platforms/bsc-marenostrum5/environment.sh",
        "unit_tests/utils.sh",
        "platforms/common_functions.sh",
        "platforms/bsc-marenostrum5/functions.sh",
        "a000_experiment.yml",
    ]
    assert sync_job["UPPER_TAG"] == "ECEARTH"


def test_parse_data_loops_preserves_case_modifiers(autosubmit_config) -> None:
    """``FOR`` loops detect and preserve ``,,`` / ``^^`` modifiers in loop values."""
    data = {
        "ARCH": "BSC-MARENOSTRUM5",
        "JOBS": {
            "TASK": {
                "FOR": {
                    "NAME": ["a", "b"],
                    "SCRIPT_PATH": [
                        "platforms/%ARCH,,%/a.sh",
                        "platforms/%ARCH^^%/b.sh",
                    ],
                },
                "RUNNING": "once",
            }
        },
    }
    as_conf = autosubmit_config(expid="a000", experiment_data=data)
    result = as_conf.unify_conf(current_data={}, new_data=data)

    assert result["JOBS"]["TASK_A"]["SCRIPT_PATH"] == "platforms/bsc-marenostrum5/a.sh"
    assert result["JOBS"]["TASK_B"]["SCRIPT_PATH"] == "platforms/BSC-MARENOSTRUM5/b.sh"
