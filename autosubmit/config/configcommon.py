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

import collections
import copy
import json
import locale
import numbers
import os
import pwd
import re
import shutil
import subprocess
import traceback
from collections import defaultdict
from collections.abc import Iterable
from contextlib import suppress
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from bscearth.utils.date import date2str, parse_date
from pyparsing import nested_expr
from ruamel.yaml import YAML

from autosubmit.config.basicconfig import REFERENCE_PATTERN, BasicConfig
from autosubmit.config.runtime import RuntimeConfig
from autosubmit.config.utils import as_bool, as_mapping
from autosubmit.config.yamlparser import YAMLParser, YAMLParserFactory
from autosubmit.helpers.enums import ChunkUnit
from autosubmit.job.job_common import (
    parse_start_conditions,
    split_start_condition_tokens,
)
from autosubmit.job.job_utils import calendar_chunk_section
from autosubmit.log.log import AutosubmitCritical, AutosubmitError, Log
from autosubmit.platforms.platform_type import PlatformType
from autosubmit.utils import validate_dependencies

if TYPE_CHECKING:
    from autosubmit.job.job_list import JobList
    from autosubmit.platforms.platform import Platform


_DEPENDENCY_CHARS = "-+*["
"""Characters to check the dependency of a job"""


class AutosubmitConfig:
    """Class to handle experiment configuration coming from a file or database.

    :param expid: The experiment identifier.
    """

    def __init__(self, expid: str):
        self.data_changed = False
        self.ignore_undefined_platforms = False
        self.ignore_file_path = False
        self.expid: str = expid
        if not Path(BasicConfig.LOCAL_ROOT_DIR, expid).exists():
            raise OSError(f"Experiment {expid} does not exist")
        self.parser_factory = YAMLParserFactory()
        self.experiment_data: dict = {}
        self.last_experiment_data: dict = {}
        self.data_loops: set = set()

        self.current_loaded_files: dict = {}
        self.conf_folder_yaml = Path(BasicConfig.LOCAL_ROOT_DIR, expid, "conf")
        if not Path(BasicConfig.LOCAL_ROOT_DIR, expid, "conf").exists():
            raise OSError(f"Experiment {expid}/conf does not exist")
        self.wrong_config: dict = defaultdict(list)
        self.warn_config: dict = defaultdict(list)
        self.dynamic_variables: dict = {}
        self.special_dynamic_variables: dict = {}  # variables that will be substituted after all files are loaded
        self.starter_conf: dict = {}
        self.misc_files: list = []
        self.misc_data: dict = {}
        self.default_parameters: dict = {}
        self.metadata_folder = Path(self.conf_folder_yaml) / "metadata"
        self._platforms_parser = None
        self._platforms_parser_file = None
        self._exp_parser_file = None
        self._conf_parser_file = None
        self.hpcarch: str | None = None

    @property
    def jobs_data(self) -> dict[str, Any]:
        try:
            return self.experiment_data["JOBS"]
        except KeyError:
            raise AutosubmitCritical(
                "JOBS section not found in configuration file", 7014
            )
        except Exception as exc:
            raise AutosubmitCritical(f"Error while reading JOBS section: {exc}", 7014)

    @property
    def platforms_data(self) -> dict[str, Any]:
        try:
            hpcarch = str(
                self.experiment_data.get("DEFAULT", {}).get("HPCARCH", "")
            ).lower()
            platforms = self.experiment_data.get("PLATFORMS")
            if platforms is None:
                if hpcarch == PlatformType.LOCAL:
                    # DEFAULT.HPCARCH is LOCAL and no defined platform, return empty dict
                    return {}
                raise AutosubmitCritical(
                    "PLATFORMS section not found in configuration file", 7014
                )
            if not isinstance(platforms, dict):
                raise AutosubmitCritical(
                    "PLATFORMS section is malformed in configuration file", 7014
                )
            return platforms
        except AutosubmitCritical:
            raise
        except Exception as exc:
            raise AutosubmitCritical(
                f"Error while reading PLATFORMS section: {exc}", 7014
            )

    @property
    def runtime(self) -> RuntimeConfig:
        """Parsed ``RUNTIME`` section of the experiment configuration.

        :return: The runtime configuration with normalized values and defaults.
        """
        return RuntimeConfig.from_experiment_data(self.experiment_data)

    def is_recovery_threads_disabled(self, platform_name: str | None) -> bool:
        """Whether the recovery threads are disabled for the given platform.

        :param platform_name: Name of the platform (case-insensitive).
        :return: ``True`` when ``DISABLE_RECOVERY_THREADS`` is enabled for the platform.
        """
        if not platform_name:
            return False
        platforms = as_mapping(self.experiment_data.get("PLATFORMS"), "PLATFORMS")
        platforms_by_name = {name.upper(): data for name, data in platforms.items()}
        platform_data = as_mapping(
            platforms_by_name.get(platform_name.upper()), f"PLATFORMS.{platform_name}"
        )
        return as_bool(
            platform_data.get("DISABLE_RECOVERY_THREADS"),
            False,
            f"PLATFORMS.{platform_name}.DISABLE_RECOVERY_THREADS",
        )

    def get_wrapper_export(self, wrapper=None) -> str:
        """Returns modules variable from the wrapper

        :return: wrapper report.
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "EXPORT", self.experiment_data.get("WRAPPERS", {}).get("EXPORT", "")
        )

    def get_project_submodules_depth(self) -> list[int]:
        """Returns the max depth of the submodule at the moment of cloning.

        The default is -1 (no limit).

        :return: depth
        """
        git_data = self.experiment_data.get("GIT", {})
        unparsed_depth = git_data.get("PROJECT_SUBMODULES_DEPTH", "-1")
        if "[" in unparsed_depth and "]" in unparsed_depth:
            unparsed_depth = unparsed_depth.strip("[]")
            depth = [int(x) for x in unparsed_depth.split(",")]
        else:
            try:
                depth = [int(unparsed_depth)]
            except TypeError:
                Log.warning(
                    "PROJECT_SUBMODULES_DEPTH is not an integer neither a int. Using default value -1"
                )
                depth = []
        return depth

    def get_full_config_as_json(self):
        """Return config as json object"""
        try:
            return json.dumps(self.experiment_data)
        except Exception as e:
            Log.warning(
                f"Autosubmit was not able to retrieve and save the configuration "
                f"into the historical database: {str(e)}"
            )
            return ""

    def get_project_dir(self) -> str:
        """Returns experiment's project destination directory.

        The returned directory will include the local root directory, expid,
        project directory, and the destination (i.e. absolute directory).

        :return: experiment's project directory
        """
        dir_templates = Path(
            BasicConfig.LOCAL_ROOT_DIR,
            self.expid,
            BasicConfig.LOCAL_PROJ_DIR,
            self.get_project_destination(),
        )
        return str(dir_templates)

    def get_section(
        self, section: list[str], d_value: str | Any = "", must_exists=False
    ) -> str | dict | numbers.Number:
        """Gets any section.

        If it does not exist in the dictionary it returns ``d_value``, or and error if it must exist.

        :param section: section to get
        :param d_value: default value to return if section does not exist
        :param must_exists: if true, error is raised if section does not exist
        :return: section value
        """
        section = [s.upper() for s in section]
        # For text readability
        section_str = str(section[0])
        for sect in section[1:]:
            section_str += "." + str(sect)
        current_level: str | dict = self.experiment_data.get(section[0], "")
        for param in section[1:]:
            if current_level:
                if type(current_level) is dict:
                    current_level = current_level.get(param, d_value)
                else:
                    if must_exists:
                        raise AutosubmitCritical(
                            f"[INDEX ERROR], {section_str} must exists. Check that {str(current_level)} is an section that exists.",
                            7014,
                        )
        if must_exists and (
            current_level is None
            or (
                not isinstance(current_level, numbers.Number)
                and len(current_level) == 0
            )
        ):
            raise AutosubmitCritical(
                f"{section_str} must exists. Check that subsection {str(current_level)} exists.",
                7014,
            )
        if current_level is None or (
            not isinstance(current_level, numbers.Number) and len(current_level) == 0
        ):
            return d_value
        return current_level

    def get_wchunkinc(self, section: str) -> str:
        """Gets the chunk increase to wallclock.

        :param section: job type
        :return: wallclock increase per chunk
        """
        return self.jobs_data.get(section, {}).get("WCHUNKINC", "")

    def get_current_user(self, section: str) -> str:
        """Returns the user to be changed from platform config file.
        This function is used by the autosubmit API.

        :return: migrate user to
        """
        return self.get_section([section, "USER"], "")

    def get_current_host(self, section: str) -> str:
        """Returns the user to be changed from platform config file.
        This function might be used for autosubmit API after complete migration of `AutosubmitConfigParser`.

        :return: migrate user to
        """
        return self.get_section([section, "HOST"], "")

    def get_current_project(self, section: str) -> str:
        """Returns the project to be changed from platform config file.
        This function is used by the autosubmit API.

        :return: migrate user to
        """
        return self.get_section([section, "PROJECT"], "")

    def set_new_user(self, section: str, new_user: str) -> None:
        """Sets new user for given platform.
        This function is used by the autosubmit API.

        :param new_user:
        :param section: platform name
        """

        with open(self._platforms_parser_file) as p_file:
            content_line = p_file.readline()
            content_to_mod = ""
            content = ""
            mod = False
            while content_line:
                if re.search(section, content_line):
                    mod = True
                if mod:
                    content_to_mod += content_line
                else:
                    content += content_line
                content_line = p_file.readline()
        if mod:
            old_user = self.get_current_user(section)
            content_to_mod = content_to_mod.replace(
                re.search("USER:.*", content_to_mod).group(0)[1:], "USER: " + new_user
            )
            content_to_mod = content_to_mod.replace(
                re.search("USER_TO:.*", content_to_mod).group(0)[1:],
                "USER_TO: " + old_user,
            )
        with open(self._platforms_parser_file, "w") as file:
            file.write(content)
            file.write(content_to_mod)

    def show_messages(self) -> bool:

        if (
            len(list(self.warn_config.keys())) == 0
            and len(list(self.wrong_config.keys())) == 0
        ):
            Log.result("Configuration files OK\n")
        elif (
            len(list(self.warn_config.keys())) > 0
            and len(list(self.wrong_config.keys())) == 0
        ):
            Log.result("Configuration files contain some issues ignored")
        if len(list(self.warn_config.keys())) > 0:
            message = "In Configuration files:\n"
            for section in self.warn_config:
                message += f"Issues in [{section}] config file:"
                for parameter in self.warn_config[section]:
                    message += f"\n[{parameter[0]}] {parameter[1]} "
                message += "\n"
            Log.printlog(message, 6013)

        if len(list(self.wrong_config.keys())) > 0:
            message = "On Configuration files:\n"
            for section in self.wrong_config:
                message += f"Critical Issues on [{section}] config file:"
                for parameter in self.wrong_config[section]:
                    message += f"\n[{parameter[0]}] {parameter[1]}"
                message += "\n"
            raise AutosubmitCritical(message, 7014)
        return True

    def deep_normalize(
        self, data: dict[str, Any] | collections.abc.Mapping
    ) -> dict[str, Any]:
        """Normalize a nested dictionary or similar mapping to uppercase.

        This function recursively iterates through a dictionary, converting all keys to uppercase.
        If a value is a dictionary, it calls itself recursively to normalize the nested dictionary.
        If a value is a list, it iterates through the list and normalizes any dictionaries keys within it.
        Other types of values are added to the normalized dictionary as is.

        :param data: The dictionary to normalize.
        :return: A new dictionary with all keys normalized to uppercase.
        """
        normalized_data = {}
        with suppress(Exception):
            for key, val in data.items():
                normalized_key = str(key).upper()
                if isinstance(val, collections.abc.Mapping):
                    normalized_data[normalized_key] = self.deep_normalize(val)
                elif isinstance(val, list):
                    normalized_list = []
                    for item in val:
                        if isinstance(item, collections.abc.Mapping):
                            normalized_list.append(self.deep_normalize(item))
                        else:
                            normalized_list.append(item)
                    normalized_data[normalized_key] = normalized_list
                else:
                    normalized_data[normalized_key] = val
        return normalized_data

    def deep_update(self, unified_config: dict, new_dict: dict) -> dict:
        """Update a nested dictionary or similar mapping.
        Modify ``source`` in place.
        """
        if not isinstance(unified_config, collections.abc.Mapping):
            unified_config = {}
        for key in new_dict:
            if key not in unified_config:
                unified_config[key] = ""
        for key, val in new_dict.items():
            if isinstance(val, collections.abc.Mapping):
                tmp = self.deep_update(unified_config.get(key, {}), val)
                unified_config[key] = tmp
            elif isinstance(val, list):
                if len(val) > 0 and isinstance(val[0], collections.abc.Mapping):
                    unified_config[key] = val
                else:
                    current_list = unified_config.get(key, [])
                    if current_list != val:
                        unified_config[key] = val
            else:
                unified_config[key] = val
        return unified_config

    def normalize_variables(
        self, data: dict, must_exists: bool, raise_exception: bool = False
    ) -> dict:
        """Apply some memory internal variables to normalize its format. (right now only dependencies)

        :param data: The input data dictionary to normalize.
        :param must_exists: If false, add the sections that are not present in the data dictionary.
        :param raise_exception: If true, raise exception on errors. It is only True after all data is loaded.
        :return: The normalized data dictionary.
        """
        data = self.deep_normalize(data)
        self._normalize_default_section(data)
        self._normalize_wrappers_section(data, raise_exception)
        self._normalize_jobs_section(data, must_exists)
        self._normalize_storage(data)

        return data

    @staticmethod
    def _normalize_storage(data: dict[str, Any]) -> None:
        """Normalize the storage section to a consistent lowercase type.

        :param data: Experiment configuration dictionary to normalize in place.
        """
        storage = data.get("STORAGE", {})
        storage_type = storage.get("TYPE", "sqlite").lower()
        data["STORAGE"] = storage
        data["STORAGE"]["TYPE"] = storage_type

    def _normalize_default_section(self, data_fixed: dict) -> None:
        default_section = data_fixed.get("DEFAULT", {})
        if "HPCARCH" in default_section:
            data_fixed["DEFAULT"]["HPCARCH"] = default_section["HPCARCH"].upper()
        if "CUSTOM_CONFIG" in default_section:
            with suppress(Exception):
                data_fixed["DEFAULT"]["CUSTOM_CONFIG"] = self.convert_list_to_string(
                    default_section["CUSTOM_CONFIG"]
                )

    @staticmethod
    def _normalize_jobs_in_wrapper(
        wrapper: str,
        wrapper_data: dict[str, Any],
        job_sections: Iterable[str],
        raise_exception: bool,
    ) -> None:
        """Normalize the JOBS_IN_WRAPPER field for a wrapper.

        Ensure the wrapper includes a non-empty list of valid job section names,
        optionally raising if the field is missing or invalid.
        :param wrapper: The name of the wrapper being normalized.
        :param wrapper_data: The data dictionary for the specific wrapper.
        :param job_sections: The valid job section names to check against.
        :param raise_exception: If true, raise an exception on errors. It is only True after all data is loaded.
        """
        jobs_in_wrapper = wrapper_data.get("JOBS_IN_WRAPPER", None)

        if raise_exception and not jobs_in_wrapper:
            raise AutosubmitCritical(
                f"JOBS_IN_WRAPPER in WRAPPERS.{wrapper} is missing or empty. This is a mandatory parameter.",
                7014,
            )

        elif (
            raise_exception
            and not isinstance(jobs_in_wrapper, list)
            and not isinstance(jobs_in_wrapper, str)
        ):
            raise AutosubmitCritical(
                f"JOBS_IN_WRAPPER in WRAPPERS.{wrapper} must be a list or a string",
                7014,
            )

        if isinstance(jobs_in_wrapper, str):
            # if it is a list in string format (due to "%" in the string).
            if "[" in jobs_in_wrapper:
                jobs_in_wrapper = (
                    jobs_in_wrapper.strip("[]")
                    .replace("'", "")
                    .replace(" ", "")
                    .replace(",", " ")
                )
            if "," in jobs_in_wrapper:
                jobs_in_wrapper = jobs_in_wrapper.split(",")
            elif "&" in jobs_in_wrapper:
                jobs_in_wrapper = jobs_in_wrapper.split("&")
            else:
                jobs_in_wrapper = jobs_in_wrapper.split()

        sanitized_jobs_in_wrapper = []
        for job in jobs_in_wrapper:
            if isinstance(job, str):
                sanitized_jobs_in_wrapper.append(job.upper().strip())
            else:
                sanitized_jobs_in_wrapper.append(job)

        if raise_exception:
            for element in sanitized_jobs_in_wrapper:
                if not isinstance(element, str):
                    raise AutosubmitCritical(
                        f"JOBS_IN_WRAPPER in WRAPPERS.{wrapper} must be a list of strings",
                        7014,
                    )
                elif len(element) == 0:
                    raise AutosubmitCritical(
                        f"JOBS_IN_WRAPPER in WRAPPERS.{wrapper} contains empty job names ( check for double ,, or double && )",
                        7014,
                    )
                elif element not in job_sections:
                    Log.warning(
                        f"JOBS_IN_WRAPPER in WRAPPERS.{wrapper} contains job: {element} that is not defined in JOBS section"
                    )

        wrapper_data["JOBS_IN_WRAPPER"] = sanitized_jobs_in_wrapper

    def is_section_in_any_wrapper(self, section: str) -> bool:
        """Return True if the section appears in any wrapper's JOBS_IN_WRAPPER.

        :param section: The job section name to look up.
        :return: True if the section is found in at least one wrapper, False otherwise.
        """
        return any(
            isinstance(wrapper_data, dict)
            and section in wrapper_data.get("JOBS_IN_WRAPPER", [])
            for wrapper_data in self.experiment_data.get("WRAPPERS", {}).values()
        )

    @staticmethod
    def _normalize_wrappers_section(
        data_fixed: dict, raise_exception: bool = False
    ) -> None:
        """Normalize the WRAPPERS section to a consistent format so there is no issues during runtime.

        :param data_fixed: The input data dictionary to normalize.
        :param raise_exception: If true, raise exception on errors. It is only True after all data is loaded.
        """
        wrappers = data_fixed.get("WRAPPERS", {})
        for wrapper, wrapper_data in wrappers.items():
            if isinstance(wrapper_data, dict):
                AutosubmitConfig._normalize_jobs_in_wrapper(
                    wrapper,
                    wrapper_data,
                    data_fixed.get("JOBS", {}).keys(),
                    raise_exception,
                )
                if "TYPE" in wrapper_data:
                    data_fixed["WRAPPERS"][wrapper]["TYPE"] = str(
                        wrapper_data["TYPE"]
                    ).lower()
                elif raise_exception:
                    raise AutosubmitCritical(
                        f"TYPE in WRAPPERS.{wrapper} is missing. This is a mandatory parameter.",
                        7014,
                    )

    @staticmethod
    def _normalize_notify_on(data_fixed: dict, job_section) -> None:
        """Normalize the NOTIFY_ON section to a consistent format."""
        notify_on = data_fixed["JOBS"][job_section].get("NOTIFY_ON", "")
        if notify_on:
            if type(notify_on) is str:
                if "," in notify_on:
                    notify_on = notify_on.split(",")
                else:
                    notify_on = notify_on.split()
            data_fixed["JOBS"][job_section]["NOTIFY_ON"] = [
                status.strip(" ").upper() for status in notify_on
            ]

    def _normalize_jobs_section(self, data_fixed: dict, must_exists: bool) -> None:
        """Normalize the ``JOBS`` section of the experiment data in place.

        :param data_fixed: Experiment data whose ``JOBS`` section is normalized.
        :param must_exists: Whether the jobs section must be created even when missing.
        """
        for job, job_data in data_fixed.get("JOBS", {}).items():
            if "DEPENDENCIES" in job_data or must_exists:
                data_fixed["JOBS"][job]["DEPENDENCIES"] = self._normalize_dependencies(
                    job_data.get("DEPENDENCIES", {}), job
                )

            if "CUSTOM_DIRECTIVES" in job_data:
                custom_directives = job_data.get("CUSTOM_DIRECTIVES", "")
                if isinstance(custom_directives, list):
                    custom_directives = str(custom_directives)
                if type(custom_directives) is str:
                    data_fixed["JOBS"][job]["CUSTOM_DIRECTIVES"] = str(
                        custom_directives
                    )
                else:
                    data_fixed["JOBS"][job]["CUSTOM_DIRECTIVES"] = custom_directives

            if "FILE" in job_data or must_exists:
                files = self._normalize_files(job_data.get("FILE", ""))
                data_fixed["JOBS"][job]["FILE"] = files[0].strip(" ")
                if len(files) > 1:
                    data_fixed["JOBS"][job]["ADDITIONAL_FILES"] = [
                        file.strip(" ") for file in files[1:]
                    ]

            if "ADDITIONAL_FILES" not in data_fixed["JOBS"][job] and must_exists:
                data_fixed["JOBS"][job]["ADDITIONAL_FILES"] = []

            if "WALLCLOCK" in job_data:
                self._normalize_wallclock(data_fixed)

            if "PLATFORM" in job_data:
                data_fixed["JOBS"][job]["PLATFORM"] = job_data["PLATFORM"].upper()

            self._normalize_notify_on(data_fixed, job)

    @staticmethod
    def _normalize_wallclock(data_fixed: dict) -> None:
        """Normalize the wallclock time format in the job configuration.

        This method iterates through the jobs in the provided data dictionary and checks the format of the "WALLCLOCK" value.
        If the wallclock time is in "HH:MM:SS" format, it truncates it to "HH:MM" and logs a warning.

        :param data_fixed: The dictionary containing job configurations.
        """
        for job in data_fixed.get("JOBS", {}):
            wallclock = data_fixed["JOBS"][job].get("WALLCLOCK", "")
            if wallclock and re.match(r"^\d{1,2}:\d{2}:\d{2}$", wallclock):
                # Truncate SS to "HH:MM"
                Log.warning(
                    f"Wallclock {wallclock} is in HH:MM:SS format. Autosubmit does not support the seconds. Truncating to HH:MM"
                )
                data_fixed["JOBS"][job]["WALLCLOCK"] = ":".join(
                    wallclock.split(":")[:2]
                )

    @staticmethod
    def _parse_start_condition_value(
        status: str | list[str] | tuple[str, ...] | None,
        job_name: str | None,
    ) -> list[str]:
        """Return the canonical status names configured for a dependency.

        The value can be a status name, a comma or whitespace separated string, or a list of
        those. Empty tokens are ignored.

        :param status: Raw ``STATUS``/``ACCEPTED_STATUSES`` value.
        :param job_name: Name of the job the dependency belongs to, used in messages.
        :return: Canonical status names, or an empty list when the status is absent.
        :raises AutosubmitCritical: If a status is not a valid start condition.
        """
        if status is None:
            return []
        values = status if isinstance(status, (list, tuple)) else [status]
        tokens: list[str] = []
        for value in values:
            if not isinstance(value, str):
                raise AutosubmitCritical(
                    f"Invalid STATUS '{value}' in the dependencies of job '{job_name}'. "
                    "Use a status name or a list of status names.",
                    7014,
                )
            for token in split_start_condition_tokens(value):
                if token.endswith("?"):
                    raise AutosubmitCritical(
                        f"The '?' suffix in the dependencies of job '{job_name}' is no longer "
                        "supported. Use an explicit STATUS list instead, for example "
                        "STATUS: FINISHED when failures should be accepted.",
                        7014,
                    )
                tokens.append(token)
        if not tokens:
            return []
        try:
            return parse_start_conditions(tokens)
        except ValueError as error:
            raise AutosubmitCritical(
                f"{error} Check the dependencies of job '{job_name}'.",
                7014,
            ) from error

    _START_CONDITION_KEYS = frozenset({
        "STATUS",
        "ACCEPTED_STATUSES",
        "FROM_STEP",
        "FAIL_OK",
        "OPTIONAL",
        "WEAK",
        "DATES_FROM",
        "MEMBERS_FROM",
        "CHUNKS_FROM",
        "SPLITS_FROM",
        "DATES_TO",
        "MEMBERS_TO",
        "CHUNKS_TO",
        "SPLITS_TO",
    })
    """Dependency keys that are normalized to uppercase."""

    @staticmethod
    def _normalize_start_condition_block(block: dict, job_name: str | None) -> None:
        """Normalize start conditions in a dependency block and its nested filters.

        :param block: Dependency data, possibly with nested ``*_FROM`` filters.
        :param job_name: Name of the job the dependency belongs to, used in messages.
        :raises AutosubmitCritical: If a status is not a valid start condition or a legacy
            ``FAIL_OK``/``OPTIONAL``/``WEAK`` flag is enabled.
        """
        for key in list(block):
            if isinstance(key, str) and key.upper() in AutosubmitConfig._START_CONDITION_KEYS:
                block[key.upper()] = block.pop(key)
        if "STATUS" in block:
            if "ACCEPTED_STATUSES" in block:
                raise AutosubmitCritical(
                    f"Both STATUS and ACCEPTED_STATUSES are set in the dependencies of job "
                    f"'{job_name}'. Use only STATUS.",
                    7014,
                )
            block["ACCEPTED_STATUSES"] = block.pop("STATUS")
        statuses = AutosubmitConfig._parse_start_condition_value(
            block.pop("ACCEPTED_STATUSES", None), job_name
        )
        if statuses:
            block["ACCEPTED_STATUSES"] = ",".join(statuses)
        for key in ("FAIL_OK", "OPTIONAL", "WEAK"):
            if key not in block:
                continue
            value = block.pop(key)
            if isinstance(value, str):
                enabled = (
                    as_bool(
                        value,
                        default=True,
                        name=f"{key} in the dependencies of job '{job_name}'",
                    )
                    if value
                    else False
                )
            else:
                enabled = bool(value)
            if enabled:
                raise AutosubmitCritical(
                    f"{key} is no longer supported in the dependencies of job '{job_name}'. "
                    "Use an explicit STATUS list instead, for example STATUS: FINISHED when "
                    "failures should be accepted.",
                    7014,
                )
        for value in block.values():
            if isinstance(value, dict):
                AutosubmitConfig._normalize_start_condition_block(value, job_name)

    @staticmethod
    def _normalize_dependencies(dependencies: str | dict, job_name: str | None = None) -> dict:
        """Normalize the dependencies to a consistent format.

        This function takes a string or dictionary of dependencies and normalizes them to a dictionary format.
        If the input is a string, it splits the string by spaces and converts each dependency to uppercase.
        If the input is a dictionary, it uppercases the dependency keys and the keyword names and processes
        the status.

        ``STATUS`` accepts one or more status names, as a comma or whitespace separated string, or
        a list. The user-facing ``STATUS`` keyword is mapped to the internal ``ACCEPTED_STATUSES``
        key and the configured statuses are stored as a canonical comma separated string.

        :param dependencies: The dependencies to normalize, either as a string or a dictionary.
        :param job_name: Name of the job the dependencies belong to, used in error messages.
        :return: A dictionary with normalized dependencies.
        :raises AutosubmitCritical: If a ``STATUS`` is not a valid start condition, if a
            dependency name contains a ``?``, or if a legacy ``FAIL_OK``/``OPTIONAL``/``WEAK``
            flag is enabled.
        """
        aux_dependencies: dict[str, Any] = {}
        if isinstance(dependencies, str):
            for dependency in dependencies.upper().split():
                aux_dependencies[dependency] = {}
        elif isinstance(dependencies, dict):
            for dependency, dependency_data in dependencies.items():
                if isinstance(dependency_data, dict):
                    # Keyword names are case-insensitive.
                    dependency_data = {keyword.upper(): value for keyword, value in dependency_data.items()}
                    AutosubmitConfig._normalize_start_condition_block(dependency_data, job_name)
                aux_dependencies[dependency.upper()] = dependency_data

        for dependency in aux_dependencies:
            if "?" in dependency:
                raise AutosubmitCritical(
                    f"The '?' suffix in dependency '{dependency}' of job '{job_name}' is no longer "
                    "supported. Use an explicit STATUS list instead, for example STATUS: FINISHED "
                    "when failures should be accepted.",
                    7014,
                )

        return aux_dependencies

    @staticmethod
    def _normalize_files(files: str | list[str]) -> list[str]:
        """Normalize files to a list of file names

        :param files: list or string of files
        :return: if files are written as str return a list of files
        """
        if type(files) is str:
            if "," in files:
                files = files.split(",")
            elif " " in files:
                files = files.split(" ")
            else:
                files = [files]
        return files

    def dict_replace_value(
        self, d: dict, old: str, new: str, index: int, section_names: list
    ) -> dict:
        current_section = section_names.pop()
        if d.get(current_section, None) is None:
            return d
        if isinstance(d[current_section], dict):
            d[current_section] = self.dict_replace_value(
                d[current_section], old, new, index, section_names
            )
        elif isinstance(d[current_section], list):
            d[current_section][index] = d[current_section][index].replace(
                old[index], new
            )
        elif isinstance(d[current_section], str) and d[current_section] == old:
            d[current_section] = d[current_section].replace(old, new)
        return d

    def convert_list_to_string(self, data):
        """Convert a list to a string"""
        if type(data) is dict:
            for key, val in data.items():
                if isinstance(val, list):
                    data[key] = ",".join(val)
                elif isinstance(val, dict):
                    self.convert_list_to_string(data[key])
        return data

    def load_config_file(
        self, current_folder_data: dict, yaml_file: Path, load_misc=False
    ) -> dict:
        """Load and parse YAML configuration files.

        :param current_folder_data: Current configuration to be updated.
        :param yaml_file: A YAML file to include to the current configuration.
        :param load_misc: Whether to load the ``AS_MISC`` key and children values or no.
        :return: The result configuration data.
        """
        Log.debug(f"Loading YAML: {yaml_file}")
        new_file = AutosubmitConfig.get_parser(self.parser_factory, yaml_file)
        # TODO Figure out why this .copy is needed
        new_file.data = self.normalize_variables(
            new_file.data.copy(), must_exists=False
        )
        custom_config = new_file.data.get("DEFAULT", {}).get("CUSTOM_CONFIG", None)
        if custom_config is not None:
            new_file.data["DEFAULT"]["CUSTOM_CONFIG"] = self.convert_list_to_string(
                custom_config
            )
        # TODO: This was a bit confusing. I thought initially that this meant if ``load_misc``, then we would
        #       load the miscellaneous file/key. But in reality, I believe this means if ``load_misc``, and
        #       we still don't have ``AS_MISC``, then we will add the given YAML file to the list of
        #       ``misc_files``. It might be simpler to have a separate function for this, or append directly.
        new_file.data = self._pin_immutable_variables(new_file.data)
        if new_file.data.get("AS_MISC", False) and not load_misc:
            self.misc_files.append(str(yaml_file))
            new_file.data = {}
        self._delete_autosubmit_calculated_variables(new_file.data)
        return self.unify_conf(current_folder_data, new_file.data)

    # noinspection PyMethodMayBeStatic
    def get_yaml_filenames_to_load(self, yaml_folder, ignore_minimal=False):
        """Get all yaml files in a folder and return a list with the filenames

        :param yaml_folder: folder to search for yaml files
        :param ignore_minimal: ignore minimal files
        :return: list of filenames
        """
        filenames_to_load = []
        if ignore_minimal:
            for yaml_file in sorted(
                [
                    p.resolve()
                    for p in Path(yaml_folder).glob("*")
                    if p.suffix in {".yml", ".yaml"}
                    and not p.name.endswith(("minimal.yml", "minimal.yaml"))
                ]
            ):
                filenames_to_load.append(str(yaml_file))
        else:
            for yaml_file in sorted(
                [
                    p.resolve()
                    for p in Path(yaml_folder).glob("*")
                    if p.suffix in {".yml", ".yaml"}
                ]
            ):
                filenames_to_load.append(str(yaml_file))
        return filenames_to_load

    def load_config_folder(self, current_data, yaml_folder, ignore_minimal=False):
        """Load a config folder and return pre and post config

        :param current_data: current data to be updated
        :param yaml_folder: folder to load config
        :param ignore_minimal: ignore minimal config files
        :return: pre and post config
        """
        filenames_to_load = self.get_yaml_filenames_to_load(yaml_folder, ignore_minimal)
        return self.load_custom_config(current_data, filenames_to_load)

    def parse_custom_conf_directive(self, custom_conf_directive: str | dict | None):
        filenames_to_load: dict = {
            "PRE": [],
            "POST": [],
        }
        if custom_conf_directive is not None:
            # Check if directive is a dictionary
            if type(custom_conf_directive) is not dict:
                if type(custom_conf_directive) is str and custom_conf_directive != "":
                    if "," in custom_conf_directive:
                        filenames_to_load["PRE"] = custom_conf_directive.split(",")
                    else:
                        filenames_to_load["PRE"] = custom_conf_directive.split(" ")
            else:
                if custom_conf_directive.get("PRE", "") != "":
                    if "," in custom_conf_directive["PRE"]:
                        filenames_to_load["PRE"] = custom_conf_directive["PRE"].split(
                            ","
                        )
                    else:
                        filenames_to_load["PRE"] = custom_conf_directive["PRE"].split(
                            " "
                        )
                if custom_conf_directive.get("POST", "") != "":
                    if "," in custom_conf_directive["POST"]:
                        filenames_to_load["POST"] = custom_conf_directive["POST"].split(
                            ","
                        )
                    else:
                        filenames_to_load["POST"] = custom_conf_directive["POST"].split(
                            " "
                        )
        aux_filenames_to_load = filenames_to_load.copy()
        for file_to_load in aux_filenames_to_load["PRE"]:
            if file_to_load in self.current_loaded_files:
                f_list = filenames_to_load["PRE"]
                f_list.remove(file_to_load)
        for file_to_load in aux_filenames_to_load["POST"]:
            if file_to_load in self.current_loaded_files:
                f_list = filenames_to_load["POST"]
                f_list.remove(file_to_load)
        return filenames_to_load

    def unify_conf(self, current_data: dict, new_data: dict) -> dict:
        """Unifies all configuration files into a single dictionary.

        :param current_data: dict with current configuration
        :param new_data: dict with new configuration
        :return: dict with new configuration taking priority over current configuration
        """
        # Basic data
        current_data = self.deep_update(current_data, new_data)
        current_data = self.deep_read_loops(current_data)
        current_data = self.substitute_dynamic_variables(current_data)
        current_data = self.parse_data_loops(current_data)
        return current_data

    def parse_data_loops(self, experiment_data):
        """This function, looks for the FOR keyword, to generates N amount of subsections of the same section.
        Looks for the "NAME" keyword, inside this FOR keyword to determine the name of the new sections
        Experiment_data is the dictionary that contains all the sections, a subsection could be located at the root but also in a nested section

        :param experiment_data: dictionary with all the sections
        :return: Original experiment_data with the sections in the data_loops updated changing the FOR by multiple new sections
        """
        while len(self.data_loops) > 0:
            loops = self.data_loops.pop().split(",")
            pointer_to_last_data = experiment_data
            for section in loops[:-1]:
                pointer_to_last_data = pointer_to_last_data[section]
            section_basename = loops[-1]
            current_data = copy.deepcopy(pointer_to_last_data[loops[-1]])
            # Remove the original section  keyword from original data
            pointer_to_last_data.pop(loops[-1])
            for_sections = current_data.pop("FOR")
            for for_section, for_values in for_sections.items():
                if not isinstance(for_values[0], dict):
                    for_values = str(for_values).strip("[]")
                    for_values = [v.strip("' ") for v in for_values.split(",")]
                for_sections[for_section] = for_values
            for name_index in range(len(for_sections["NAME"])):
                section_ending_name = (
                    section_basename
                    + "_"
                    + str(for_sections["NAME"][name_index].upper())
                )
                if "%" in section_ending_name:
                    Log.warning("Warning: % in a FOR section name, index skipped")
                    continue
                current_data_aux = copy.deepcopy(current_data)
                current_data_aux["NAME"] = for_sections["NAME"][name_index]
                # add the dynamic_var
                self.deep_read_loops(current_data_aux)
                current_data_aux = self.substitute_dynamic_variables(current_data_aux)
                pointer_to_last_data[section_ending_name] = current_data_aux
                try:
                    last_data_section = pointer_to_last_data[section_ending_name]
                    for key, value in for_sections.items():
                        if key != "NAME":
                            last_data_section[key] = value[name_index]
                except IndexError as e:
                    Log.printlog(
                        f"A job has an issue related to a FOR configuration. \n Please revise that the"
                        f" number of elements matches, or if there is an unintended indentation."
                        f"\n Trace: {str(e)}",
                        Log.ERROR,
                    )
                    raise
            # Delete pointer, because we are going to use it in the next loop
            # for a different section, so we need to delete the pointer to
            # avoid overwriting.
            del pointer_to_last_data
        return experiment_data

    # noinspection PyMethodMayBeStatic
    def check_dict_keys_type(self, parameters):
        """Check the type of keys in the parameters dictionary.

        :param parameters: Dictionary containing the parameters of the experiment.
        :return: Type of keys in the parameters dictionary, either "long" or "short".
        """
        # When a key_type is long, there are no dictionaries.
        dict_keys_type = "short"
        if (
            parameters.get("DEFAULT", None)
            or parameters.get("EXPERIMENT", None)
            or parameters.get("JOBS", None)
            or parameters.get("PLATFORMS", None)
        ):
            dict_keys_type = "short"
        else:
            for key, values in parameters.items():
                if "." in key:
                    dict_keys_type = "long"
                    break
                elif isinstance(values, dict):
                    dict_keys_type = "short"
                    break
        return dict_keys_type

    def clean_dynamic_variables(self, pattern) -> None:
        """Resets the local variable of dynamic (or special) variables.

        The ``pattern`` is used to search for dynamic or special variables (they vary
        from normal dynamic by a ``^`` symbol, ``%DYN%`` vs. ``%^SPE%``). Only variables
        whose value matches the given pattern are kept.

        The new dictionary of variable names and values is defined as the local object
        ``self.special_dynamic_variables`` if ``in_the_end`` is ``True``. Otherwise,
        ``self.dynamic_variables``.

        :param pattern: Regex pattern to identify dynamic variables.
        """
        dynamic_variables = {}
        dynamic_variables_ = self.dynamic_variables

        for key, dynamic_var in dynamic_variables_.items():
            # if not placeholder in dynamic_var[1], then it is not a dynamic variable
            if isinstance(dynamic_var, list):
                matching_values = list(
                    filter(
                        lambda value: re.search(pattern, value, flags=re.IGNORECASE),
                        dynamic_var,
                    )
                )
                if matching_values:
                    dynamic_variables[key] = matching_values
            else:
                match = re.search(pattern, str(dynamic_var), flags=re.IGNORECASE)
                if match is not None:
                    dynamic_variables[key] = dynamic_var

        self.dynamic_variables = dynamic_variables

    def substitute_dynamic_variables(
        self,
        parameters: dict[str, Any] | None = None,
        max_deep: int = 25,
        dict_keys_type: str = "",
        in_the_end: bool = False,
    ) -> dict[str, Any]:
        """Substitute dynamic variables in the experiment data.

        This function replaces placeholders in the experiment data with their corresponding values.
        It supports both long (%DEFAULT.EXPID%) and short (DEFAULT[EXPID]) key formats.

        :param dict parameters: Dictionary containing the parameters to be substituted. If None, it will use self.experiment_data.
        :param int max_deep: Maximum depth for recursive substitution. Default is 2+len(self.dynamic_variables).
        :param str dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :param bool in_the_end: Flag to indicate if special dynamic variables should be used. Default is False.

        :returns: Current loaded experiment data  with substituted dynamic variables.
        """
        max_deep += len(self.dynamic_variables)

        dynamic_variables, pattern, start_long = self._initialize_variables()
        if in_the_end:
            dynamic_variables.update(self.special_dynamic_variables)
        if parameters is None:
            parameters = self.deep_parameters_export(self.experiment_data)

        if dict_keys_type == "":
            dict_keys_type = self.check_dict_keys_type(parameters)

        while len(dynamic_variables) > 0 and max_deep > 0:
            validate_dependencies(parameters, self.default_parameters)
            dynamic_variables_, parameters = self._process_dynamic_variables(
                dynamic_variables,
                parameters,
                pattern,
                start_long,
                dict_keys_type,
                in_the_end=in_the_end,
            )
            # check if any value of dynamic_variables_ changed
            if dynamic_variables_ == dynamic_variables:
                break
            dynamic_variables = dynamic_variables_
            max_deep -= 1

        self.dynamic_variables = dynamic_variables

        self.clean_dynamic_variables(pattern)
        return parameters

    def _initialize_variables(self) -> tuple[dict[str, str], str, int]:
        """Initialize dynamic variables.

        :returns: A tuple containing the dynamic variables, the regex pattern, and the start index.
        """
        return copy.deepcopy(self.dynamic_variables), r"%[a-zA-Z0-9_.-]*(\^\^|,,)?%", 1

    def _process_dynamic_variables(
        self,
        dynamic_variables: dict[str, Any],
        parameters: dict[str, Any],
        pattern: str,
        start_long: int,
        dict_keys_type: str,
        in_the_end: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Process and substitute dynamic variables in the given parameters.

        This method iterates over the dynamic variables and substitutes their placeholders
        in the provided parameters dictionary. It supports both long and short key formats
        for dynamic variable substitution.

        :param dynamic_variables: Dictionary of dynamic variables to be processed.
        :param parameters: Dictionary containing the parameters where substitutions will be applied.
        :param pattern: Regex pattern to identify dynamic variable placeholders.
        :param start_long: Start index for long key format substitution.
        :param dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :param in_the_end: Flag indicating whether to include special dynamic variables for substitution.
        :return: A tuple containing the updated dynamic variables and the modified parameters.
        """
        dynamic_variables_ = copy.copy(dynamic_variables)
        for dynamic_var in dynamic_variables.items():
            keys = self._get_keys(dynamic_var, parameters, start_long, dict_keys_type)
            if keys:
                dynamic_variables_, parameters = self._substitute_keys(
                    keys,
                    dynamic_var,
                    parameters,
                    pattern,
                    start_long,
                    dict_keys_type,
                    dynamic_variables_,
                    in_the_end=in_the_end,
                )
        return dynamic_variables_, parameters

    def _get_keys(
        self,
        dynamic_var: tuple[str, Any],
        parameters: dict[str, Any],
        start_long: int,
        dict_keys_type: str,
    ) -> list[Any]:
        """Retrieve keys for dynamic variable substitution.

        :param dynamic_var: The dynamic variable tuple containing the placeholder and its value.
        :param parameters: Dictionary containing the parameters to be substituted.
        :param start_long: Start index for long key format.
        :param dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :returns: List of keys for substitution.
        """
        if dict_keys_type == "long":
            keys = parameters.get(str(dynamic_var[0][start_long:-1]), None)
            if not keys:
                keys = parameters.get(str(dynamic_var[0]), None)
        else:
            keys = dynamic_var[1]
        keys = keys if isinstance(keys, list) else [keys]
        return [key for key in keys if key not in self.default_parameters]

    def _substitute_keys(
        self,
        keys: list[str],
        dynamic_var: tuple[str, Any],
        parameters: dict[str, Any],
        pattern: str,
        start_long: int,
        dict_keys_type: str,
        processed_dynamic_variables: dict[str, Any],
        in_the_end: bool = False,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Substitute dynamic variables in the given keys.

        :param keys: List of keys to be processed.
        :param dynamic_var: Tuple containing the dynamic variable and its value.
        :param parameters: Dictionary containing the parameters to be substituted.
        :param pattern: Regex pattern to identify dynamic variables.
        :param start_long: Start index for long key format.
        :param dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :param processed_dynamic_variables: Dictionary of already processed dynamic variables.
        :param in_the_end: Flag indicating whether to include special dynamic variables for substitution.
        :return: A tuple containing the updated processed dynamic variables and parameters.
        """
        for i, key in enumerate(filter(None, keys)):
            key = str(key)
            matches = list(re.finditer(pattern, key, flags=re.IGNORECASE))[::-1]
            if in_the_end and "^" in key:
                pattern_special_variables = r"%\^[a-zA-Z0-9_.-]*(\^\^|,,)?%"
                matches.extend(
                    list(
                        re.finditer(pattern_special_variables, key, flags=re.IGNORECASE)
                    )[::-1]
                )
            for match in matches:
                value = self._get_substituted_value(
                    key, match, parameters, start_long, dict_keys_type, self.default_parameters
                )
                if value:
                    parameters = self._update_parameters(
                        parameters, dynamic_var, value, i, dict_keys_type
                    )
                    key = value
                    if (
                        len(keys) > 1
                    ):  # Maintain the list of keys if there are more than one
                        keys[i] = key
                        dynamic_var = (dynamic_var[0], keys)
                    else:
                        dynamic_var = (dynamic_var[0], value)
            processed_dynamic_variables[dynamic_var[0]] = dynamic_var[1]
        return processed_dynamic_variables, parameters

    @staticmethod
    def _get_substituted_value(
        key: str,
        match: Any,
        parameters: dict[str, Any],
        start_long: int,
        dict_keys_type: str,
        default_parameters: dict,
    ) -> str | None:
        """Get the substituted value for a dynamic variable in the key.

        :param key: The key containing the dynamic variable.
        :param match: The regex match object for the dynamic variable.
        :param parameters: Dictionary containing the parameters to be substituted.
        :param start_long: Start index for long key format.
        :param dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :return: The key with the substituted value.
        """
        rest_of_key_start = key[: match.start()]
        rest_of_key_end = key[match.end() :]
        key_parts = key[match.start() : match.end()]
        param = parameters
        upper_validate, lower_validate = False, False

        if key_parts.endswith("^^%"):
            key_parts = key_parts.replace("^^", "")
            upper_validate = True
        if key_parts.endswith(",,%"):
            key_parts = key_parts.replace(",,", "")
            lower_validate = True

        key_parts = (
            key_parts[start_long:-1].split(".")
            if "." in key_parts and dict_keys_type != "long"
            else [key_parts[start_long:-1]]
        )

        for k in key_parts:
            k = k.strip("^")
            param = param.get(k.upper(), {})
            if isinstance(param, int):
                param = str(param)
            if isinstance(param, str):
                if upper_validate:
                    param = param.upper()
                if lower_validate:
                    param = param.lower()
        return (
            str(rest_of_key_start) + str(param) + str(rest_of_key_end)
            if param
            else None
        )

    def _update_parameters(
        self,
        parameters: dict[str, Any],
        dynamic_var: tuple[str, Any],
        value: str,
        index: int,
        dict_keys_type: str,
    ) -> dict[str, Any]:
        """Update the parameters dictionary with the substituted value.

        :param parameters: Dictionary containing the parameters to be updated.
        :param dynamic_var: Tuple containing the dynamic variable and its value.
        :param value: The substituted value to update in the parameters.
        :param index: Index of the dynamic variable in the list of keys.
        :param dict_keys_type: Type of keys in the parameters dictionary, either "long" or "short".
        :return: Updated parameters dictionary.
        """
        if dict_keys_type == "long":
            parameters[str(dynamic_var[0])] = value
        else:
            section_names = (
                dynamic_var[0].split(".")[::-1]
                if "." in dynamic_var[0]
                else [dynamic_var[0]]
            )
            parameters = self.dict_replace_value(
                parameters, dynamic_var[1], value, index, section_names
            )
        return parameters

    def deep_read_loops(self, data, for_keys=None, long_key=""):
        """Update a nested dictionary or similar mapping.
        Modify ``source`` in place.
        """
        if for_keys is None:
            for_keys = []
        for key, val in data.items():
            # Placeholders variables
            # Pattern to search a string starting with % and ending with % allowing the chars [],._ to exist in the middle
            dynamic_var_pattern = "%[a-zA-Z0-9_.-]*%"
            # Pattern to search a string starting with %^ and ending with %
            special_dynamic_var_pattern = "%\\^[a-zA-Z0-9_.-]*%"

            if not isinstance(val, collections.abc.Mapping):
                if (
                    re.search(dynamic_var_pattern, str(val), flags=re.IGNORECASE)
                    is not None
                ):
                    self.dynamic_variables[long_key + key] = val
                elif (
                    re.search(
                        special_dynamic_var_pattern, str(val), flags=re.IGNORECASE
                    )
                    is not None
                ):
                    self.special_dynamic_variables[long_key + key] = val
            if key == "FOR":
                # special case: check dynamic variables in the for loop
                for for_section, for_values in val.items():
                    if len(for_values) == 0:
                        raise AutosubmitCritical(
                            f"Empty for loop in section {long_key + key}", 7014
                        )
                    if not isinstance(for_values[0], dict):
                        for_values = str(for_values).strip("[]")
                        for_values = for_values.replace("'", "")
                        if (
                            re.search(
                                dynamic_var_pattern, for_values, flags=re.IGNORECASE
                            )
                            is not None
                        ):
                            self.dynamic_variables[
                                long_key + key + "." + for_section
                            ] = for_values
                    data[key][for_section] = for_values
                # convert for_keys to string
                self.data_loops.add(",".join(for_keys))
            elif isinstance(val, collections.abc.Mapping):
                self.deep_read_loops(
                    data.get(key, {}), for_keys + [key], long_key=long_key + key + "."
                )
        return data

    def check_mandatory_parameters(self, no_log=False) -> None:
        """Set of functions executed in order to validate each of the files or sections of an experiment
        'conf', 'platforms', 'jobs', 'autosubmit' validating and ensuring its validity"""
        self.check_expdef_conf(no_log)
        self.check_platforms_conf(no_log)
        self.check_jobs_conf(no_log)
        self.check_autosubmit_conf(no_log)

    def check_conf_files(
        self, running_time: bool = False, force_load: bool = True, no_log: bool = False
    ) -> bool | None:
        """Checks configuration files (autosubmit, experiment jobs and platforms), looking for invalid configurations.
        Print results in log, if logging is on.

        :param running_time: True if called during the execution of the program
        :param force_load: True if called during the first load of the program
        :param no_log: True if is called during describe
        :raise: AutosubmitCritical in case of failure during the validation of the files
        """
        if not no_log:
            Log.info("\nChecking configuration files...")
        self.ignore_file_path = running_time
        self.ignore_undefined_platforms = running_time
        self.wrong_config = defaultdict(list)
        self.warn_config = defaultdict(list)
        try:
            self.reload(force_load)
        except OSError as e:
            raise AutosubmitError("I/O Issues with config files", 6016, str(e))
        except (AutosubmitCritical, AutosubmitError):
            raise
        except Exception as e:
            raise AutosubmitCritical(
                "Unknown issue while checking the configuration files (check_conf_files)",
                7040,
                str(e),
            )
        # Annotates all errors found in the configuration files in dictionaries self.warn_config and self.wrong_config.
        self.check_mandatory_parameters(no_log=no_log)
        # End of checkers.
        self.validate_config(running_time)
        # This Try/Except is in charge of print all the info gathered by all the
        # checkers and stop the program if any critical error is found.
        try:
            if not no_log:
                result = self.show_messages()
                return result
        except AutosubmitCritical as e:
            # In case that there are critical errors in the configuration, Autosubmit won't continue.
            if running_time:
                raise
            else:
                if not no_log:
                    Log.warning(e.message)
        except Exception:
            raise
        return None

    def validate_wallclock(self) -> str:
        """Validate the wallclock time for each job against the platform's maximum wallclock time.

        :return: Error message if any job exceeds the platform's wallclock time, otherwise an empty string.
        """

        def _calculate_wallclock(wallclock: str) -> float:
            hours, minutes = map(int, wallclock.split(":"))
            return timedelta(hours=hours, minutes=minutes).total_seconds()

        config_job_wallclock = self.experiment_data.get("CONFIG", {}).get(
            "JOB_WALLCLOCK", "24:00"
        )
        default_wallclock = _calculate_wallclock(config_job_wallclock)
        err_msg = ""
        jobs = self.experiment_data.get("JOBS", {})
        platforms = self.experiment_data.get("PLATFORMS", {})
        wallclock_per_platform = {}

        for platform_name in platforms.keys():
            wallclock_per_platform[platform_name] = _calculate_wallclock(
                platforms[platform_name].get("MAX_WALLCLOCK", config_job_wallclock)
            )

        for job_name, job_data in jobs.items():
            platform_wallclock = wallclock_per_platform.get(
                job_data.get("PLATFORM", ""), default_wallclock
            )
            total_seconds = _calculate_wallclock(job_data.get("WALLCLOCK", "00:01"))
            if total_seconds > platform_wallclock:
                err_msg += (
                    f"Job {job_name} has a wallclock value of {total_seconds}s, which is greater than "
                    f"the platform's {platform_wallclock}s wallclock time\n"
                )
        return err_msg

    def validate_jobs_conf(self) -> str:
        """Validate the job configurations.

        :return: Error message if any validation fails, otherwise an empty string.
        """
        err_msg = self.validate_wallclock()
        return err_msg

    def _validate_experiment_conf(self) -> str:
        """Validate the experiment configuration."""
        chunks = self.experiment_data.get("CONFIG", {}).get("CHUNKS", None)
        if chunks and chunks.isdigit() and self.get_chunk_ini() > self.get_num_chunks():
            return f"Chunk_ini value ({self.get_chunk_ini()}) cannot be greater than num_chunks value ({self.get_num_chunks()})"
        return ""

    def validate_config(self, running_time: bool) -> bool:
        """Check if the configuration is valid.

        :param running_time: Indicates if the validation is being performed during runtime.
        :raises AutosubmitCritical: If any validation error occurs during runtime.
        """
        message = [self._validate_experiment_conf(), self.validate_jobs_conf()]
        error_msg = "\n".join([msg for msg in message if msg])
        if not error_msg:
            Log.result("Partial configuration validated correctly")
            return True

        if running_time:
            raise AutosubmitCritical(error_msg, 7014)

        Log.printlog(
            f"Invalid configuration. You must fix it before running your experiment:{error_msg}",
            7014,
        )
        return False

    def check_autosubmit_conf(self, no_log: bool = False) -> bool:
        """Checks experiment's autosubmit configuration file.

        :param no_log: True if the function is called during describe
        :return: True if everything is correct, False if it founds any error
        """
        parser_data = self.experiment_data
        if parser_data.get("CONFIG", "") == "":
            self.wrong_config["Autosubmit"] += [
                ["CONFIG", "Mandatory AUTOSUBMIT section does not exist"]
            ]
        else:
            if parser_data["CONFIG"].get("AUTOSUBMIT_VERSION", -1.1) == -1.1:
                self.wrong_config["Autosubmit"] += [
                    ["config", "AUTOSUBMIT_VERSION parameter not found"]
                ]

            maxwaitingjobs = parser_data["CONFIG"].get("MAXWAITINGJOBS", None)
            if maxwaitingjobs is None or int(maxwaitingjobs) <= 0:
                self.wrong_config["Autosubmit"] += [
                    [
                        "config",
                        "MAXWAITINGJOBS parameter not found or not strictly positive integer",
                    ]
                ]
            totaljobs = parser_data["CONFIG"].get("TOTALJOBS", None)
            if totaljobs is None or int(totaljobs) <= 0:
                self.wrong_config["Autosubmit"] += [
                    [
                        "config",
                        "TOTALJOBS parameter not found or not strictly positive integer",
                    ]
                ]
            for platform_name, platform_data in parser_data.get(
                "PLATFORMS", {}
            ).items():
                platform_totaljobs = (
                    platform_data.get("TOTALJOBS", None)
                    if isinstance(platform_data, dict)
                    else None
                )
                if platform_totaljobs is not None and int(platform_totaljobs) == 0:
                    self.wrong_config["Autosubmit"] += [
                        [
                            "platforms",
                            f"PLATFORMS.{platform_name.upper()}.TOTALJOBS must be greater than 0. Current value: {platform_totaljobs}.",
                        ]
                    ]
            if type(parser_data["CONFIG"].get("RETRIALS", 0)) is not int:
                parser_data["CONFIG"]["RETRIALS"] = int(
                    parser_data["CONFIG"].get("RETRIALS", 0)
                )

        if parser_data.get("STORAGE", None) is None:
            parser_data["STORAGE"] = {}

        # Retrocompatibility
        if parser_data["STORAGE"].get("TYPE", "sqlite") in ["pkl", "db"]:
            parser_data["STORAGE"] = {}
            parser_data["STORAGE"]["TYPE"] = "sqlite"

        if parser_data["STORAGE"].get("TYPE", "sqlite") not in ["sqlite", "postgres"]:
            self.wrong_config["Autosubmit"] += [["storage", "TYPE parameter not found"]]
        wrappers_info = parser_data.get("WRAPPERS", {})
        if wrappers_info:
            self.check_wrapper_conf(wrappers_info)
        if (
            parser_data.get("MAIL", "") != ""
            and str(parser_data["MAIL"].get("NOTIFICATIONS", "false")).lower() == "true"
        ):
            mails = parser_data["MAIL"].get("TO", "")
            if isinstance(mails, str):
                mails = [mail for mail in re.split(r"[\s,;]+", mails) if mail]
            self.experiment_data["MAIL"]["TO"] = mails

            for mail in self.experiment_data["MAIL"]["TO"]:
                if not self.is_valid_mail_address(mail):
                    self.wrong_config["Autosubmit"] += [["mail", "invalid e-mail"]]
        if "Autosubmit" not in self.wrong_config:
            if not no_log:
                Log.result("Autosubmit general sections OK")
            return True
        return False

    def check_platforms_conf(self, no_log=False):
        """Checks experiment's platforms configuration file."""
        parser_data = self.experiment_data.get("PLATFORMS", {})
        main_platform_found = False
        if (
            self.hpcarch.lower() == PlatformType.LOCAL
            or self.ignore_undefined_platforms
        ):
            main_platform_found = True
        for section in parser_data:
            section_data = parser_data[section]
            if section == self.hpcarch:
                main_platform_found = True
                platform_type = section_data.get("TYPE", "")
                if not platform_type:
                    self.wrong_config["Platform"] += [
                        [section, "Mandatory TYPE parameter not found"]
                    ]
                else:
                    platform_type = platform_type.lower()
                if platform_type.lower() != PlatformType.PS:
                    if not section_data.get("PROJECT", ""):
                        self.wrong_config["Platform"] += [
                            [section, "Mandatory PROJECT parameter not found"]
                        ]
                    if not section_data.get("USER", ""):
                        self.wrong_config["Platform"] += [
                            [section, "Mandatory USER parameter not found"]
                        ]
            if not section_data.get("HOST", ""):
                self.wrong_config["Platform"] += [
                    [section, "Mandatory HOST parameter not found"]
                ]
            if not section_data.get("SCRATCH_DIR", ""):
                self.wrong_config["Platform"] += [
                    [section, "Mandatory SCRATCH_DIR parameter not found"]
                ]

        if not main_platform_found:
            self.wrong_config["Expdef"] += [
                [
                    "Default",
                    f"Main platform is not defined! check if [HPCARCH = {self.hpcarch}] has any typo",
                ]
            ]
        main_platform_issues = False
        for platform, error in self.wrong_config.get("Platform", []):
            if platform.upper() == self.hpcarch.upper():
                main_platform_issues = True

        # Delete the platform section if there are no issues with the main platform and thus autosubmit can proceed. TODO: Improve this when we have a better config validator.
        # This is a workaround to avoid autosubmit to stop when there is an incomplete platform section( per example, an user file platform that only has an USER keyword set) that doesn't affect to the experiment itself.
        # During running, if there are issues in any experiment active platform autosubmit will stop and the user will be notified.
        if not main_platform_issues:
            if self.wrong_config.get("Platform", None) is not None:
                Log.warning(
                    f"Some defined platforms have the following issues: {self.wrong_config.get('Platform', [])}"
                )
            self.wrong_config.pop("Platform", None)
            if not no_log:
                Log.result("Platforms sections: OK")
            return True
        return False

    def check_jobs_conf(self, no_log: bool = False) -> bool:
        """Checks experiment's jobs configuration file.

        :param no_log: if True, it doesn't print any log message
        :return: True if everything is correct, False if it founds any error
        """
        parser = self.experiment_data
        for section in parser.get("JOBS", {}):
            section_data = parser["JOBS"][section]
            section_file_path = section_data.get("FILE", "")
            if not section_file_path and not section_data.get("SCRIPT", ""):
                self.wrong_config["Jobs"] += [
                    [section, "Mandatory FILE parameter not found"]
                ]
            else:
                # Tests conflict quick-patch.
                with suppress(Exception):
                    if (
                        self.ignore_file_path
                        and "SCRIPT" not in section_data
                        and not (
                            Path(self.get_project_dir()) / section_file_path
                        ).exists()
                    ):
                        check_value = str(section_data.get("CHECK", True)).lower()
                        if check_value != "false":
                            if check_value not in "on_submission":
                                self.wrong_config["Jobs"] += [
                                    [
                                        section,
                                        f"FILE {section_file_path} does not exist and check parameter is not set on_submission value",
                                    ]
                                ]
                        else:
                            self.wrong_config["Jobs"] += [
                                [
                                    section,
                                    f"FILE {Path(self.get_project_dir()) / section_file_path} does not exist",
                                ]
                            ]

            dependencies = section_data.get("DEPENDENCIES", "")
            if dependencies and isinstance(dependencies, dict):
                for dependency in dependencies:
                    positions = [
                        dependency.find(char)
                        for char in _DEPENDENCY_CHARS
                        if dependency.find(char) != -1
                    ]

                    if positions:
                        dependency = dependency[: min(positions)]

                    if dependency.upper() not in parser["JOBS"]:
                        self.warn_config["Jobs"].append(
                            [
                                section,
                                f"Dependency parameter is invalid, job {dependency} is not configured",
                            ]
                        )
            rerun_dependencies = section_data.get("RERUN_DEPENDENCIES", "").upper()
            if rerun_dependencies:
                for dependency in rerun_dependencies.split(" "):
                    if "-" in dependency:
                        dependency = dependency.split("-")[0]
                    if "[" in dependency:
                        dependency = dependency[: dependency.find("[")]
                    if dependency not in parser["JOBS"]:
                        self.warn_config["Jobs"] += [
                            [
                                section,
                                f"RERUN_DEPENDENCIES parameter is invalid, job {dependency} is not configured",
                            ]
                        ]
            running_type = section_data.get("RUNNING", "once").lower()
            if running_type not in ["once", "date", "member", "chunk"]:
                self.wrong_config["Jobs"] += [
                    [section, "Mandatory RUNNING parameter is invalid"]
                ]
        if "Jobs" not in self.wrong_config and not no_log:
            Log.result("Jobs sections OK")
            return True
        return False

    def check_expdef_conf(self, no_log: bool = False) -> bool:
        """Checks experiment's experiment configuration file.

        :param no_log: if True, it doesn't print any log message
        :return: True if everything is correct, False if it founds any error
        """
        parser = self.experiment_data
        self.hpcarch = ""
        if parser.get("DEFAULT", "") == "":
            self.wrong_config["Expdef"] += [
                ["DEFAULT", "Mandatory DEFAULT section does not exist"]
            ]
        else:
            if not parser.get("DEFAULT").get("EXPID", ""):
                self.wrong_config["Expdef"] += [
                    ["DEFAULT", "Mandatory DEFAULT.EXPID parameter is invalid"]
                ]

            self.hpcarch = parser["DEFAULT"].get("HPCARCH", "").upper()
            if not self.hpcarch:
                self.wrong_config["Expdef"] += [
                    ["DEFAULT", "Mandatory DEFAULT.HPCARCH parameter is invalid"]
                ]
        if parser.get("EXPERIMENT", "") == "":
            self.wrong_config["Expdef"] += [
                ["EXPERIMENT", "Mandatory EXPERIMENT section does not exist"]
            ]
        else:
            if not parser["EXPERIMENT"].get("DATELIST", ""):
                self.wrong_config["Expdef"] += [
                    ["DEFAULT", "Mandatory EXPERIMENT.DATELIST parameter is invalid"]
                ]
            if not parser["EXPERIMENT"].get("MEMBERS", ""):
                self.wrong_config["Expdef"] += [
                    ["DEFAULT", "Mandatory EXPERIMENT.MEMBERS parameter is invalid"]
                ]
            if parser["EXPERIMENT"].get("CHUNKSIZEUNIT", "").lower() not in [
                u.value for u in ChunkUnit
            ]:
                self.wrong_config["Expdef"] += [
                    [
                        "experiment",
                        "Mandatory EXPERIMENT.CHUNKSIZEUNIT choice is invalid",
                    ]
                ]
            if type(parser["EXPERIMENT"].get("CHUNKSIZE", "-1")) not in [int]:
                if parser["EXPERIMENT"]["CHUNKSIZE"] == "-1":
                    self.wrong_config["Expdef"] += [
                        ["experiment", "Mandatory EXPERIMENT.CHUNKSIZE is not defined"]
                    ]
                parser["EXPERIMENT"]["CHUNKSIZE"] = int(
                    parser["EXPERIMENT"]["CHUNKSIZE"]
                )
            if type(parser["EXPERIMENT"].get("NUMCHUNKS", "-1")) not in [int]:
                if parser["EXPERIMENT"]["NUMCHUNKS"] == "-1":
                    self.wrong_config["Expdef"] += [
                        ["experiment", "Mandatory EXPERIMENT.NUMCHUNKS is not defined"]
                    ]
                parser["EXPERIMENT"]["NUMCHUNKS"] = int(
                    parser["EXPERIMENT"]["NUMCHUNKS"]
                )
            if parser["EXPERIMENT"].get("CALENDAR", "standard").lower() not in [
                "standard",
                "noleap",
            ]:
                self.wrong_config["Expdef"] += [
                    ["experiment", "Mandatory EXPERIMENT.CALENDAR choice is invalid"]
                ]
        if parser.get("PROJECT", "") == "":
            self.wrong_config["Expdef"] += [
                ["PROJECT", "Mandatory PROJECT section does not exist"]
            ]
            project_type = ""
        else:
            project_type = parser["PROJECT"].get("PROJECT_TYPE", "")
        if project_type.lower() not in ["none", "git", "svn", "local"]:
            self.wrong_config["Expdef"] += [
                ["PROJECT_TYPE", "Mandatory PROJECT_TYPE choice is invalid"]
            ]
        else:
            if project_type == "git":
                if parser.get("GIT", "") == "":
                    self.wrong_config["Expdef"] += [
                        ["GIT", "Mandatory GIT section does not exist"]
                    ]
                else:
                    if not parser["GIT"].get("PROJECT_ORIGIN", ""):
                        self.wrong_config["Expdef"] += [
                            ["git", "PROJECT_ORIGIN parameter is invalid"]
                        ]
            elif project_type == "svn":
                if parser.get("SVN", "") == "":
                    self.wrong_config["Expdef"] += [
                        ["SVN", "Mandatory SVN section does not exist"]
                    ]
                else:
                    if not parser["SVN"].get("PROJECT_URL", ""):
                        self.wrong_config["Expdef"] += [
                            ["svn", "PROJECT_URL parameter is invalid"]
                        ]
                    if not parser["SVN"].get("PROJECT_REVISION", ""):
                        self.wrong_config["Expdef"] += [
                            ["svn", "PROJECT_REVISION parameter is invalid"]
                        ]
            elif project_type == "local":
                if parser.get("LOCAL", "") == "":
                    self.wrong_config["Expdef"] += [
                        ["LOCAL", "Mandatory LOCAL section does not exist"]
                    ]
                else:
                    if not parser["LOCAL"].get("PROJECT_PATH", ""):
                        self.wrong_config["Expdef"] += [
                            ["local", "PROJECT_PATH parameter is invalid"]
                        ]
            elif project_type == "none":  # debug proposes
                self.ignore_file_path = False
        if "Expdef" not in self.wrong_config:
            if not no_log:
                Log.result("Expdef config file is correct")
            return True
        return False

    def check_wrapper_conf(self, wrappers=None, no_log=False):
        """Checks wrapper config file

        :param wrappers:
        :param no_log:
        :return:
        """
        if wrappers is None:
            wrappers = {}
        for wrapper_name, wrapper_values in wrappers.items():
            # continue if it is a global option (non-dicT)
            if type(wrapper_values) is not dict:
                continue
            jobs_in_wrapper = wrapper_values.get("JOBS_IN_WRAPPER", [])
            for section in jobs_in_wrapper:
                try:
                    platform_name = (
                        self.jobs_data[section.upper()].get("PLATFORM", "").upper()
                    )
                except KeyError:
                    self.wrong_config["WRAPPERS"] += [
                        [
                            wrapper_name,
                            "JOBS_IN_WRAPPER contains non-defined jobs.  parameter is invalid",
                        ]
                    ]
                    continue
                if platform_name == "":
                    platform_name = self.get_platform().upper()
                if platform_name.lower() == PlatformType.LOCAL:
                    raise AutosubmitCritical(
                        "The LOCAL platform does not support wrappers. "
                        f"Please use another platform for your jobs: {str(jobs_in_wrapper)}."
                    )

                if not self.is_valid_jobs_in_wrapper(wrapper_values):
                    self.wrong_config["WRAPPERS"] += [
                        [
                            wrapper_name,
                            "JOBS_IN_WRAPPER contains non-defined jobs.  parameter is invalid",
                        ]
                    ]
                if "horizontal" in self.get_wrapper_type(wrapper_values):
                    if not self.experiment_data["PLATFORMS"][platform_name].get(
                        "PROCESSORS_PER_NODE", None
                    ):
                        self.wrong_config["WRAPPERS"] += [
                            [
                                wrapper_name,
                                "PROCESSORS_PER_NODE no exist in the horizontal-wrapper platform",
                            ]
                        ]
                    if not self.experiment_data["PLATFORMS"][platform_name].get(
                        "MAX_PROCESSORS", ""
                    ):
                        self.wrong_config["WRAPPERS"] += [
                            [
                                wrapper_name,
                                "MAX_PROCESSORS no exist in the horizontal-wrapper platform",
                            ]
                        ]
                if "vertical" in self.get_wrapper_type(
                    wrapper_values
                ) and not self.experiment_data.get("PLATFORMS", {}).get(
                    platform_name, {}
                ).get("MAX_WALLCLOCK", ""):
                    self.wrong_config["WRAPPERS"] += [
                        [
                            wrapper_name,
                            "MAX_WALLCLOCK no exist in the vertical-wrapper platform",
                        ]
                    ]
            if "WRAPPERS" not in self.wrong_config:
                if not no_log:
                    Log.result("wrappers OK")
                return True

    def load_common_parameters(self, parameters: dict) -> dict:
        """Loads common parameters not specific to a job neither a platform

        :param parameters:
        :return:
        """
        # parameters.update( dict((name, getattr(BasicConfig, name)) for name in dir(BasicConfig) if not name.startswith('_') and not name=="read"))
        parameters["ROOTDIR"] = str(Path(BasicConfig.LOCAL_ROOT_DIR) / self.expid)
        # get_project_dir expects self.experiment_data to be loaded
        # parameters['PROJDIR'] = self.get_project_dir()
        parameters["PROJDIR"] = str(
            Path(parameters["ROOTDIR"])
            / "proj"
            / parameters.get("PROJECT", {}).get("PROJECT_DESTINATION", "project_files")
        )
        return parameters

    @staticmethod
    def _delete_autosubmit_calculated_variables(yaml_data: dict) -> None:
        """Deletes autosubmit calculated variables from a yaml data.

        :param yaml_data: dict with yaml data
        """
        # Context: It could happen that a %PLACEHOLDER% that references any of these variables, points to a different folder than AS does leading to runtime errors.
        # TODO: Revise if there could be more AS internally calculated variables to delete
        keys_to_delete = ["HPCROOTDIR", "HPCLOGDIR", "HPCARCH"]
        for key in keys_to_delete:
            yaml_data.pop(key, None)

    def _pin_immutable_variables(self, parameters: dict) -> dict:
        """Keep default variables regardless of the experiment configuration files

        :param parameters: dict with current parameters
        :return: dict with updated parameters
        """
        # Variables that should be fixed regardless of the configuration file
        pinned_variables = ["EXPID"]

        starter_default = self.starter_conf.get("DEFAULT", {})

        # Add default section only if it exists in starter_conf
        if starter_default:
            default_section = parameters.setdefault("DEFAULT", {})

            for key in pinned_variables:
                if key not in starter_default:
                    continue
                # For each key, get the original value and the one in the configuration file
                default_section[key] = starter_default[key]

        return parameters

    def load_custom_config(self, current_data, filenames_to_load):
        """Loads custom config files

        :param current_data: dict with current data
        :param filenames_to_load: list of filenames to load
        :return: current_data_pre,current_data_post with unified data
        """
        current_data_pre = {}
        current_data_aux = None
        current_data_post = {}
        # at this point, filenames_to_load should be a list of filenames of a specific section PRE or POST.
        for filename in filenames_to_load:
            filename = filename.strip(", ")  # Remove commas and spaces if any
            if filename.startswith("~"):
                filename = str(Path(filename).expanduser())
            current_data_aux = self.unify_conf(
                copy.deepcopy(self.starter_conf), current_data
            )
            current_data_aux["AS_TEMP"] = {}
            current_data_aux["AS_TEMP"]["FILENAME_TO_LOAD"] = filename
            self.dynamic_variables["AS_TEMP.FILENAME_TO_LOAD"] = filename
            current_data_aux = self.substitute_dynamic_variables(current_data_aux)
            filename = Path(current_data_aux["AS_TEMP"]["FILENAME_TO_LOAD"])
            if not filename.exists() and "%" not in str(filename):
                Log.warning(f"YAML file not found: {filename}")
            if filename.exists() and str(filename) not in self.current_loaded_files:
                # Check if this file is already loaded. If not, load it
                self.current_loaded_files[str(filename)] = filename.stat().st_mtime
                # Load a folder or a file
                if not filename.is_file():
                    # Load a folder by calling recursively to this function as a list of files
                    current_data_pre, current_data_post = self.load_config_folder(
                        copy.deepcopy(current_data), filename
                    )
                    current_data = self.unify_conf(current_data_pre, current_data)
                    current_data = self.unify_conf(current_data, current_data_post)
                else:
                    # Load a file and unify the current_data with the loaded data
                    current_data = self.unify_conf(
                        current_data, self.load_config_file(current_data, filename)
                    )
                    # Load next level if any
                    custom_conf_directive = current_data.get("DEFAULT", {}).get(
                        "CUSTOM_CONFIG", None
                    )
                    filenames_to_load_level = self.parse_custom_conf_directive(
                        custom_conf_directive
                    )
                    if (
                        current_data.get("DEFAULT", {}).get("CUSTOM_CONFIG", None)
                        is not None
                    ):
                        del current_data["DEFAULT"]["CUSTOM_CONFIG"]
                    filenames_to_load_level["PRE"] = [
                        to_load
                        for to_load in filenames_to_load_level["PRE"]
                        if to_load not in self.current_loaded_files
                    ]
                    filenames_to_load_level["POST"] = [
                        to_load
                        for to_load in filenames_to_load_level["POST"]
                        if to_load not in self.current_loaded_files
                    ]
                    if len(filenames_to_load_level["PRE"]) > 0:
                        current_data_pre = self.unify_conf(
                            current_data_pre,
                            self.load_custom_config_section(
                                copy.deepcopy(current_data),
                                filenames_to_load_level["PRE"],
                            ),
                        )
                    else:
                        current_data_pre = copy.deepcopy(current_data)
                    current_data = self.unify_conf(current_data_pre, current_data)

                    if len(filenames_to_load_level["POST"]) > 0:
                        current_data_post = self.unify_conf(
                            current_data_post,
                            self.unify_conf(
                                copy.deepcopy(current_data),
                                self.load_custom_config_section(
                                    copy.deepcopy(current_data),
                                    filenames_to_load_level["POST"],
                                ),
                            ),
                        )
                    else:
                        current_data_post = copy.deepcopy(current_data)

        if current_data_aux:
            del current_data_aux
        return current_data_pre, current_data_post

    def load_custom_config_section(self, current_data, filenames_to_load) -> dict:
        """Loads a section (PRE or POST ), simple str are also PRE data of the custom config files

        :param current_data: data until now
        :param filenames_to_load: files to load in this section
        :return: unified configuration.
        """
        # This is a recursive call
        current_data_pre, current_data_post = self.load_custom_config(
            current_data, filenames_to_load
        )
        # Unifies all ``pre`` and ``post`` data.
        # Think of it as a tree with two branches that needs to be unified at each level
        return self.unify_conf(
            self.unify_conf(current_data_pre, current_data), current_data_post
        )

    def _get_experiment_owner_uid(self) -> int | None:
        """Get the UID of the owner of the experiment folder.

        :return: UID of the owner if available, None if ``ROOTDIR`` is not set or cannot be read.
        """
        rootdir = self.experiment_data.get("ROOTDIR", None)
        if not rootdir:
            return None

        try:
            owner_uid = Path(rootdir).stat().st_uid
            return owner_uid
        except OSError as e:
            Log.debug(f"Could not determine the owner of {rootdir}: {str(e)}")
            return None

    @property
    def is_current_real_user_owner(self) -> bool:
        """Check if the real user (``AS_ENV_CURRENT_USER``) is the owner of the experiment folder.

        :return: True if the real user is the owner, False otherwise.
        """
        owner_uid = self._get_experiment_owner_uid()
        real_user = self.experiment_data.get("AS_ENV_CURRENT_USER", None)
        if owner_uid is None or not real_user:
            return False

        try:
            real_user_uid = pwd.getpwnam(str(real_user)).pw_uid
        except KeyError as e:
            Log.debug(
                f"Could not determine the UID of the real user {real_user}: {str(e)}"
            )
            return False

        return owner_uid == real_user_uid

    @property
    def is_current_logged_user_owner(self) -> bool:
        """Check if the current user is the owner of the experiment folder.

        :return: True if the current user is the owner, False otherwise.
        """
        owner_uid = self._get_experiment_owner_uid()
        current_user_uid = os.getuid()

        return owner_uid == current_user_uid

    @staticmethod
    def load_as_env_variables(parameters: dict[str, Any]) -> dict[str, Any]:
        """Loads all environment variables that starts with AS_ENV into the parameters dictionary and obtains
        the current user running it.

        :param parameters: current loaded parameters.
        """
        for key, value in os.environ.items():
            if key.startswith("AS_ENV"):
                parameters[key] = value
        parameters["AS_ENV_CURRENT_USER"] = os.environ.get(
            "SUDO_USER", os.environ.get("USER", None)
        )
        return parameters

    def needs_reload(self) -> bool:
        """Check if any configuration file has been modified and needs to be reloaded."""
        if len(self.current_loaded_files) == 0:
            return True
        if self.experiment_data.get("CONFIG", {}).get("RELOAD_WHILE_RUNNING", True):
            for file in self.current_loaded_files:
                if Path(file).exists():
                    mod_time = Path(file).stat().st_mtime
                    if mod_time > self.current_loaded_files[file]:
                        return True
        return False

    def load_starter_conf(self):
        """Loads the expid/conf folder"""
        for filename in self.get_yaml_filenames_to_load(self.conf_folder_yaml):
            self.experiment_data = self.unify_conf(
                self.experiment_data,
                self.load_config_file(self.experiment_data, Path(filename)),
            )

    def reload(self, force_load=False, only_experiment_data=False):
        """Reloads the configuration files

        :param force_load: If True, reloads all the files, if False, reloads only the modified files
        :param only_experiment_data: If true, loads only experiment data.
        """
        # Check if the files have been modified or if they need a reload.
        # Reload only the files that have been modified.
        # Only reload the data if there are changes or there is no data loaded yet.
        if force_load or self.needs_reload():
            # Load all the files starting from the $expid/conf folder
            starter_conf: dict = {}
            self.current_loaded_files = {}  # reset loaded files
            for filename in self.get_yaml_filenames_to_load(self.conf_folder_yaml):
                starter_conf = self.unify_conf(
                    starter_conf, self.load_config_file(starter_conf, Path(filename))
                )
            starter_conf = self.load_as_env_variables(starter_conf)
            starter_conf = self.load_common_parameters(starter_conf)
            db_parameters = self._load_database_parameters()
            self.deep_update(starter_conf, db_parameters)
            self.starter_conf = starter_conf
            # Same data without the minimal config ( if any ), need to be here due to current_loaded_files variable
            non_minimal_conf: dict = {}
            non_minimal_files = {}
            for filename in self.get_yaml_filenames_to_load(
                self.conf_folder_yaml, ignore_minimal=True
            ):
                non_minimal_files[str(filename)] = Path(filename).stat().st_mtime
                non_minimal_conf = self.unify_conf(
                    non_minimal_conf,
                    self.load_config_file(non_minimal_conf, Path(filename)),
                )
            non_minimal_conf = self.load_common_parameters(non_minimal_conf)
            # Start loading the custom config files
            # Gets the files to load
            filenames_to_load = self.parse_custom_conf_directive(
                starter_conf.get("DEFAULT", {}).get("CUSTOM_CONFIG", None)
            )
            if not only_experiment_data:
                # Loads all configuration associated with the project data "pre"
                custom_conf_pre = self.load_custom_config_section(
                    {}, filenames_to_load["PRE"]
                )
                custom_conf_pre = self._pin_immutable_variables(custom_conf_pre)
                # Loads all configuration associated with the user data "post"
                self.experiment_data = self.load_custom_config_section(
                    self.unify_conf(custom_conf_pre, non_minimal_conf),
                    filenames_to_load["POST"],
                )
                self.experiment_data = self._pin_immutable_variables(
                    self.experiment_data
                )
            else:
                self.experiment_data = starter_conf
            ###
            self.current_loaded_files.update(non_minimal_files)
            if "AS_TEMP" in self.experiment_data:
                del self.experiment_data["AS_TEMP"]
            # IF expid and hpcarch are not defined, use the ones from the minimal.yml file
            self.deep_add_missing_starter_conf(self.experiment_data, starter_conf)
            self.experiment_data["ROOTDIR"] = str(
                Path(BasicConfig.LOCAL_ROOT_DIR) / self.expid
            )
            self.experiment_data["PROJDIR"] = self.get_project_dir()
            self.experiment_data.update(BasicConfig().props())
            self.experiment_data = self.normalize_variables(
                self.experiment_data, must_exists=True, raise_exception=True
            )
            self.experiment_data = self.deep_read_loops(self.experiment_data)
            self.experiment_data = self.substitute_dynamic_variables(
                self.experiment_data, in_the_end=True
            )
            self._add_autosubmit_dict()
            self.misc_data = {}
            self.misc_files = list(set(self.misc_files))
            for filename in self.misc_files:
                self.misc_data = self.unify_conf(
                    self.misc_data,
                    self.load_config_file(
                        self.misc_data, Path(filename), load_misc=True
                    ),
                )
            self.load_current_hpcarch_parameters()
            self.load_workflow_commit()
            self.calculate_auto_splits()
            self.dynamic_variables = {}
            self.set_default_parameters()

            Log.result("YAML configuration loaded:")
            for f in self.current_loaded_files:
                Log.result(f"  {f}")
            Log.result("")

    def set_default_parameters(self) -> None:
        """Sets the default parameters for the experiment."""
        self.default_parameters = {
            "d": "%d%",
            "d-": "%d-%",
            "d_": "%d_%",
            "D": "%D%",
            "D-": "%D-%",
            "D_": "%D_%",
            "y": "%y%",
            "y-": "%y-%",
            "y_": "%y_%",
            "Y": "%Y%",
            "Y-": "%Y-%",
            "Y_": "%Y_%",
            "m": "%m%",
            "m-": "%m-%",
            "m_": "%m_%",
            "M": "%M%",
            "M-": "%M-%",
            "M_": "%M_%",
            "h-": "%h-%",
            "H-": "%H-%",
        }
        user_defined = self.experiment_data.get("CONFIG", {}).get(
            "SAFE_PLACEHOLDERS", []
        )

        if isinstance(user_defined, str):
            if "," in user_defined:
                user_defined = [param.strip() for param in user_defined.split(",")]
            else:
                user_defined = [param.strip() for param in user_defined.split(" ")]

        elif not isinstance(user_defined, list):
            raise AutosubmitCritical(
                "CONFIG.SAFE_PLACEHOLDERS must be a list of placeholders names or a string."
            )

        for param in (p for p in user_defined if p not in self.default_parameters):
            self.default_parameters[param] = f"%{param}%"

    def _add_autosubmit_dict(self) -> None:
        """Add the AUTOSUBMIT namespace to the experiment data."""
        if (
            "AUTOSUBMIT" not in self.experiment_data
        ):  # Reserved namespace for autosubmit
            self.experiment_data["AUTOSUBMIT"] = {}
        else:
            Log.warning(
                "AUTOSUBMIT namespace is reserved. Please don't use it in your configuration, as keys could be overwritten."
            )

    def load_workflow_commit(self) -> None:
        """Load the workflow commit from the .git folder."""
        if self.get_project_type().lower() != "git":
            return

        if not self.is_current_logged_user_owner:
            return

        project_dir = Path(self.get_project_dir())
        if project_dir.joinpath(".git").exists():
            with suppress(KeyError, ValueError, UnicodeDecodeError):
                self.experiment_data["AUTOSUBMIT"]["WORKFLOW_COMMIT"] = (
                    subprocess.check_output(
                        "git rev-parse HEAD", cwd=project_dir, shell=True
                    )
                    .decode(locale.getpreferredencoding())
                    .strip("\n")
                )

    def load_current_hpcarch_parameters(self, parameters: dict | None = None) -> None:
        """Load custom HPCARCH parameters.

        :param parameters: Dictionary to populate with HPC values. If None, use self.experiment_data.
        """
        platforms = self.experiment_data.get("PLATFORMS", {})
        hpcarch: str = self.experiment_data.get("DEFAULT", {}).get(
            "HPCARCH", PlatformType.LOCAL.upper()
        )
        hpcarch_data: dict = platforms.get(hpcarch, {})

        target = parameters if parameters is not None else self.experiment_data

        for name, value in hpcarch_data.items():
            target[f"HPC{name}"] = value

        target["HPCARCH"] = hpcarch

        scratch = hpcarch_data.get("SCRATCH_DIR", "")
        project = hpcarch_data.get(
            "SCRATCH_PROJECT_DIR", hpcarch_data.get("PROJECT", "")
        )
        user = hpcarch_data.get("USER", "")

        if scratch and project and user:
            target["HPCROOTDIR"] = Path(scratch) / project / user / self.expid
            target["HPCLOGDIR"] = target["HPCROOTDIR"] / f"LOG_{self.expid}"
        # Default local paths.
        elif hpcarch.lower() == PlatformType.LOCAL:
            target["HPCROOTDIR"] = (
                Path(BasicConfig.LOCAL_ROOT_DIR)
                / self.expid
                / BasicConfig.LOCAL_TMP_DIR
            )
            target["HPCLOGDIR"] = target["HPCROOTDIR"] / f"LOG_{self.expid}"

        if target.get("HPCROOTDIR", None) and target.get("HPCLOGDIR", None):
            target["HPCROOTDIR"] = str(target["HPCROOTDIR"])
            target["HPCLOGDIR"] = str(target["HPCLOGDIR"])

        self.substitute_dynamic_variables(target)

    def save(self) -> None:
        """Saves the experiment data into the ``experiment_folder/conf/metadata`` folder as a YAML file."""
        if self.is_current_logged_user_owner:
            if not self.metadata_folder.exists():
                self.metadata_folder.mkdir(parents=True, exist_ok=True)
                self.metadata_folder.chmod(0o755)

            if self.metadata_folder.joinpath("experiment_data.yml").exists():
                shutil.copy(
                    self.metadata_folder.joinpath("experiment_data.yml"),
                    self.metadata_folder.joinpath("experiment_data.yml.bak"),
                )

            try:
                with open(
                    self.metadata_folder.joinpath("experiment_data.yml"), "w"
                ) as stream:
                    # Not using typ="safe" to preserve the readability of the file
                    YAML().dump(self.experiment_data, stream)
                self.metadata_folder.joinpath("experiment_data.yml").chmod(0o755)
            except Exception as e:
                Log.warning(f"Failed to save experiment_data.yml: {str(e)}")
                if self.metadata_folder.joinpath("experiment_data.yml").exists():
                    os.remove(self.metadata_folder.joinpath("experiment_data.yml"))
                self.data_changed = True
                self.last_experiment_data = {}

    def detailed_deep_diff(
        self, current_data: dict, last_run_data: dict, level: int = 0
    ) -> dict | None:
        """Returns a dictionary with for each key, the difference between the current configuration and the last_run_data

        :param current_data: dictionary with the current data
        :param last_run_data: dictionary with the last_run_data data
        :param level: current level (used for recursion)
        """
        differences = {}
        if current_data is None:
            current_data = {}
        if last_run_data is None:
            last_run_data = {}
        # Check if current_data key is present on last_run_data
        # If present, obtain the new value
        for key, val in current_data.items():
            if isinstance(val, collections.abc.Mapping):
                if key not in last_run_data:
                    differences[key] = val
                else:
                    if type(last_run_data[key]) is not dict:
                        differences[key] = val
                    elif len(last_run_data[key]) == 0 and len(
                        last_run_data[key]
                    ) == len(val):
                        continue
                    else:
                        diff = self.detailed_deep_diff(last_run_data[key], val, level)
                        if diff:
                            differences[key] = diff
            else:
                if key not in last_run_data or last_run_data[key] != val:
                    differences[key] = val
        # Now check the keys that are in last_run_data but not in current_data
        # We don't want the old value
        for key, val in last_run_data.items():
            if isinstance(val, collections.abc.Mapping):
                if key not in current_data:
                    differences[key] = val
                else:
                    if type(current_data[key]) is dict and len(current_data[key]) == 0:
                        diff = self.detailed_deep_diff(current_data[key], val, level)
                        if diff:
                            differences[key] = diff
            else:
                if key not in current_data:
                    differences[key] = val
        if not differences and level > 0:
            return None
        return differences

    def deep_add_missing_starter_conf(self, experiment_data, starter_conf):
        """Add the missing keys from starter_conf to experiment_data

        :param experiment_data:
        :param starter_conf:
        :return:
        """
        for key in starter_conf.keys():
            if key not in experiment_data:
                experiment_data[key] = starter_conf[key]
                if isinstance(experiment_data[key], dict):
                    experiment_data[key] = self.deep_add_missing_starter_conf(
                        experiment_data[key], starter_conf[key]
                    )
            elif isinstance(starter_conf[key], dict):
                experiment_data[key] = self.deep_add_missing_starter_conf(
                    experiment_data[key], starter_conf[key]
                )
            # This validation checks whether a `dynamic variable` references itself, which would create an infinite loop.
            # During validation, all variable names are prefixed with `current_` hence the [8:].
            # However, special variables start with `^` that can break this logic since
            # it becomes part of the generated reference name.
            key_experiment_data = experiment_data[key]
            dynamic_variables = (
                REFERENCE_PATTERN.findall(key_experiment_data)
                if isinstance(key_experiment_data, str)
                else []
            )
            if isinstance(key_experiment_data, str) and dynamic_variables is not None:
                try:
                    current_key = f"CURRENT_{key}"
                    for check_value in dynamic_variables:
                        check_value = check_value.strip()
                        if (
                                check_value[0] == "^"
                                and current_key.casefold() == check_value[1:].casefold()
                        ) or current_key.casefold() == check_value.casefold():
                            raise AutosubmitCritical(
                                f"Dynamic variable {key} causing infinite recursion during evaluation of the element {key_experiment_data}"
                            )
                except IndexError:
                    raise AutosubmitCritical(
                        f"Invalid value for key '{key}': {key_experiment_data}"
                    )
        return experiment_data

    @staticmethod
    def deep_parameters_export(data):
        """Export all variables of this experiment.
        The resultant format will be Section.{subsections1...subsectionN} = Value.
        In other words, it plain the dictionary into one level.
        """
        parameters_dict = {}
        stack = [(data.copy(), "")]

        while stack:
            current_data, current_key = stack.pop()
            for key, val in current_data.items():
                new_key = f"{current_key}.{key}" if current_key else key
                if isinstance(val, collections.abc.Mapping):
                    stack.append((val, new_key))
                else:
                    parameters_dict[new_key] = val

        return parameters_dict

    def _load_database_parameters(self) -> dict:
        from autosubmit.database.db_common import get_experiment_description

        """Load data from the database to be exported in the parameters for jobs."""
        # NOTE: at the moment this is the only bit of data loaded. If we need to load more,
        #       it might be a good idea to think about a. better organising the data layout,
        #       b. using a single query instead of multiple, c. caching.
        experiment_description: str | list[list[str]] = get_experiment_description(
            self.expid
        )
        if (
            experiment_description
            and experiment_description[0]
            and experiment_description[0][0]
        ):
            experiment_description = experiment_description[0][0]
        else:
            experiment_description = ""

        return {"DEFAULT": {"DESCRIPTION": experiment_description}}

    def load_parameters(self) -> dict:
        """Load all experiment data

        :return: a dictionary containing tuples [parameter_name, parameter_value]
        """
        db_parameters = self._load_database_parameters()
        self.deep_update(self.experiment_data, db_parameters)
        return self.deep_parameters_export(self.experiment_data)

    def get_project_type(self) -> str:
        """Returns project type from experiment config file.

        ``"none"`` means a dummy project, where every job is replaced
        by a call to ``sleep`` (for testing platforms).

        :return: project type
        """
        return self.get_section(
            ["project", "project_type"], "none", must_exists=False
        ).lower()

    def get_rerun_jobs(self) -> str:
        """Returns rerun jobs

        :return: jobs_list
        """
        try:
            return self.get_section(["RERUN", "RERUN_JOBLIST"], "")
        except KeyError:
            return ""

    def get_file_project_conf(self) -> str:
        """Returns path to project config file from experiment config file

        :return: path to project config file
        """
        return self.get_section(["PROJECT_FILES", "FILE_PROJECT_CONF"])

    def get_file_jobs_conf(self) -> str:
        """Returns path to project config file from experiment config file

        :return: path to project config file
        """
        return self.get_section(["PROJECT_FILES", "FILE_JOBS_CONF"], "")

    def get_git_project_origin(self) -> str:
        """Returns git origin from experiment config file

        :return: git origin
        """
        return self.get_section(["GIT", "PROJECT_ORIGIN"], "")

    def get_git_project_branch(self) -> str:
        """Returns git branch  from experiment's config file

        :return: git branch
        """
        return self.get_section(["GIT", "PROJECT_BRANCH"], "")

    def get_git_project_commit(self) -> str:
        """Returns git commit from experiment's config file

        :return: git commit
        """
        return self.get_section(["GIT", "PROJECT_COMMIT"], "")

    def get_git_remote_project_root(self) -> str:
        """Returns remote machine ROOT PATH

        :return: git commit
        """
        return self.get_section(["GIT", "REMOTE_CLONE_ROOT"], "")

    def get_submodules_list(self) -> list[str] | bool:
        """
        Returns submodules list from experiment's config file.
        Default is --recursive.
        Can be disabled by setting the configuration key to ``False``.
        :return: submodules to load
        """
        project_submodules: str | bool = self.get_section(
            ["GIT", "PROJECT_SUBMODULES"], ""
        )
        if project_submodules is False:
            return project_submodules
        if not isinstance(project_submodules, str):
            raise TypeError("GIT.PROJECT_SUBMODULES must be false (bool) or a string")
        return project_submodules.split(" ")

    def get_fetch_single_branch(self) -> str:
        """Returns fetch single branch from experiment's config file
        Default is -single-branch

        :return: fetch_single_branch(Y/N)
        """
        return str(self.get_section(["GIT", "FETCH_SINGLE_BRANCH"], "true")).lower()

    def get_project_destination(self) -> str:
        """Returns git commit from experiment's config file

        :return: git commit
        """
        try:
            value = self.experiment_data.get("PROJECT", {}).get(
                "PROJECT_DESTINATION", "project_files"
            )
            if not value:
                if (
                    self.experiment_data.get("PROJECT", {})
                    .get("PROJECT_TYPE", "")
                    .lower()
                    == "local"
                ):
                    value = Path(
                        self.experiment_data.get("LOCAL", {}).get("PROJECT_PATH", "")
                    ).name
                elif (
                    self.experiment_data.get("PROJECT", {})
                    .get("PROJECT_TYPE", "")
                    .lower()
                    == "svn"
                ):
                    value = (
                        self.experiment_data.get("SVN", {})
                        .get("PROJECT_URL", "")
                        .split("/")[-1]
                    )
                elif (
                    self.experiment_data.get("PROJECT", {})
                    .get("PROJECT_TYPE", "")
                    .lower()
                    == "git"
                ):
                    value = (
                        self.experiment_data.get("GIT", {})
                        .get("PROJECT_ORIGIN", "")
                        .split("/")[-1]
                    )
                    if "." in value:
                        value = value.split(".")[-2]

            return value

        except Exception as exp:
            Log.debug(str(exp))
            Log.debug(traceback.format_exc())
        return "project_files"

    def get_svn_project_url(self) -> str:
        """Gets subversion project url

        :return: subversion project url
        """
        return self.get_section(["SVN", "PROJECT_URL"])

    def get_svn_project_revision(self) -> str:
        """Get revision for subversion project

        :return: revision for subversion project
        """
        return self.get_section(["SVN", "PROJECT_REVISION"])

    def get_local_project_path(self) -> Path:
        """Gets path to origin for local project, expanding a user-home prefix.

        :return: path to local project
        """
        path = self.get_section(["LOCAL", "PROJECT_PATH"])
        if not path:
            raise AutosubmitCritical(
                "Empty project path! Please change this parameter to a valid one.", 7014
            )
        return Path(path).expanduser()

    def get_date_list(self) -> list:
        """
        Returns startdates list from experiment's config file

        :return: experiment's startdates
        """
        date_list = []
        date_value = str(self.get_section(["EXPERIMENT", "DATELIST"], "20220401"))
        # Allows to use the old format for define a list.
        if type(date_value) is not list:
            if not date_value.startswith("["):
                string = f"[{date_value}]"
            else:
                string = date_value
            split_string = nested_expr("[", "]").parse_string(string).asList()
            string_date = None
            for split in split_string[0]:
                if type(split) is list:
                    for split_in in split:
                        if split_in.find("-") != -1:
                            split_numbers = split_in.split("-")
                            for count in range(
                                int(split_numbers[0]), int(split_numbers[1]) + 1
                            ):
                                date_list.append(
                                    parse_date(
                                        string_date
                                        + str(count).zfill(len(split_numbers[0]))
                                    )
                                )
                        else:
                            date_list.append(parse_date(string_date + split_in))
                    string_date = None
                else:
                    if string_date is not None and len(str(string_date)) > 0:
                        date_list.append(parse_date(string_date))
                    string_date = split
            if string_date is not None and len(str(string_date)) > 0:
                date_list.append(parse_date(string_date))
        else:
            for str_date in date_value:
                date_list.append(parse_date(str_date))
        return date_list

    def get_num_chunks(self) -> int:
        """Returns number of chunks to run for each member

        :return: number of chunks
        """
        return int(self.get_section(["EXPERIMENT", "NUMCHUNKS"]))

    def get_chunk_ini(self, default=1) -> int:
        """Returns the first chunk from where the experiment will start

        :param default:
        :return: initial chunk
        """
        chunk_ini = self.get_section(["experiment", "CHUNKINI"], default)
        if not chunk_ini:
            return default
        return int(chunk_ini)

    def get_chunk_size_unit(self) -> str:
        """Unit for the chunk length

        :return: Unit for the chunk length  Options: {hour, day, month, year}
        """
        return self.get_section(["EXPERIMENT", "CHUNKSIZEUNIT"])

    def get_chunk_size(self, default=1) -> int:
        """Chunk Size as defined in the expdef file.

        :return: Chunksize, 1 as default.
        """
        chunk_size = self.get_section(["experiment", "CHUNKSIZE"], default)
        if not chunk_size:
            return default
        return int(chunk_size)

    def get_member_list(self, run_only=False) -> list:
        """Returns members list from experiment's config file

        :return: experiment's members
        """
        member_list: list = []
        string = str(
            self.get_section(["EXPERIMENT", "MEMBERS"], "")
            if run_only is False
            else self.get_section(["EXPERIMENT", "RUN_ONLY_MEMBERS"], "")
        )
        if not string:
            return member_list
        elif not string.startswith("["):
            string = f"[{string}]"
        split_string = nested_expr("[", "]").parse_string(string).asList()
        string_member = None
        for split in split_string[0]:
            if type(split) is list:
                for split_in in split:
                    if split_in.find("-") != -1:
                        split_numbers = split_in.split("-")
                        for count in range(
                            int(split_numbers[0]), int(split_numbers[1]) + 1
                        ):
                            member_list.append(
                                string_member + str(count).zfill(len(split_numbers[0]))
                            )
                    else:
                        member_list.append(string_member + split_in)
                string_member = None
            else:
                if string_member is not None and len(str(string_member)) > 0:
                    member_list.append(string_member)
                string_member = split
        if string_member is not None and len(str(string_member)) > 0:
            member_list.append(string_member)
        return member_list

    def get_rerun(self) -> bool:
        """Returns startdates list from experiment's config file

        :return: rerun value
        """

        return str(self.get_section(["RERUN", "RERUN"])).lower()

    def get_platform(self) -> str:
        """Returns main platforms from experiment's config file

        :return: main platforms
        """
        try:
            return self.experiment_data["DEFAULT"]["HPCARCH"].upper()
        except KeyError:
            raise AutosubmitCritical(
                "Default HPCARCH not defined in the configuration file", 7014
            )
        except Exception as exc:
            raise AutosubmitCritical(
                f"Error while reading HPCARCH from the configuration file: {exc}", 7014
            )

    def set_last_as_command(self, command):
        """Set the last autosubmit command used in the experiment's config file

        :param command: current autosubmit command
        """
        misc = self.conf_folder_yaml / "as_misc.yml"
        try:
            content = open(misc, "r").read()
            if re.search("AS_MISC:.*", content):
                content = content.replace(
                    re.search("AS_MISC:.*", content).group(0), "AS_MISC: True"
                )
            else:
                content = "AS_MISC: True\n" + content
            if re.search("AS_COMMAND:.*", content):
                content = content.replace(
                    re.search("AS_COMMAND:.*", content).group(0),
                    f"AS_COMMAND: {command}",
                )
            else:
                content = content + f"AS_COMMAND: {command}\n"
        except Exception as e:
            Log.warning(
                f"Failed to set last Autosubmit command, using fallback: {str(e)}"
            )
            content = f"AS_MISC: True\nAS_COMMAND: {command}\n"
        with open(misc, "w") as file:
            file.write(content)
        os.chmod(misc, 0o755)

    def set_version(self, autosubmit_version: str):
        """Sets autosubmit's version in autosubmit's config file

        :param autosubmit_version: autosubmit's version
        """
        version_file = self.conf_folder_yaml / "version.yml"
        try:
            content = open(version_file, "r").read()
            if re.search("AUTOSUBMIT_VERSION:.*", content):
                content = content.replace(
                    re.search("AUTOSUBMIT_VERSION:.*", content).group(0),
                    f"AUTOSUBMIT_VERSION: {autosubmit_version}",
                )
        except Exception as e:
            Log.warning(f"Failed to set Autosubmit version, using fallback: {str(e)}")
            content = "CONFIG:\n  AUTOSUBMIT_VERSION: " + autosubmit_version + "\n"
        with open(version_file, "w") as file:
            file.write(content)
        os.chmod(version_file, 0o755)

    def get_version(self) -> str:
        """Returns version number of the current experiment from autosubmit's config file

        :return: version
        """
        return str(self.get_section(["CONFIG", "AUTOSUBMIT_VERSION"], ""))

    def get_total_jobs(self) -> int | None:
        """Returns max number of running jobs from autosubmit's config file.

        :return: max number of running jobs, or None if not set
        """
        return self.get_section(["CONFIG", "TOTALJOBS"], None)

    def get_output_type(self) -> str:
        """Returns default output type, pdf if none

        :return: output type
        """
        return self.get_section(["CONFIG", "OUTPUT"], "pdf")

    def get_max_wallclock(self) -> str:
        """Returns max wallclock"""
        return self.get_section(["CONFIG", "MAX_WALLCLOCK"], "")

    def get_max_processors(self) -> str:
        """Returns max processors from autosubmit's config file"""
        return self.get_section(["CONFIG", "MAX_PROCESSORS"], -1)

    def get_max_waiting_jobs(self) -> int | None:
        """Returns max number of waiting jobs from autosubmit's config file.

        :return: max number of waiting jobs, or None if not set
        """
        return self.get_section(["CONFIG", "MAXWAITINGJOBS"], None)

    def get_default_job_type(self) -> str:
        """Returns the default job type from experiment's config file.

        :return: default type such as bash, python, r...
        """
        return self.get_section(["PROJECT_FILES", "JOB_SCRIPTS_TYPE"], "bash")

    def get_safetysleeptime(self) -> int:
        """Returns safety sleep time from autosubmit's config file.

        :return: safety sleep time
        """
        return int(self.get_section(["CONFIG", "SAFETYSLEEPTIME"], 10))

    def set_safetysleeptime(self, sleep_time: int) -> int:
        """Sets the safety sleep time in the config file.

        :param sleep_time: value to set
        """
        content = open(self._conf_parser_file).read()
        content = content.replace(
            re.search("SAFETYSLEEPTIME:.*", content).group(0),
            "SAFETYSLEEPTIME: %d" % sleep_time,
        )
        open(self._conf_parser_file, "w").write(content)

    def get_retrials(self) -> int:
        """Returns max number of retrials for job from autosubmit's config file.

        :return: safety sleep time
        """
        return self.get_section(["CONFIG", "RETRIALS"], 0)

    def get_delay_retry_time(self) -> str | int:
        """Returns delay time from autosubmit's config file.

        :return: safety sleep time
        """
        return self.get_section(["CONFIG", "DELAY_RETRY_TIME"], "-1")

    def get_notifications(self) -> str:
        """Returns if the user has enabled the notifications from autosubmit's config file.

        :return: if notifications
        """
        return str(self.get_section(["MAIL", "NOTIFICATIONS"], "false")).lower()

    def get_wrapper_type(self, wrapper=None) -> str | None:
        """Returns what kind of wrapper (VERTICAL, MIXED-VERTICAL, HORIZONTAL, HYBRID, MULTI NONE) the user
        has configured in the autosubmit's config.

        :return: wrapper type (or none)
        """
        if wrapper is None:
            wrapper = {}
        if len(wrapper) > 0:
            return wrapper.get(
                "TYPE", self.experiment_data.get("WRAPPERS", {}).get("TYPE", "")
            )
        return None

    def get_wrapper_policy(self, wrapper=None) -> str:
        """Returns what kind of policy (flexible, strict, mixed ) the user has configured in the autosubmit's config.

        :return: wrapper type (or none)
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "POLICY", self.experiment_data.get("WRAPPERS", {}).get("POLICY", "flexible")
        )

    def get_wrappers(self) -> dict:
        """Returns the jobs that should be wrapped, configured in the autosubmit's config.

        :return: expression
        """
        return self.experiment_data.get("WRAPPERS", {})

    def get_wrapper_jobs(self, wrapper=None) -> str:
        """Returns the jobs that should be wrapped, configured in the autosubmit's config.

        :return: expression (or none)
        """
        if wrapper is None:
            return ""

        return wrapper.get(
            "JOBS_IN_WRAPPER",
            self.experiment_data.get("WRAPPERS", {}).get("JOBS_IN_WRAPPER", []),
        )

    # noinspection PyMethodMayBeStatic
    def get_extensible_wallclock(self, wrapper: dict | None = None) -> int:
        """Gets extend_wallclock for the given wrapper.

        :param wrapper: wrapper
        :return: extend_wallclock
        """
        if wrapper is None:
            wrapper = {}
        return int(wrapper.get("EXTEND_WALLCLOCK", 0))

    def get_wrapper_queue(self, wrapper=None) -> str:
        """Returns the wrapper queue if not defined, will be the one of the first job wrapped.

        :return: expression (or none)
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "QUEUE", self.experiment_data.get("WRAPPERS", {}).get("QUEUE", "")
        )

    def get_wrapper_partition(self, wrapper=None) -> str:
        """Returns the wrapper queue if not defined, will be the one of the first job wrapped.

        :return: expression (or none)
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "PARTITION", self.experiment_data.get("WRAPPERS", {}).get("PARTITION", "")
        )

    def get_wrapper_method(self, wrapper=None) -> str:
        """Returns the method of make the wrapper.

        :return: method
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "METHOD", self.experiment_data.get("WRAPPERS", {}).get("METHOD", "ASThread")
        )

    def get_wrapper_check_time(self) -> int:
        """Returns time to check the status of jobs in the wrapper.

        :return: wrapper check time
        """
        return self.experiment_data.get("WRAPPERS", {}).get("CHECK_TIME_WRAPPER", 0)

    def get_wrapper_machinefiles(self, wrapper=None) -> str:
        """Returns the strategy for creating the machinefiles in wrapper jobs.

        :return: machinefiles function to use
        """
        if wrapper is None:
            wrapper = {}
        return wrapper.get(
            "MACHINEFILES",
            self.experiment_data.get("WRAPPERS", {}).get("MACHINEFILES", ""),
        )

    def get_copy_remote_logs(self) -> str:
        """Returns if the user has enabled the logs local copy from autosubmit's config file

        :return: if logs local copy
        """
        return str(self.get_section(["STORAGE", "COPY_REMOTE_LOGS"], "true")).lower()

    def get_mails_to(self) -> str | list[str]:
        """Returns the address where notifications will be sent from autosubmit's config file

        :return: The recipients as written in the configuration; a string or a list.
        """
        return self.get_section(["MAIL", "TO"], "")

    def get_communications_library(self) -> str:
        """Returns the communications library from autosubmit's config file. Paramiko by default.

        :return: communications library
        """
        return self.get_section(["COMMUNICATIONS", "API"], "paramiko")

    @staticmethod
    def is_valid_mail_address(mail_address: str) -> bool:
        """Validate an email address.

        Uses a permissive regex that accepts both standard internet
        addresses (``user@example.com``) and local/intranet addresses
        (``user@localhost``, ``user@hostname``) as described in the
        relevant RFCs (RFC 5321, RFC 5322).

        See https://github.com/BSC-ES/autosubmit/issues/1471
        """
        return (
            re.match(r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+$", mail_address) is not None
        )

    def is_valid_storage_type(self) -> bool:
        storage_type = self.get_section(["STORAGE", "TYPE"], "sqlite")
        return storage_type in ["sqlite", "postgres"]

    def is_valid_jobs_in_wrapper(self, wrapper=None) -> bool:
        if wrapper is None:
            wrapper = {}
        expression = self.get_wrapper_jobs(wrapper)
        jobs_data = self.experiment_data.get("JOBS", {}).keys()
        if expression is not None and len(str(expression)) > 0:
            for section in expression:
                if section not in jobs_data:
                    return False
        return True

    def is_valid_git_repository(self) -> bool:
        """Check if the Git project origin exists and is valid."""
        origin_exists = str(self.experiment_data["GIT"].get("PROJECT_ORIGIN", ""))
        return bool(origin_exists)

    def parse_githooks(self) -> None:
        """Parse githooks section in the configuration file."""
        proj_dir = (
            Path(BasicConfig.LOCAL_ROOT_DIR) / self.expid / BasicConfig.LOCAL_PROJ_DIR
        )
        # get project_name
        project_name = str(self.get_project_destination())

        # get githook files from proj_dir
        githook_files = [
            proj_dir / project_name / ".githooks" / f
            for f in (proj_dir / project_name / ".githooks").iterdir()
        ]
        parameters = self.load_parameters()

        # find all '%(?<!%%)\w+%(?!%%)' in githook files
        for githook_file in githook_files:
            f_name, ext = githook_file.stem, githook_file.suffix
            if ext == ".tmpl":
                with open(githook_file, "r") as f:
                    content = f.read()
                matches = re.findall(
                    "%(?<!%%)[a-zA-Z0-9_.-]+%(?!%%)", content, flags=re.IGNORECASE
                )
                for match in matches:
                    # replace all '%(?<!%%)\w+%(?!%%)' with parameters value
                    content = content.replace(match, parameters.get(match[1:-1], ""))
                with open(f_name, "w") as f:
                    f.write(content)
                    os.chmod(f_name, 0o750)

    @staticmethod
    def get_parser(parser_factory, file_path: Path) -> YAMLParser:
        """Gets parser for the given file.

        :param parser_factory:
        :param file_path: path to file to be parsed
        :return: parser
        """
        parser = parser_factory.create_parser()
        # For testing purposes
        if file_path == Path("/dummy/local/root/dir/a000/conf/") or file_path == Path(
            "dummy/file/path"
        ):
            parser.data = parser.load(file_path)
            if parser.data is None:
                parser.data = {}
            return parser

            # proj file might not be present

        if file_path.match("*proj*"):
            if file_path.exists():
                parser.data = parser.load(file_path)
                if parser.data is None:
                    parser.data = {}
            else:
                parser.data = {}
        else:
            # This block may rise an exception but all its callers handle it
            try:
                with open(file_path) as f:
                    parser.data = parser.load(f)
                    if parser.data is None:
                        parser.data = {}
            except OSError:
                parser.data = {}
                return parser
            except Exception as exp:
                raise Exception(
                    f"{str(exp)}\n This file and the correctness of its content are necessary."
                )
        return parser

    def calculate_auto_splits(self):
        """Calculate automatic splits for chunked jobs.
        Takes the "auto" value in the "SPLITS" key of chunked jobs and replaces it by a dict containing the number of splits by each month
        """
        datelist = self.experiment_data.get("EXPERIMENT", {}).get("DATELIST", "")
        chunks = int(self.experiment_data.get("EXPERIMENT", {}).get("NUMCHUNKS", 1))
        if not datelist or not chunks:
            return

        if isinstance(datelist, (str, int)):
            datelist = str(datelist).split()

        for section_name, section_data in self.jobs_data.items():
            if section_data.get("RUNNING", "once") != "chunk":
                continue

            if section_data.get("SPLITS", None) == "auto":
                splits: dict = {}
                for date_str in datelist:
                    splits[date_str] = []
                    date = datetime.strptime(date_str, "%Y%m%d")
                    Log.debug(
                        f"Calculating splits for {section_name} on date {date_str} with {chunks} chunks...This may take a while"
                    )
                    for chunk in range(1, chunks + 1):
                        splits[date_str].append(
                            calendar_chunk_section(
                                self.experiment_data, section_name, date, chunk
                            )
                        )

                self.experiment_data["JOBS"][section_name]["SPLITS"] = splits

    def get_wrapped_jobs(self) -> list[str]:
        """Return the jobs that should be wrapped.

        Read the `WRAPPERS.JOBS_IN_WRAPPER` value from `self.experiment_data` and
        normalize it to a list of job names.

        :return: Normalized list of job names.
        """
        jobs_in_wrapper = self.experiment_data.get("WRAPPERS", {}).get(
            "JOBS_IN_WRAPPER", []
        )
        if isinstance(jobs_in_wrapper, str):
            jobs_in_wrapper = (
                jobs_in_wrapper.split("&")
                if "&" in jobs_in_wrapper
                else jobs_in_wrapper.split()
            )

        return [job.strip() for job in jobs_in_wrapper if job.strip()]

    def check_files_loaded(self) -> str:
        """Returns the contents of all loaded configuration files, with a header indicating the file name.

        :return: contents of all loaded configuration files
        """
        self.reload(True)
        file_contents = ""
        for fi in self.current_loaded_files:
            path = Path(fi)
            file_contents += f"header:{path}\n"
            if path.is_file():
                with path.open("r") as file:
                    file_contents += file.read()
        return file_contents

    def get_current_wrapper(self, section: str) -> dict:
        """Returns the wrapper configuration for a given job section.

        :param section: job section
        :return: wrapper configuration
        """
        if isinstance(self.experiment_data.get("WRAPPERS", {}), dict):
            for wrapper in self.experiment_data.get("WRAPPERS", {}).values():
                if isinstance(wrapper, dict) and section in wrapper.get(
                    "JOBS_IN_WRAPPER", []
                ):
                    return wrapper
        return {}

    def get_cpmip_thresholds(self, job_section: str) -> dict:
        """Returns the CPMIP thresholds for a given job section.

        :param job_section: job section
        :return: CPMIP thresholds
        """
        thresholds = self.jobs_data.get(job_section, {}).get("CPMIP_THRESHOLDS", {})
        if isinstance(thresholds, dict):
            return thresholds
        return {}

    def set_platform_parameters(
        self, job_list: "JobList", platforms: dict[str, "Platform"]
    ) -> None:
        """Sets parameters for the platforms and job list.

        The default platform of the experiment is used to create the
        parameters prefixed by ``HPC``.

        It will update the STARTDATES value using the job list format.

        Logs a warning if the main platform is not defined.

        :param job_list: The job list.
        :param platforms: Dictionary of platforms related to the experiment.
        """
        Log.debug("Loading HPC parameters...")
        # Platform = from DEFAULT.HPCARCH, e.g. marenostrum4
        if self.get_platform() not in platforms:
            # TODO: What if you have a minimal configuration experiment?
            #       https://github.com/BSC-ES/autosubmit/issues/3201
            Log.warning("Main platform is not defined in platforms.yml")
        else:
            platform = platforms[self.get_platform()]
            # TODO: Giving self/AutosubmitConfig to platform in the add_parameters below
            #       creates a tight dependency between both, as now Platform is calling
            #       functions from AutosubmitConfig. It'd be better to do that here, so
            #       platform doesn't need to know about the AutosubmitConfig API unnecessarily.
            platform.add_parameters(self)

        # Attach parameters to JobList
        self.experiment_data["STARTDATES"] = []
        for date in job_list.get_date_list():
            self.experiment_data["STARTDATES"].append(
                date2str(date, job_list.get_date_format())
            )
