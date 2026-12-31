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

import inspect
import os
import re
from configparser import ConfigParser
from pathlib import Path

__all__ = ["BasicConfig"]

REFERENCE_PATTERN = re.compile(
    r"""
    (?<!%)                  # not preceded by another %
    %                       # opening delimiter
    \^?                     # optional special prefix
    ([a-zA-Z0-9_.-]+)       # identifier-shaped name, same class used by the engine
    (?:\^\^|,,)?            # optional modifiers
    %                       # closing delimiter, consumed
    (?!%)                   # not followed by another %
    """,
    re.VERBOSE | re.IGNORECASE,
)
"""This regex will be used to check and validate if the are strings in which the values are inbetween the percentage symbol"""


class BasicConfig:
    """Autosubmit site configuration.

    This contains configuration used by Autosubmit, before any experiment is created.
    For instance, the paths of Autosubmit folders and database.

    It also contains the default values for new experiments.
    """
    def props(self) -> dict:
        pr = {}
        for name in dir(self):
            value = getattr(self, name)
            if (
                not name.startswith("__")
                and not inspect.ismethod(value)
                and not inspect.isfunction(value)
            ):
                pr[name] = value
        return pr

    DB_DIR = str(Path("~/debug/autosubmit").expanduser())
    STRUCTURES_DIR = str(
        Path("/esarchive") / "autosubmit" / "as_metadata" / "structures"
    )
    GLOBAL_LOG_DIR = str(Path("/esarchive") / "autosubmit" / "Aslogs")
    DEFAULT_OUTPUT_DIR = str(Path("/esarchive") / "autosubmit" / "as_output" / "stats")
    JOBDATA_DIR = str(Path("/esarchive") / "autosubmit" / "as_metadata" / "data")
    HISTORICAL_LOG_DIR = str(Path("/esarchive") / "autosubmit" / "as_metadata" / "logs")
    AUTOSUBMIT_API_URL = "http://192.168.11.91:8081"
    DB_FILE = "autosubmit.db"
    AS_TIMES_DB = "as_times.db"
    DB_PATH = str(Path(DB_DIR) / DB_FILE)
    AS_TIMES_DB_PATH = str(Path(DB_DIR) / AS_TIMES_DB)
    LOCAL_ROOT_DIR = DB_DIR
    LOCAL_TMP_DIR = "tmp"
    LOCAL_ASLOG_DIR = "ASLOGS"
    LOCAL_PROJ_DIR = "proj"
    DEFAULT_PLATFORMS_CONF = ""
    CUSTOM_PLATFORMS_PATH = ""
    DEFAULT_JOBS_CONF = ""
    SMTP_SERVER = ""
    MAIL_FROM = ""
    ALLOWED_HOSTS: str | dict = ""
    DENIED_HOSTS: str | dict = ""
    CONFIG_FILE_FOUND = False
    DATABASE_BACKEND = "sqlite"
    DATABASE_CONN_URL = ""
    DATABASE_BACKUP = True
    LOG_RECOVERY_TIMEOUT: int = 60 * 5
    EXPERIMENT_LOCK_TIMEOUT: float = 10.0
    """Default timeout used when locking an experiment access.
    
    Measured in seconds.
    
    Used when no configuration file is provided.
    """
    EXPERIMENT_LOCK_RETRY_INTERVAL: float = 0.5
    """Default retry interval used when locking an experiment access.

    Measured in seconds.
    
    Used when no configuration file is provided.
    """

    # TODO: BasicConfig contains site configuration, but this function returns the experiment directory.
    #       BasicConfig.read() loads the object, and this static function is completely unrelated; it is
    #       used right now as it already existed, but it should be moved to a proper place later.
    #       Validation of expids must also be centralised, as this is not the only place where it is done.
    @staticmethod
    def expid_dir(exp_id):
        """Return the experiment directory.

        Fails if the experiment ID is not valid. The expid must be a string,
        with at least 4 characters, and without the slash folder separator.

        :param exp_id: Experiment ID.
        :raises TypeError: If the experiment ID is not valid.
        """
        if not isinstance(exp_id, str) or len(exp_id) < 4 or "/" in exp_id:
            raise TypeError(
                "Experiment ID must be a string of at least 4 characters without the folder separator symbol"
            )
        return Path(BasicConfig.LOCAL_ROOT_DIR, exp_id)

    @staticmethod
    def expid_tmp_dir(exp_id):
        return BasicConfig.expid_dir(exp_id).joinpath(BasicConfig.LOCAL_TMP_DIR)

    @staticmethod
    def expid_lock_file(exp_id):
        return BasicConfig.expid_tmp_dir(exp_id).joinpath("autosubmit.lock")

    @staticmethod
    def expid_log_dir(exp_id):
        return BasicConfig.expid_tmp_dir(exp_id).joinpath(f"LOG_{exp_id}")

    @staticmethod
    def expid_aslog_dir(exp_id):
        return BasicConfig.expid_tmp_dir(exp_id).joinpath(BasicConfig.LOCAL_ASLOG_DIR)

    @staticmethod
    def _update_config():
        """
        Updates commonly used composed paths
        """
        # Just one needed for the moment.
        BasicConfig.DB_PATH = str(Path(BasicConfig.DB_DIR) / BasicConfig.DB_FILE)
        BasicConfig.AS_TIMES_DB_PATH = str(
            Path(BasicConfig.DB_DIR) / BasicConfig.AS_TIMES_DB
        )

    @staticmethod
    def __read_file_config(file_path: Path | str):
        """
        Reads configuration file. If configuration file does not exist in given path,
        no error is raised. Configuration options also are not required to exist

        :param file_path: configuration file to read
        """
        if not os.path.isfile(file_path):
            return
        else:
            BasicConfig.CONFIG_FILE_FOUND = True
        parser = ConfigParser()
        parser.optionxform = str  # type: ignore[assignment]
        parser.read(file_path)

        if parser.has_option("database", "path"):
            BasicConfig.DB_DIR = parser.get("database", "path")
        if parser.has_option("database", "filename"):
            BasicConfig.DB_FILE = parser.get("database", "filename")
        if parser.has_option("database", "backend"):
            BasicConfig.DATABASE_BACKEND = parser.get("database", "backend")
        if parser.has_option("database", "connection_url"):
            BasicConfig.DATABASE_CONN_URL = parser.get("database", "connection_url")
        if parser.has_option("database", "backup"):
            BasicConfig.DATABASE_BACKUP = parser.getboolean("database", "backup")
        if parser.has_option("local", "path"):
            BasicConfig.LOCAL_ROOT_DIR = parser.get("local", "path")
        if parser.has_option("conf", "platforms"):
            BasicConfig.DEFAULT_PLATFORMS_CONF = parser.get("conf", "platforms")
        if parser.has_option("conf", "custom_platforms"):
            BasicConfig.CUSTOM_PLATFORMS_PATH = parser.get("conf", "custom_platforms")
        if parser.has_option("conf", "jobs"):
            BasicConfig.DEFAULT_JOBS_CONF = parser.get("conf", "jobs")
        if parser.has_option("mail", "smtp_server"):
            BasicConfig.SMTP_SERVER = parser.get("mail", "smtp_server")
        if parser.has_option("mail", "mail_from"):
            BasicConfig.MAIL_FROM = parser.get("mail", "mail_from")
        if parser.has_option("hosts", "authorized"):
            list_command_allowed = parser.get("hosts", "authorized").split("] ")
            i = 0
            for _ in list_command_allowed:
                list_command_allowed[i] = list_command_allowed[i].strip("[]")
                i = i + 1
            restrictions = {}
            for command_unparsed in list_command_allowed:
                command_allowed = command_unparsed.split(" ")
                if "," in command_allowed[0]:
                    for command in command_allowed[0].split(","):
                        if "," in command_allowed[1]:
                            restrictions[command] = command_allowed[1].split(",")
                        else:
                            restrictions[command] = [command_allowed[1]]
                else:
                    if "," in command_allowed[1]:
                        restrictions[command_allowed[0]] = command_allowed[1].split(",")
                    else:
                        restrictions[command_allowed[0]] = [command_allowed[1]]
            BasicConfig.ALLOWED_HOSTS = restrictions
        if parser.has_option("hosts", "forbidden"):
            list_command_allowed = parser.get("hosts", "forbidden").split("] ")
            i = 0
            for _ in list_command_allowed:
                list_command_allowed[i] = list_command_allowed[i].strip("[]")
                i = i + 1
            restrictions = {}
            for command_unparsed in list_command_allowed:
                command_allowed = command_unparsed.split(" ")
                if "," in command_allowed[0]:
                    for command in command_allowed[0].split(","):
                        if "," in command_allowed[1]:
                            restrictions[command] = command_allowed[1].split(",")
                        else:
                            restrictions[command] = [command_allowed[1]]
                else:
                    if "," in command_allowed[1]:
                        restrictions[command_allowed[0]] = command_allowed[1].split(",")
                    else:
                        restrictions[command_allowed[0]] = [command_allowed[1]]
            BasicConfig.DENIED_HOSTS = restrictions
        if parser.has_option("structures", "path"):
            BasicConfig.STRUCTURES_DIR = parser.get("structures", "path")
        if parser.has_option("globallogs", "path"):
            BasicConfig.GLOBAL_LOG_DIR = parser.get("globallogs", "path")
        if parser.has_option("defaultstats", "path"):
            BasicConfig.DEFAULT_OUTPUT_DIR = parser.get("defaultstats", "path")
        if parser.has_option("historicdb", "path"):
            BasicConfig.JOBDATA_DIR = parser.get("historicdb", "path")
        if parser.has_option("historiclog", "path"):
            BasicConfig.HISTORICAL_LOG_DIR = parser.get("historiclog", "path")
        if parser.has_option("autosubmitapi", "url"):
            BasicConfig.AUTOSUBMIT_API_URL = parser.get("autosubmitapi", "url")
        if parser.has_option("config", "log_recovery_timeout"):
            BasicConfig.LOG_RECOVERY_TIMEOUT = int(
                parser.get("config", "log_recovery_timeout")
            )

        # Locking.
        if parser.has_option("experiment_lock", "timeout"):
            timeout = parser.getfloat("experiment_lock", "timeout")
            if timeout <= 0:
                raise ValueError("[experiment_lock][timeout] must be greater than zero")
            BasicConfig.EXPERIMENT_LOCK_TIMEOUT = timeout
        if parser.has_option("experiment_lock", "retry_interval"):
            retry_interval = parser.getfloat("experiment_lock", "retry_interval")
            if retry_interval <= 0:
                raise ValueError(
                    "[experiment_lock][retry_interval] must be greater than zero"
                )
            BasicConfig.EXPERIMENT_LOCK_RETRY_INTERVAL = retry_interval

        if (
            BasicConfig.EXPERIMENT_LOCK_RETRY_INTERVAL
            > BasicConfig.EXPERIMENT_LOCK_TIMEOUT
        ):
            raise ValueError(
                "[experiment_lock][retry_interval] must not be greater than "
                "[experiment_lock][timeout]"
            )

    @staticmethod
    def read():
        """
        Reads configuration from .autosubmitrc files, first from /etc., then for user
        directory and last for current path.
        """
        filename = "autosubmitrc"
        dot_filename = f".{filename}"
        # Check if the environment variable is defined
        if (
            "AUTOSUBMIT_CONFIGURATION" in os.environ
            and Path(os.environ["AUTOSUBMIT_CONFIGURATION"]).exists()
        ):
            config_file_path = os.environ["AUTOSUBMIT_CONFIGURATION"]
            # Call read_file_config with the value of the environment variable
            BasicConfig.__read_file_config(config_file_path)
        else:
            try:
                user_config_path = Path.cwd() / dot_filename
            except OSError:
                # The working directory may have been deleted (for example when
                # an Autosubmit ``refresh`` removes the ``proj`` folder while the
                # user is inside it); skip the current-directory configuration
                # instead of crashing and fall back to the user and system
                # files. See GH issue #3332.
                user_config_path = None
            home_user_config_path = Path.home() / dot_filename
            etc_rc_path = Path("/etc") / filename
            legacy_etc_rc_path = Path("/etc") / dot_filename

            if user_config_path is not None and user_config_path.exists():
                BasicConfig.__read_file_config(user_config_path)
            elif home_user_config_path.exists():
                BasicConfig.__read_file_config(home_user_config_path)
            else:
                if legacy_etc_rc_path.exists():
                    BasicConfig.__read_file_config(legacy_etc_rc_path)
                # Overwrite legacy config
                if etc_rc_path.exists():
                    BasicConfig.__read_file_config(etc_rc_path)

        BasicConfig._update_config()
