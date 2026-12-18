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

import datetime
import hashlib
import locale
import logging
import os
import re
import select
import sys
from contextlib import suppress
from io import BufferedReader
from pathlib import Path
from threading import Thread
from time import sleep, time
from typing import TYPE_CHECKING

import paramiko
import Xlib.support.connect as xlib_connect
from bscearth.utils.date import date2str
from paramiko import ProxyCommand, SFTPError
from paramiko.agent import Agent
from paramiko.ssh_exception import SSHException

from autosubmit.job.job_common import Status
from autosubmit.log.log import AutosubmitCritical, AutosubmitError, Log
from autosubmit.platforms.platform import Platform

if TYPE_CHECKING:
    # Avoid circular imports
    from paramiko.channel import Channel

    from autosubmit.config.configcommon import AutosubmitConfig
    from autosubmit.job.job import Job
    from autosubmit.job.job_packages import JobPackageBase
    from autosubmit.platforms.headers import PlatformHeader

_TRANSPORT_ERRORS = (
    paramiko.SSHException,
    EOFError,
    OSError,
    ConnectionError,
    TimeoutError,
)
"""Exceptions that signal the SSH transport/session is no longer usable. When one
of these is raised Autosubmit can rebuild the connection instead of aborting.
``EOFError`` is raised by Paramiko's packetizer when the remote end closes the
socket, and it is not an ``OSError`` subclass, so it must be listed explicitly."""

_DEFAULT_SSH_KEEPALIVE = 30
"""Default number of seconds of inactivity after which Paramiko sends a keepalive
packet to keep idle timeouts from silently dropping the session."""

_DEFAULT_MAX_TRANSPORT_RETRIALS = 3
"""Default number of consecutive transport failures tolerated before Autosubmit
stops the run instead of looping through the global recovery forever."""


def threaded(fn):
    def wrapper(*args, **kwargs):
        thread = Thread(target=fn, args=args, kwargs=kwargs, name=f"{args[0].name}_X11")
        thread.start()
        return thread

    return wrapper


def _create_ssh_client() -> paramiko.SSHClient:
    """Create a Paramiko SSH Client.

    Sets up all the attributes required by Autosubmit in the :class:`paramiko.SSHClient`.
    This code is in a separated function for composition and to make it easier
    to write tests that mock the SSH client (as having this function makes it
    a lot easier).
    """
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    return ssh


def _split_hosts(host: str | None) -> list[str]:
    """Split a ``HOST`` value into its comma-separated entries.

    >>> _split_hosts("login1, login2,")
    ['login1', 'login2']
    >>> _split_hosts("login1")
    ['login1']

    :param host: The ``HOST`` value of a platform.
    :return: The entries, stripped of whitespace, without empty ones. ``[host]`` if none remain.
    """
    hosts = [entry.strip() for entry in (host or "").split(",") if entry.strip()]
    return hosts or [host or ""]


# noinspection PyMethodParameters
def _load_ssh_config(ssh_config_path: Path) -> paramiko.SSHConfig:
    """Load the SSH configuration for Paramiko.

    If the given path exists, the SSH configuration object is created and loaded from that file.

    Otherwise, the default SSH configuration object is returned. A message is also logged when
    the path does not exist.
    """
    ssh_config = paramiko.SSHConfig()

    Log.info(f"Using {ssh_config_path} as SSH configuration file")

    if ssh_config_path.exists():
        with open(ssh_config_path.expanduser(), "r") as ssh_config_file:
            ssh_config.parse(ssh_config_file)
    else:
        Log.warning(f"The SSH configuration file {ssh_config_path} does not exist!")

    return ssh_config


def _get_user_config_file(
        is_current_real_user_owner: bool,
        as_env_ssh_config_path: str | None,
        as_env_current_user: str | None,
) -> Path:
    """Retrieve the user SSH configuration file.

    Is the user is not the current real user owner, then it first tries to load
    the value from
    Maps the shared account user ssh config file to the current user config file.
    Defaults to ~/.ssh/config if the mapped file does not exist.
    Defaults to ~/.ssh/config_%AS_ENV_CURRENT_USER% if %AS_ENV_SSH_CONFIG_PATH% is not defined.

    :param is_current_real_user_owner: Whether the user is the owner of the experiment.
    :param as_env_ssh_config_path: Path to the SSH configuration file to load.
    :param as_env_current_user: The name to use loading an SSH configuration.
    :return: None
    """
    if not is_current_real_user_owner:
        if not as_env_ssh_config_path and not as_env_current_user:
            raise ValueError(
                "When user is not current real user, either `AS_ENV_SSH_CONFIG_PATH` or "
                "`AS_ENV_CURRENT_USER` must be specified!"
            )

        if as_env_ssh_config_path:
            return Path(as_env_ssh_config_path).expanduser()

        return Path(f"~/.ssh/config_{as_env_current_user}").expanduser()

    return Path("~/.ssh/config").expanduser()


def _init_poller():
    """Retrieve the system event notification mechanism.

    Uses `poll()` on Linux and `kqueue()` on BSD-based systems.

    References:
        Python select: https://docs.python.org/3/library/select.html
        poll(2): https://man7.org/linux/man-pages/man2/poll.2.html
        kqueue(2): https://man.freebsd.org/cgi/man.cgi?query=kqueue&sektion=2
    """
    return select.kqueue() if sys.platform != "linux" else select.poll()


class ParamikoPlatform(Platform):
    """Class to manage the connections to the different platforms with the Paramiko library."""

    def __init__(
            self,
            expid: str,
            name: str,
            config: dict,
            auth_password: str | list[str] | None = None,
    ):
        """An SSH-enabled platform that uses the Paramiko library.

        :param expid: Experiment ID.
        :param name: Platform name.
        :param config: Dictionary with configuration for the platform.
        :param auth_password: Optional password for 2FA.
        """
        Platform.__init__(self, expid, name, config, auth_password=auth_password)
        self._proxy: ProxyCommand | None = None
        self._ssh_output_err = ""
        self.connected = False
        self._default_queue = None
        self.job_status: dict[str, list] | None = None
        self._ssh: paramiko.SSHClient | None = None
        self._ssh_config = None
        self._ssh_output = ""
        self._host_config: dict | None = None
        self._host_config_id = None
        self.submit_cmd = ""
        self._ftpChannel: paramiko.SFTPClient | None = None
        self.transport: paramiko.Transport | None = None
        self.channels: dict = {}
        self.poller = _init_poller()
        self._header = None
        self._wrapper = None
        self.remote_log_dir: Path = Path("")
        self._init_local_x11_display()
        self.remove_log_files_on_transfer = False

        if self.config:
            self.remove_log_files_on_transfer = self._get_platform_option(
                "REMOVE_LOG_FILES_ON_TRANSFER", False
            )
        self._uses_local_api: bool = False
        # Number of consecutive transport failures for this platform. It is only
        # reset when a command completes successfully, so repeated drops that
        # survive reconnection can be detected and stop the run.
        self._consecutive_transport_failures = 0
        # Pre-submission snapshot used by get_submitted_jobs_by_name to exclude
        # stale processes from previous runs on process-based platforms.
        self._pre_submission_pids: dict[str, set[int]] = {}

    @property
    def header(self) -> "PlatformHeader":
        """Header to add to job for scheduler configuration

        :return: header
        """
        return self._header

    @property
    def wrapper(self):
        """Handler to manage wrappers

        :return: wrapper-handler
        """
        return self._wrapper

    def reset(self):
        self.close_connection()
        self.connected = False
        self._ssh = None
        self._ssh_config = None
        self._ssh_output = ""
        self._host_config = None
        self._host_config_id = None
        self._ftpChannel = None
        self.transport = None
        self.channels = {}
        self.poller = _init_poller()
        self._init_local_x11_display()

    def _transport_stuck(self, error: BaseException) -> bool:
        """Return whether the current transport must be rebuilt after ``error``.

        A ``paramiko.SSHException`` or ``EOFError`` always means the session is
        unusable (the peer closed it, or the transport is stuck in key
        negotiation). For the other transport errors the state of the connection
        is inspected, since some I/O errors can be transient.

        :param error: Exception raised while talking to the remote platform.
        :return: True if Autosubmit should reconnect before retrying.
        """
        if isinstance(error, (paramiko.SSHException, EOFError)):
            return True
        return not self.connected or not self.transport or not self.transport.is_active()

    def _is_connection_alive(self) -> bool:
        """Return whether the current SSH transport is still usable.

        The ``connected`` flag can be stale: Paramiko may keep it as ``True``
        after the remote host closed the socket. This probe sends a lightweight
        ignore message so a dead transport is detected before a command is sent.

        :return: True if the transport responded, False otherwise.
        """
        if not self.transport or not self.transport.is_active():
            return False
        try:
            self.transport.send_ignore()
        except Exception as e:
            Log.debug(f"[{self.name}] SSH keepalive probe failed: {str(e)}")
            return False
        return True

    def _record_transport_failure(self) -> None:
        """Account for a transport failure and stop the run if it keeps failing.

        The counter is only reset when a command completes successfully, so a
        platform that keeps dropping the connection after each reconnection
        eventually aborts the run instead of looping through the global recovery
        until ``CONFIG.RECOVERY_RETRIALS`` is exhausted.

        :raises AutosubmitCritical: When the consecutive failure threshold is reached.
        """
        self._consecutive_transport_failures += 1
        max_retrials = int(
            self._get_platform_option(
                "MAX_TRANSPORT_RETRIALS", _DEFAULT_MAX_TRANSPORT_RETRIALS
            )
        )
        if 0 < max_retrials <= self._consecutive_transport_failures:
            # TODO(#1448): this abort should be configurable per platform so that
            # only the primary platform stops the run while secondary platforms
            # can be skipped. See https://github.com/BSC-ES/autosubmit/issues/1448
            raise AutosubmitCritical(
                f"[{self.name}] The SSH connection failed "
                f"{self._consecutive_transport_failures} consecutive times. "
                f"Stopping the run to avoid an endless recovery loop.",
                6005,
                f"Last host used: {self.host}",
            )

    def _reset_transport_failures(self) -> None:
        """Reset the consecutive transport failure counter after a success."""
        self._consecutive_transport_failures = 0

    def test_connection(self, as_conf: "AutosubmitConfig | None") -> str | None:
        """Test if the connection is still alive, reconnect if not.

        :param as_conf: Autosubmit configuration.
        :return: ``None`` when the connection is healthy, otherwise a message
            describing the problem.
        """
        try:
            if self.connected and not self._is_connection_alive():
                Log.warning(
                    f"[{self.name}] SSH transport is no longer active, reconnecting..."
                )
                self.connected = False
            if not self.connected:
                self.reset()
                try:
                    self.restore_connection(as_conf)
                    message = "OK"
                except Exception as e:
                    Log.log.log(
                        logging.DEBUG,
                        f"SSH test connection error: {str(e)}",
                        exc_info=e,
                    )
                    message = str(e)
                if message.find("t accept remote connections") == -1:
                    try:
                        transport = self._ssh.get_transport()
                        transport.send_ignore()
                    except Exception as e:
                        Log.debug(f"Test connection error: {str(e)}")
                        message = "Timeout connection"
                        Log.debug(str(e))
                return message
            return None
        except EOFError as e:
            self.connected = False
            raise AutosubmitError(
                f"[{self.name}] not alive. Host: {self.host}", 6002, str(e)
            )
        except (OSError, AutosubmitError, AutosubmitCritical):
            self.connected = False
            raise
        except Exception as e:
            self.connected = False
            raise AutosubmitCritical(str(e), 7051)

    def restore_connection(
            self, as_conf: "AutosubmitConfig | None", log_recovery_process: bool = False
    ) -> None:
        """Restores the SSH connection to the platform.

        This is where the first connection to a remote platform normally starts in an Autosubmit
        experiment execution (name is misleading).

        It will try to connect to the remote platform, making ``max(2, number of hosts)`` attempts.

        If ``HOST`` lists several hosts, every host is tried once, in the order given. A single host is
        tried twice.

        If it is not able to connect even with the retries, it will log and raise a critical exception,
        stopping the execution.

        :param as_conf: Autosubmit configuration.
        :param log_recovery_process: Indicates that the call is made from the log retrieval process.
        :raises AutosubmitError: If the connection was not established even with multiple connection retries.
        """
        Log.info("Restoring SSH connection...")
        with suppress(Exception):
            self.reset()
        # TODO: Configure this https://github.com/BSC-ES/autosubmit/issues/986
        hosts = _split_hosts(self.host)
        # Try every host at least once, in the order given, and make at least
        # two attempts so that a single host is retried once.
        retries = max(2, len(hosts))
        last_error: Exception | None = None
        for retry in range(retries):
            host = hosts[retry % len(hosts)]
            try:
                self.connect(
                    as_conf,
                    reconnect=(retry > 0),
                    log_recovery_process=log_recovery_process,
                    host_index=retry,
                )
                if self.connected:
                    break
            except Exception as e:
                last_error = e
                Log.warning(
                    f"Failed to open SSH connection (retry #{retry + 1} of {retries}): {str(e)}"
                )
                if len(hosts) > 1 and retry + 1 < retries:
                    Log.printlog(f"Connection failed to {host}, "
                                 f"will test {hosts[(retry + 1) % len(hosts)]}: {str(e)}", 6002)

        if not self.connected:
            trace = (
                f"Can not create ssh or sftp connection to {self.host}: Connection could not be established"
                f" to platform {self.name}\n Please, check your expid on the PLATFORMS definition in YAML to"
                f" see if there are mistakes in the configuration\n Also Ensure that the login node listed"
                " on HOST parameter is available(try to connect via ssh on a terminal)\n Also you can put"
                " more than one host using a comma as separator"
            )
            if last_error is not None:
                trace += f"\n Last error: {last_error}"
            error_message = "Experiment cannot continue due to unexpected behaviour, Autosubmit will stop."
            raise AutosubmitError(error_message, 6003, trace)

    def agent_auth(self, port: int) -> bool:
        """Attempt to authenticate to the given SSH server using the most common authentication methods available.
            This will always try to use the SSH agent first, and will fall back to using the others methods if
            that fails.

        :parameter port: port to connect
        :return: True if authentication was successful, False otherwise
        """
        try:
            self._ssh._agent = Agent()
            for key in self._ssh._agent.get_keys():
                if not hasattr(key, "public_blob"):
                    key.public_blob = None
            self._ssh.connect(
                self._host_config["hostname"],
                port=port,
                username=self.user,
                timeout=60,
                banner_timeout=60,
            )
        except BaseException as e:
            Log.debug(f"Failed to authenticate with ssh-agent due to {e}")
            Log.debug("Trying to authenticate with other methods")
            return False
        return True

    def write_jobid(self, jobid: str, complete_path: str) -> None:
        try:
            lang = locale.getlocale()[1]
            if lang is None:
                lang = locale.getdefaultlocale()[1]
                if lang is None:
                    lang = "UTF-8"
            title_job = b"[INFO] JOBID=" + str(jobid).encode(lang)

            if self.check_absolute_file_exists(complete_path):
                file_type = complete_path[-3:]
                if file_type == "out" or file_type == "err":
                    with self._ftpChannel.file(complete_path, "rb+") as f:
                        # Reading into memory (Potentially slow)
                        first_line: bytes = f.readline()
                        # Not rewrite
                        if not first_line.startswith(b"[INFO] JOBID="):
                            content = f.read()
                            f.seek(0, 0)
                            f.write(title_job + b"\n\n" + first_line + content)
                        f.close()

        except Exception as exc:
            Log.error("Writing Job Id Failed : " + str(exc))

    def read_jobid_from_remote_log(self, remote_path: str) -> int | None:
        try:
            self.send_command(f"head -1 {remote_path}")
            output = self.get_ssh_output()
            first_line = output.strip()
            if first_line.startswith("[INFO] JOBID="):
                return int(first_line.split("=", 1)[1].strip())
        except (ValueError, OSError, IndexError):
            ...
        return None

    def connect(
            self,
            as_conf: "AutosubmitConfig | None",
            reconnect: bool = False,
            log_recovery_process: bool = False,
            host_index: int | None = None,
    ) -> None:
        """Establishes an SSH connection to the host.

        When ``HOST`` is a comma-separated list, each entry is resolved against
        the SSH config on its own, and only one of them is used per call.

        :param as_conf: The Autosubmit configuration object.
        :param reconnect: Indicates whether to attempt reconnection if the initial connection fails.
            Without ``host_index``, ``True`` selects the second host of the list and ``False`` the first.
        :param log_recovery_process: Specifies if the call is made from the log retrieval process.
        :param host_index: Index of the ``HOST`` entry to connect to. Wraps around the list.
        """
        try:
            self._init_local_x11_display()

            # How long to wait for a key (re)negotiation to finish before giving
            # up. Busy OpenSSH login nodes can take longer than paramiko's
            # hard-coded default (30s) to complete a rekey, which raises
            # ``SSHException: Key-exchange timed out waiting for key negotiation``.
            clear_to_send_timeout = float(
                self._get_platform_option("CLEAR_TO_SEND_TIMEOUT", 180)
            )
            # Seconds of inactivity before Paramiko sends a keepalive packet.
            # This is a period between packets, not a connection timeout.
            ssh_keepalive = int(
                self._get_platform_option("SSH_KEEPALIVE", _DEFAULT_SSH_KEEPALIVE)
            )

            is_current_real_user_owner = True if not as_conf else as_conf.is_current_real_user_owner

            ssh_config_path: Path = _get_user_config_file(
                is_current_real_user_owner,
                self.config.get("AS_ENV_SSH_CONFIG_PATH", None),
                self.config.get("AS_ENV_CURRENT_USER"),
            )

            self._ssh_config = _load_ssh_config(ssh_config_path)

            self._ssh = _create_ssh_client()

            hosts = _split_hosts(self.host)
            if host_index is None:
                host_index = 1 if reconnect else 0
            # Look up each entry on its own, so that ``Host`` blocks in the SSH
            # config match aliases listed in a comma-separated ``HOST`` value.
            self._host_config = self._ssh_config.lookup(hosts[host_index % len(hosts)])
            if "identityfile" in self._host_config:
                self._host_config_id = self._host_config["identityfile"]
            port = int(self._host_config.get("port", 22))
            if not self.two_factor_auth:
                # Agent Auth
                if not self.agent_auth(port):
                    # Public Key Auth
                    if "proxycommand" in self._host_config:
                        self._proxy = paramiko.ProxyCommand(
                            self._host_config["proxycommand"]
                        )
                        try:
                            self._ssh.connect(
                                self._host_config["hostname"],
                                port,
                                username=self.user,
                                key_filename=self._host_config_id,
                                sock=self._proxy,
                                timeout=60,
                                banner_timeout=60,
                            )
                        except Exception as e:
                            Log.warning('SSH connect failed, will try again disabling RSA algorithms'
                                        f'sha-256 and sha-512, error: {str(e)}')
                            self._ssh.connect(self._host_config['hostname'], port, username=self.user,
                                              key_filename=self._host_config_id, sock=self._proxy, timeout=60,
                                              banner_timeout=60, disabled_algorithms={'pubkeys': ['rsa-sha2-256',
                                                                                                  'rsa-sha2-512']})
                    else:
                        try:
                            self._ssh.connect(
                                self._host_config["hostname"],
                                port,
                                username=self.user,
                                key_filename=self._host_config_id,
                                timeout=60,
                                banner_timeout=60,
                            )
                        except Exception as e:
                            Log.warning(f'SSH connection to {self.user}@{self._host_config["hostname"]} -p {port} '
                                        f'failed (certificate: {self._host_config_id}), will try again '
                                        f'disabling RSA algorithms sha-256 and sha-512, error: {str(e)}')
                            self._ssh.connect(self._host_config['hostname'], port, username=self.user,
                                              key_filename=self._host_config_id, timeout=60, banner_timeout=60,
                                              disabled_algorithms={'pubkeys': ['rsa-sha2-256', 'rsa-sha2-512']})
                self.transport = self._ssh.get_transport()
                self.transport.banner_timeout = 60
                self.transport.clear_to_send_timeout = clear_to_send_timeout
            else:
                Log.warning("2FA is enabled, this is an experimental feature and it may not work as expected")
                Log.warning("nohup can't be used as the password will be asked")
                Log.warning("If you are using a token, please type the token code when asked")

                self.transport = paramiko.Transport(
                    (self._host_config["hostname"], port)
                )
                self.transport.start_client()

                try:
                    self.transport.auth_publickey(
                        self.user,
                        paramiko.Ed25519Key.from_private_key_file(
                            self._host_config_id[0]
                        ),
                    )
                    self.transport.auth_interactive_dumb(self.user)
                    self.transport.open_session()
                except Exception as e:
                    Log.printlog(f"2FA authentication failed: {str(e)}", 7000)
                    raise
                if self.transport.is_authenticated():
                    self._ssh._transport = self.transport
                    self.transport.banner_timeout = 60
                    self.transport.clear_to_send_timeout = clear_to_send_timeout
                else:
                    self.transport.close()
                    raise SSHException
            if self.transport is not None:
                self.transport.set_keepalive(ssh_keepalive)
            self._ftpChannel = paramiko.SFTPClient.from_transport(
                self.transport, window_size=pow(4, 12), max_packet_size=pow(4, 12)
            )
            self._ftpChannel.get_channel().settimeout(120)
            self.connected = True
            if not log_recovery_process:
                self.spawn_log_retrieval_process(as_conf)
        except SSHException:
            self.connected = False
            raise
        except OSError as e:
            self.connected = False
            if "refused" in str(e.strerror).lower() or "name or service not known" in str(e.strerror).lower():
                raise SSHException(f" {self.host} doesn't accept remote connections. "
                                   f"Check if there is an typo in the hostname")
            else:
                raise AutosubmitError("File can't be located due an slow or timeout connection", 6016, str(e))
        except Exception as e:
            self.connected = False
            hostname = self._host_config.get("hostname", "") if self._host_config else ""
            if not reconnect and "," in hostname:
                self.restore_connection(as_conf)
            else:
                raise AutosubmitError(
                    "Couldn't establish a connection to the specified host, wrong configuration?",
                    6003,
                    str(e),
                )

    # TODO: This may not appear as used in an IDE search, but in reality it is.
    #       It is called via a ``Platform``-typed object; ``Platform`` doesn't
    #       have ``remove_multiple_files``, thus the confused IDE. If it is
    #       common to all platforms, then we should move it to the ``Platform``
    #       class, if not, then we probably need to review the type of the
    #       ``self.platform`` in ``job_package.py``.
    def remove_multiple_files(self, filenames):
        log_dir = self.tmp_path / f"LOG_{self.expid}"
        multiple_delete_previous_run = str(log_dir / "multiple_delete_previous_run.sh")
        if log_dir.exists():
            lang = locale.getlocale()[1]
            if lang is None:
                lang = locale.getdefaultlocale()[1]
                if lang is None:
                    lang = "UTF-8"
            open(multiple_delete_previous_run, "wb+").write(
                ("rm -f " + filenames).encode(lang)
            )
            os.chmod(multiple_delete_previous_run, 0o770)
            self.send_file(multiple_delete_previous_run, False)
            command = str(self.files_path / "multiple_delete_previous_run.sh")
            if self.send_command(command, ignore_log=True):
                return self._ssh_output
        return ""

    def send_file(self, filename, check=True) -> bool:
        if check:
            self.check_remote_log_dir()
            self.delete_file(filename)
        local_path = str(self.tmp_path / filename)
        remote_path = str(self.files_path / Path(filename).name)
        try:
            self._ftpChannel.put(local_path, remote_path)
            self._ftpChannel.chmod(remote_path, os.stat(local_path).st_mode)
            return True
        except OSError as e:
            raise AutosubmitError(
                f"Cannot send file {local_path} to {remote_path}. "
                f"Connection does not appear to be active: {str(e)}",
                6004,
            )
        except Exception as e:
            raise AutosubmitError(
                f"Cannot send file {local_path} to {remote_path}. "
                f"An unexpected error occurred: {str(e)}",
                6004,
            )

    def get_logs_files(self, exp_id: str, remote_logs: tuple[str, str]) -> None:
        (job_out_filename, job_err_filename) = remote_logs
        self.get_files([job_out_filename, job_err_filename], False, f"LOG_{exp_id}")

    def _chunked_md5(self, file_buffer: BufferedReader) -> str:
        """Calculate the MD5 checksum of a file in chunks to avoid high memory usage.

        :param file: A file-like object opened in binary mode.
        :return: The MD5 checksum as a hexadecimal string.
        """
        CHUNK_SIZE = 64 * 1024  # 64KB
        md5_hash = hashlib.md5()
        for chunk in iter(lambda: file_buffer.read(CHUNK_SIZE), b""):
            md5_hash.update(chunk)
        return md5_hash.hexdigest()

    def _checksum_validation(self, local_path: str, remote_path: str) -> bool:
        """Validates that the checksum of the local file matches the checksum of the remote file.

        :param local_path: Path to the local file.
        :param remote_path: Path to the remote file.
        """
        try:
            with open(local_path, "rb") as local_file:
                local_md5 = self._chunked_md5(local_file)
            with self._ftpChannel.file(remote_path, "rb") as remote_file:
                remote_md5 = self._chunked_md5(remote_file)
            return local_md5 == remote_md5
        except Exception as exc:
            Log.warning(f"Checksum validation failed: {exc}")
            return False

    # Gets .err and .out
    def get_file(
            self,
            filename: str,
            must_exist: bool = True,
            relative_path: str = "",
            ignore_log: bool = False,
            wrapper_failed: bool = False,
    ) -> bool:
        """Copies a file from the current platform to experiment's tmp folder

        :param filename: file name
        :param must_exist: If True, raises an exception if file can not be copied
        :param relative_path: path inside the tmp folder
        :param ignore_log:
        :param wrapper_failed:
        :return: True if file is copied successfully, false otherwise
        """
        local_path = Path(self.tmp_path) / relative_path
        if not local_path.exists():
            local_path.mkdir(parents=True, exist_ok=True)

        file_path = local_path / filename
        if file_path.exists():
            file_path.unlink()
        remote_path = str(self.files_path / filename)
        try:
            self._ftpChannel.get(remote_path, str(file_path))

            # Remove file from remote if configured and checksum matches
            is_log_file = bool(re.match(r".*\.(out|err)(\.(xz|gz))?$", filename))
            if (
                    is_log_file
                    and self.remove_log_files_on_transfer
                    and self._checksum_validation(str(file_path), remote_path)
            ):
                try:
                    self._ftpChannel.remove(remote_path)
                except Exception as e:
                    Log.warning(f"Failed to remove remote file {remote_path}: {e}")

            return True
        except Exception as e:
            Log.debug(f"Could not retrieve file {filename} from platform {self.name}: {str(e)}")
            with suppress(Exception):
                os.remove(file_path)
            # FIXME: Huh, probably a bug here? See unit/test_paramiko_platform function test_get_file_errors
            if "garbage" in str(e).lower():
                if not ignore_log:
                    Log.printlog(f"File {filename} seems to no exists (skipping)", 5004)
            if must_exist:
                if not ignore_log:
                    Log.printlog(f"File {filename} does not exist", 6004)
            else:
                if not ignore_log:
                    Log.printlog(f"Log file couldn't be retrieved: {filename}", 5000)
        return False

    def delete_file(self, filename: str) -> bool:
        """Deletes a file from this platform

        :param filename: file name
        :return: True if successful or file does not exist
        """
        remote_file = self.files_path / filename
        try:
            self._ftpChannel.remove(str(remote_file))
            return True
        except OSError:
            # No such file
            # There is no need of logging this as it is expected behaviour when the experiment runs for the first time
            return False

        except Exception as e:
            # Change to Path
            Log.error(
                f"Could not remove file {str(remote_file)}, something went wrong with the platform", 6004, str(e),
            )
            if "garbage" in str(e).lower():
                raise AutosubmitCritical(
                    "Wrong User or invalid .ssh/config. Or invalid user in the definition of PLATFORMS in "
                    "YAML or public key not set ", 7051, str(e),
                )
            return False

    def move_file(self, src: str, dest: str, must_exist: bool = False) -> bool:
        """Moves a file on the platform (includes .err and .out).

        :param src: source name
        :param dest: destination name
        :param must_exist: ignore if file exist or not
        """
        src_path = ""
        path_root = self.files_path
        try:
            src_path = str(path_root / src)
            dest_path = str(path_root / dest)
            try:
                self._ftpChannel.stat(dest_path)
            except OSError:
                self._ftpChannel.rename(src_path, dest_path)
            return True
        except OSError as e:
            if "garbage" in str(e).lower():
                raise AutosubmitError(
                    f"File {src_path} does not exist, something went "
                    f"wrong with the platform",
                    6004,
                    str(e),
                )
            if must_exist:
                raise AutosubmitError(
                    f"File {src_path} does not exist", 6004, str(e)
                )
            else:
                Log.debug(f"File {path_root} does not exist ")
                return False
        except Exception as e:
            if "garbage" in str(e).lower():
                raise AutosubmitError(
                    f"File {src_path} does not exist", 6004, str(e)
                )
            if must_exist:
                raise AutosubmitError(
                    f"File {src_path} does not exist", 6004, str(e)
                )
            else:
                Log.printlog(
                    f"Log file couldn't be moved: {src_path}", 5001
                )
                return False

    def get_job_energy_cmd(self, job_id):
        raise NotImplementedError  # pragma: no cover

    def check_job_energy(self, job_id: int) -> str:
        """Checks job energy and return values. Defined in child classes.

        :param job_id: ID of Job.
        :return: submit time, start time, finish time, energy.
        """
        check_energy_cmd = self.get_job_energy_cmd(job_id)
        self.send_command(check_energy_cmd)
        return self.get_ssh_output()

    def submit_multiple_jobs(
            self, script_names: dict[str, 'JobPackageBase']
    ) -> list[str] | list[int]:
        """Submit multiple scripts to the platform.

        :param script_names: Script filenames to submit on the remote platform.
        :raises AutosubmitError: If the submission command fails or no submit output can be parsed.
        :raises AutosubmitCritical: If Slurm reports a critical submission failure.
        :return: Submitted Slurm job identifiers in submission order.
        """

        if not script_names:
            return []

        self._pre_submission_pids = {}
        self._pre_submission_snapshot(list(script_names.keys()))

        cmd = self.get_multi_submit_cmd(script_names)
        self.send_command(cmd)
        jobs_ids = None

        # If it is a critical, no jobs will be submitted at all, stop autosubmit
        with suppress(AutosubmitError):
            jobs_ids = self.get_submitted_job_id(self.get_ssh_output())

        # Fallback to retrieving job IDs by script names if they cannot be parsed from the submission output or if the number of parsed IDs does not match the number of submitted scripts
        # This should be a rare case, and it is expected that most platforms will return the job IDs directly in the submission output, but this is a safeguard to ensure we can still track the submitted jobs even if the output format is not as expected.
        if not jobs_ids or len(jobs_ids) != len(script_names):
            # we acknowledge the diff possible data types, TODO fix in #3448
            candidate_to_cancel: list[str | int] = list(jobs_ids or [])
            jobs_ids = self.get_submitted_jobs_by_name(script_names)
            if not jobs_ids or len(jobs_ids) != len(script_names):
                # And we deduplicate to keep previous behavior
                to_cancel = dict.fromkeys([*candidate_to_cancel, *(jobs_ids or [])])
                self.cancel_jobs([str(job_id) for job_id in to_cancel.keys()])
                raise AutosubmitError(
                    "Failed to retrieve job IDs for submitted jobs. Submission output: "
                    f"{self.get_ssh_output()}",
                    6005,
                )

        return jobs_ids

    def _get_process_list_output(self) -> str:
        """Return the output of ``ps -eo pid,cmd`` for this platform.

        The default implementation returns an empty string, which means no
        PID-based snapshot or fallback lookup is performed. Platforms that
        manage jobs as OS processes (local, ps) override this to return the
        actual process list — via subprocess for local execution or via SSH
        for remote execution.

        :return: Raw ``ps -eo pid,cmd`` output, or an empty string if not supported.
        """
        return ""

    def _pre_submission_snapshot(self, script_names: list[str]) -> None:
        """The default implementation snapshots currently running process IDs for
        the given script names using `_get_process_list_output`, so that
        `get_submitted_jobs_by_name` can filter out pre-existing PIDs.

        Platforms that track jobs differently (e.g. ecaccess job IDs) override
        this method to populate their own pre-submission state instead.

        :param script_names: Script filenames about to be submitted.
        """
        with suppress(Exception):
            output = self._get_process_list_output()
            if not output:
                return
            pre: dict[str, set[int]] = {}
            for line in output.splitlines():
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    pid, cmd = int(parts[0]), parts[1]
                    for script_name in script_names:
                        stem = Path(script_name).stem
                        if stem in cmd:
                            pre.setdefault(stem, set()).add(pid)
            self._pre_submission_pids = pre

    def get_submitted_jobs_by_name(self, script_names: list[str]) -> list[int]:
        """Return submitted process IDs by script name.

        This is a fallback used when the submission command does not return
        one recoverable ID per submitted script. It reads the current process
        list via `_get_process_list_output`, filters out any PIDs that
        existed before submission (captured by `_pre_submission_snapshot`),
        and returns the highest new PID for each script.

        Platforms that do not override `_get_process_list_output` will
        always get an empty list, which signals the caller to raise an error.

        :param script_names: List of script filenames that were submitted.
        :return: Matching process IDs in submission order, one per script.
            Returns an empty list if any script has no newly submitted process.
        """
        output = self._get_process_list_output()
        if not output:
            return []

        name_to_pids: dict[str, set[int]] = {}
        for line in output.splitlines():
            parts = line.split(None, 1)
            if len(parts) == 2 and parts[0].isdigit():
                pid, cmd = int(parts[0]), parts[1]
                for script_name in script_names:
                    stem = Path(script_name).stem
                    if stem in cmd:
                        name_to_pids.setdefault(stem, set()).add(pid)

        submitted_pids: list[int] = []
        for script_name in script_names:
            stem = Path(script_name).stem
            all_pids = name_to_pids.get(stem, set())
            new_pids = all_pids - self._pre_submission_pids.get(stem, set())
            if not new_pids:
                return []
            submitted_pids.append(max(new_pids))

        return submitted_pids

    def job_is_over_wallclock(self, job, job_status, cancel=False):
        if job.is_over_wallclock():
            try:
                job.check_completion()
                job_status = job.new_status
            except Exception as e:
                job_status = Status.FAILED
                Log.debug(f"Unexpected error checking completed files for a job over wallclock: {str(e)}")

            if cancel and job_status is Status.FAILED:
                try:
                    if self.cancel_cmd is not None and job.id:
                        Log.warning(f"Job {job.id} is over wallclock, cancelling job")
                        job.platform.send_command(self.cancel_cmd + " " + str(job.id))
                    elif not job.id:
                        Log.warning(f"Skipping cancellation of job with invalid ID: {job.id}")
                except Exception as e:
                    Log.debug(f"Error cancelling job {job.id}: {str(e)}")
        return job_status

    def get_completed_job_names(self, job_names: list[str] | None = None) -> list[str]:
        """Retrieve the names of all files ending with '_COMPLETED' from the remote log directory using SSH.

        :param job_names: If provided, filters the results to include only these job names.
        :return: List of job names with COMPLETED files.
        """
        final_job_names = []
        if self.expid in str(self.remote_log_dir):  # Ensure we are in the right experiment
            if not job_names:
                pattern = "-name '*_COMPLETED'"
            else:
                pattern = " -o ".join(
                    [f"-name '{name}_COMPLETED'" for name in job_names]
                )
            cmd = f"find {self.remote_log_dir} -maxdepth 1 \\( {pattern} \\) -type f"
            self.send_command(cmd)
            output = self.get_ssh_output()
            completed_files = [f for f in output.strip().split("\n") if f]
            final_job_names = [
                Path(file).name.replace("_COMPLETED", "") for file in completed_files
            ]
        return final_job_names

    def get_failed_job_names(
            self, job_names_provided: list[str] | None = None
    ) -> list[str]:
        """Retrieve the names of all files ending with '_FAILED' from the remote log directory using SSH.

        :param job_names_provided: If provided, filters the results to include only these job names.
        :return: List of job names with FAILED files.
        """
        job_names = []
        if self.expid in str(self.remote_log_dir):
            if not job_names_provided:
                cmd = f"find {self.remote_log_dir} -maxdepth 1 -name '*_FAILED' -type f"
            else:
                patterns = " -o ".join(
                    [f"-name '{name}_FAILED'" for name in job_names_provided]
                )
                cmd = f"find {self.remote_log_dir} -maxdepth 1 \\( {patterns} \\) -type f"
            self.send_command(cmd)
            output = self.get_ssh_output()
            completed_files = output.strip().split("\n") if output else []
            job_names = [
                Path(file).name.replace("_FAILED", "") for file in completed_files
            ]
        return job_names

    def delete_previous_run_files_by_job_names(self, job_names: list[str]) -> None:
        """Deletes the COMPLETED, FAILED for the given job names.

        :param job_names: List of job names whose COMPLETED, FAILED, and STAT files should be deleted.
        """
        if job_names and self.expid in str(self.remote_log_dir):  # Ensure we are in the right experiment
            job_name_str = " -o -name ".join(
                [f"'{name}_COMPLETED' -o -name '{name}_FAILED'" for name in job_names]
            )
            cmd = f"find {self.remote_log_dir} -maxdepth 1 \\( -name {job_name_str} \\) -type f -delete"
            self.send_command(cmd)

    def delete_previous_stat_files_by_job_names(self, job_names: list[str]) -> None:
        """Deletes all previous STAT files for the given job names.

        Removes ``{name}_STAT_*`` files from the remote log directory for each job name provided.

        :param job_names: List of job names whose STAT files should be deleted.
        """
        if job_names and self.expid in str(self.remote_log_dir):  # Ensure we are in the right experiment
            stat_name_str = " -o ".join(
                [f"-name '{name}_STAT_*'" for name in job_names]
            )
            stat_cmd = f"find {self.remote_log_dir} -maxdepth 1 \\( {stat_name_str} \\) -type f -delete"
            self.send_command(stat_cmd)

    def delete_previous_checkpoint_files_by_job_names(self, job_names: list[str]) -> None:
        """Deletes all previous CHECKPOINT files for the given job names.

        Removes ``{name}_CHECKPOINT_*`` files from the remote log directory for each job name
        provided, across all attempts and steps.

        :param job_names: List of job names whose CHECKPOINT files should be deleted.
        """
        if job_names and self.expid in str(self.remote_log_dir):  # Ensure we are in the right experiment
            checkpoint_name_str = " -o ".join(
                [f"-name '{name}_CHECKPOINT_*'" for name in job_names]
            )
            checkpoint_cmd = f"find {self.remote_log_dir} -maxdepth 1 \\( {checkpoint_name_str} \\) -type f -delete"
            self.send_command(checkpoint_cmd)

    @staticmethod
    def _resolve_status(last_line: str) -> int:
        """Resolves the job status based on the last line of the STAT file.
        :param last_line: The last line read from the STAT file.
        :return: The resolved job status as a Status enum member.
        """

        if last_line.isdigit():
            return Status.RUNNING
        elif last_line == "COMPLETED":
            return Status.COMPLETED
        elif last_line == "FAILED":
            return Status.FAILED
        else:
            return Status.QUEUING

    @staticmethod
    def _resolve_stat_status(
            job_name: str,
            stat_status: Status,
            scheduler_job_status: int,
            finished_time: float | None,
            io_safe_wait: int,
            now: float,
    ) -> tuple[int, float | None]:
        """Resolve final job status from STAT file and scheduler information.

        :param job_name: Job name for logging.
        :param stat_status: Status from STAT file lookup.
        :param scheduler_job_status: Status from scheduler.
        :param finished_time: Current finished_time of the job (timer start).
        :param io_safe_wait: IO_SAFE_WAIT threshold in seconds.
        :param now: Current time (epoch seconds) for elapsed calculation.
        :return: Tuple of (new_status, new_finished_time).
        """
        if stat_status in (Status.COMPLETED, Status.FAILED):
            return stat_status, None

        if scheduler_job_status in (Status.COMPLETED, Status.FAILED):
            if finished_time is None:
                finished_time = now
            elapsed = now - finished_time
            if elapsed >= io_safe_wait:
                Log.warning(
                    f"Couldn't fetch status from STAT file for job {job_name} after waiting {elapsed} seconds since job finished. "
                    f"Falling back to scheduler status {scheduler_job_status} for final job status."
                )
                return scheduler_job_status, None
            return Status.RUNNING, finished_time

        if stat_status == Status.RUNNING:
            return Status.RUNNING, None

        return scheduler_job_status, None

    def confirm_done_jobs_via_stat(self, job_list: list) -> dict[str, "Status"]:
        """Read remote STAT files and resolve job status from their last line.

        STAT format (four lines): submit_time, start_time, end_time, status.
        - If the file has a single numeric line the job is treated as QUEUING
          (submitted but not yet started).
        - Otherwise the last line is passed to ``_resolve_status``.

        :param job_list: Jobs to confirm via STAT files.
        :return: Mapping of job names to resolved Status.
        """
        if not job_list:
            return {}

        file_to_job: dict[str, str] = {
            str(self.remote_log_dir / f"{job.name}_STAT_{job.fail_count}"): job.name
            for job in job_list
        }
        result: dict[str, str] = {job.name: "" for job in job_list}

        paths_str = " ".join(f'"{p}"' for p in file_to_job)
        cmd = f'for f in {paths_str}; do res=$(awk \'END{{if(NR==1 && $0 ~ /^[0-9]+$/) print "QUEUING"; else print $0}}\' "$f" 2>/dev/null); printf "%s: \\"%s\\"\\n" "$f" "${{res:-None}}"; done'
        self.send_command(cmd, ignore_log=True)

        output = self._ssh_output
        for line in output.splitlines():
            parts = line.split(":", 1)
            if len(parts) != 2:
                Log.debug(f"Unexpected STAT output line (no separator): {line}")
                continue
            current_path = parts[0].strip()
            job = file_to_job.get(current_path)
            if not job:
                Log.debug(f"STAT file path did not match any job: {current_path}")
                continue
            status = parts[1].strip().strip('"')
            result[job] = self._resolve_status(status)

        return result

    def _check_jobid_in_queue(self, ssh_output: str, job_list_cmd: str) -> bool:
        """Return True if all job IDs in job_list_cmd appear in ssh_output.

        :param ssh_output: Output from the remote queue command; may be None.
        :param job_list_cmd: Comma-separated string of job IDs with a trailing comma.
        :return: True if every job ID is found in ssh_output, False otherwise.
        """
        if not ssh_output:
            return False
        for job in job_list_cmd[:-1].split(","):
            if job not in ssh_output:
                return False
        return True

    def parse_job_list(self, job_list: list) -> str:
        """Convert a list of job_list to job_list_cmd
        :param job_list: A list of jobs.
        :return: A comma-separated string containing the job IDs.
        """
        job_list_cmd = ""
        if job_list:
            for job in job_list:
                # TODO: revise the why of having this default value
                job_list_cmd += str(job.id) + "," if job.id else "0,"
            if job_list_cmd[-1] == ",":
                job_list_cmd = job_list_cmd[:-1]
        return job_list_cmd

    def check_all_jobs(
            self, job_list: list["Job"], as_conf: "AutosubmitConfig", retries: int = 5
    ) -> None:
        """Checks jobs running status and updates job.new_status.

        :param job_list: list of jobs
        :param as_conf: config
        :param retries: retries
        """
        job_list_cmd = self.parse_job_list(job_list)
        cmd = self.get_check_all_jobs_cmd(job_list_cmd)
        sleep_time = 5
        remote_error = False
        e_msg = ""

        try:
            self.send_command(cmd)
        except AutosubmitError as e:
            e_msg = e.error_message
            remote_error = True
        if not remote_error:
            while (
                    not self._check_jobid_in_queue(self.get_ssh_output(), job_list_cmd)
                    and retries > 0
            ):
                try:
                    self.send_command(cmd)
                except AutosubmitError as e:
                    e_msg = e.error_message
                    remote_error = True
                    break
                Log.debug(f"Retrying check job command: {cmd}")
                Log.debug(f"retries left {retries}")
                Log.debug(f"Will be retrying in {sleep_time} seconds")
                retries -= 1
                sleep(sleep_time)
                sleep_time = sleep_time + 5

            # Abort early: a retry inside the while loop raised an SSH error.
            if remote_error:
                raise AutosubmitError(e_msg, 6000)

            # This only indicates that the scheduler has released the job resources.
            job_list_status = self.get_ssh_output()
            # Ideally, we should rely in stat files, as it indicates that every IO file has been flushed, the data is on the login node and the job is really finished.
            stat_statuses = self.confirm_done_jobs_via_stat(job_list)

            if retries >= 0:
                Log.debug("Successful check job command")
                for job in job_list:
                    try:
                        job_id = int(job.id)
                    except (TypeError, ValueError) as ve:
                        raise AutosubmitCritical(
                            f"Job ID {job.id} for job {job.name} is not an integer, cannot check job status",
                            7050,
                            str(ve),
                        )
                    scheduler_job_status = self.parse_all_jobs_output(
                        job_list_status, job_id
                    )
                    while len(scheduler_job_status) <= 0 <= retries:
                        retries -= 1
                        self.send_command(cmd)
                        job_list_status = self.get_ssh_output()
                        scheduler_job_status = self.parse_all_jobs_output(
                            job_list_status, job_id
                        )
                        if len(scheduler_job_status) <= 0:
                            Log.debug(f"Retrying check job command: {cmd}")
                            Log.debug(f"retries left {retries}")
                            Log.debug(f"Will be retrying in {sleep_time} seconds")
                            sleep(sleep_time)
                            sleep_time = sleep_time + 5

                    # check real_status of scheduler
                    if scheduler_job_status in self.job_status["RUNNING"]:
                        scheduler_job_status = Status.RUNNING
                    elif scheduler_job_status in self.job_status["QUEUING"]:
                        scheduler_job_status = Status.QUEUING
                    elif scheduler_job_status in self.job_status["COMPLETED"]:
                        scheduler_job_status = Status.COMPLETED
                    elif scheduler_job_status in self.job_status["FAILED"]:
                        scheduler_job_status = Status.FAILED
                    else:
                        scheduler_job_status = Status.UNKNOWN

                    stat_status = stat_statuses.get(job.name, Status.UNKNOWN)
                    new_status, new_finished_time = self._resolve_stat_status(
                        job.name,
                        stat_status,
                        scheduler_job_status,
                        job.finished_time,
                        self.IO_SAFE_WAIT,
                        time(),
                    )
                    job.finished_time = new_finished_time
                    job.new_status = new_status

            # check and set if there is any_job without timestamp
            self.set_start_time_from_remote_stat_file(
                [
                    job
                    for job in job_list
                    if not job.start_time_timestamp
                       and job.new_status
                       in [Status.RUNNING, Status.COMPLETED, Status.FAILED]
                ]
            )
            # Safeguard 3: Is over_wallclock?
            for job in [
                job
                for job in job_list
                if job.new_status == Status.RUNNING
                   and str(job.wrapper_type).lower() == "none"
            ]:
                job_status = job.new_status
                wallclock = job.wallclock
                if wallclock == "00:00":
                    wallclock = job.platform.max_wallclock
                if wallclock != "00:00" and wallclock != "00:00:00" and wallclock != "":
                    job_status = self.job_is_over_wallclock(
                        job, job_status, cancel=True
                    )
                job.new_status = job_status
        elif remote_error:
            raise AutosubmitError(e_msg, 6000)
        else:
            raise AutosubmitError(
                "Failed to check job status after multiple retries", 6000
            )

    def set_start_time_from_remote_stat_file(self, job_list: list["Job"]) -> None:
        """Set ``start_time_timestamp`` from line 1 (second line) of each remote STAT file.

        STAT format: submit_time (L0), start_time (L1), end_time (L2), status (L3).
        Reads line 1 (not line 0) because submit_time was written at submission time.

        :param job_list: Jobs whose start times should be filled from remote STAT files.
        """
        if not job_list:
            return

        file_to_job: dict[str, Job] = {
            str(self.remote_log_dir / f"{job.name}_STAT_{job.fail_count}"): job
            for job in job_list
        }

        paths_str = " ".join(f'"{p}"' for p in file_to_job)
        cmd = (
            f"for f in {paths_str}; do "
            f"res=$(sed -n '2p' \"$f\" 2>/dev/null); "
            f'printf "%s: \\"%s\\"\\n" "$f" "${{res:-None}}"; '
            f"done"
        )
        self.send_command(cmd, ignore_log=True)
        output = self._ssh_output

        for line in output.splitlines():
            parts = line.split(":", 1)
            if len(parts) != 2:
                continue
            current_path = parts[0].strip()
            raw_value = parts[1].strip().strip('"')
            job = file_to_job.get(current_path)
            if not job:
                continue
            try:
                start_epoch = float(raw_value)
                job.start_time_timestamp = datetime.datetime.fromtimestamp(
                    start_epoch
                ).strftime("%Y%m%d%H%M%S")
            except (ValueError, OSError):
                Log.warning(
                    f"Could not parse start time from STAT file for job {job.name}. "
                    f"Using current datetime."
                )
                job.start_time_timestamp = date2str(datetime.datetime.now(), "S")

    def get_job_id_by_job_name(self, job_name, retries: int = 2) -> str | list[str]:
        """Get job id by job name

        :param job_name:
        :param retries: retries
        :return: job id
        """
        job_ids = ""
        cmd = self.get_job_id_by_job_name_cmd(job_name)
        self.send_command(cmd)
        job_id_name = self.get_ssh_output()
        while len(job_id_name) <= 0 < retries:
            self.send_command(cmd)
            job_id_name = self.get_ssh_output()
            retries -= 1
            sleep(2)
        if retries >= 0:
            # get id last line
            job_ids_names = job_id_name.split("\n")[1:-1]
            # get all ids by job-name
            job_ids = [job_id.split(",")[0] for job_id in job_ids_names]
        return job_ids

    def get_check_all_jobs_cmd(self, jobs_id: str) -> str:
        """Returns command to check jobs status on remote platforms.

        :param jobs_id: id of jobs to check
        :return: command to check job status
        """
        raise NotImplementedError  # pragma: no cover

    def get_job_id_by_job_name_cmd(self, job_name: str) -> str:
        """Returns command to get job id by job name on remote platforms

        :param job_name:
        :return: str
        """
        return NotImplementedError  # pragma: no cover

    def x11_handler(self, channel, xxx_todo_changeme):
        """Handler for incoming x11 connections.

        For each x11 incoming connection:

        - get a connection to the local display
        - maintain bidirectional map of remote x11 channel to local x11 channel
        - add the descriptors to the poller
        - queue the channel (use transport.accept())

        Incoming connections come from the server when we open an actual GUI application.
        """
        (_, _) = xxx_todo_changeme  # TODO: addr, port, but never used?
        x11_chanfd = channel.fileno()
        local_x11_socket = xlib_connect.get_socket(*self.local_x11_display[:4])
        local_x11_socket_fileno = local_x11_socket.fileno()
        self.channels[x11_chanfd] = channel, local_x11_socket
        self.channels[local_x11_socket_fileno] = local_x11_socket, channel
        self.poller.register(x11_chanfd, select.POLLIN)
        self.poller.register(local_x11_socket, select.POLLIN)
        self.transport._queue_incoming_channel(channel)

    def flush_out(self, session):
        while session.recv_ready():
            sys.stdout.write(session.recv(4096).decode(locale.getlocale()[1]))
        while session.recv_stderr_ready():
            sys.stderr.write(session.recv_stderr(4096).decode(locale.getlocale()[1]))

    @threaded
    def x11_status_checker(self, session, session_fileno):
        poller = None
        self.transport.accept()
        while not session.exit_status_ready():
            with suppress(Exception):
                if type(self.poller) is not list:
                    if sys.platform != "linux":
                        poller = self.poller.kqueue()  # type: ignore
                    else:
                        poller = self.poller.poll()
                # accept subsequent x11 connections if any
                if len(self.transport.server_accepts) > 0:
                    self.transport.accept()
                if not poller:  # this should not happen, as we don't have a timeout.
                    break
                for fd, event in poller:
                    if fd == session_fileno:
                        self.flush_out(session)
                    # data either on local/remote x11 socket
                    if fd in list(self.channels.keys()):
                        channel, counterpart = self.channels[fd]
                        try:
                            # forward data between local/remote x11 socket.
                            data = channel.recv(4096)
                            counterpart.sendall(data)
                        except OSError:
                            channel.close()
                            counterpart.close()
                            del self.channels[fd]

    def exec_command(
            self, command, bufsize=-1, retries=3, x11=False
    ) -> (
            tuple[paramiko.ChannelFile, paramiko.ChannelFile, paramiko.ChannelFile]
            | tuple[bool, bool, bool]
    ):
        """Execute a command on the SSH server.

        A new ``.Channel`` is open and the requested command is executed.
        The command's input and output streams are returned as Python
        ``file``-like objects representing stdin, stdout, and stderr.

        :param command: the command to execute.
        :param bufsize: interpreted the same way as by the built-in ``file()`` function in Python.
        :param retries: number of attempts before giving up on transport errors.
        :param x11: whether to forward the local X11 display for the command.
        :return: the stdin, stdout, and stderr of the executing command
        """
        for retry in range(retries):
            Log.debug(
                f"Executing command {command}, retry #{retry + 1} out of {retries}"
            )
            try:
                chan: Channel = self.transport.open_session()

                if x11:
                    self._init_local_x11_display()
                    chan.request_x11(single_connection=False, handler=self.x11_handler)

                    if "timeout" in command:
                        timeout_command = command.split("timeout ")[1].split(" ")[0]
                        if timeout_command == 0:
                            timeout_command = "infinity"
                        command = f"{command} ; sleep {timeout_command} 2>/dev/null"

                chan.exec_command(command)

                if x11:
                    chan_fileno = chan.fileno()
                    self.poller.register(chan_fileno, select.POLLIN)
                    self.x11_status_checker(chan, chan_fileno)

                stdin = chan.makefile("wb", bufsize)
                stdout = chan.makefile("rb", bufsize)
                stderr = chan.makefile_stderr("rb", bufsize)
                return stdin, stdout, stderr
            except _TRANSPORT_ERRORS as e:
                Log.warning(
                    f"A networking error occurred while executing command [{command}]: {str(e)}"
                )
                # A transport stuck in key negotiation (e.g. "Key-exchange timed out
                # waiting for key negotiation") still reports ``active=True`` but can
                # never complete the command; the only reliable recovery is to rebuild
                # the connection.
                if self._transport_stuck(e):
                    self.connected = False
                    try:
                        self.restore_connection(None)
                    except (
                            AutosubmitError,
                            AutosubmitCritical,
                            OSError,
                            paramiko.SSHException,
                    ) as reconnect_error:
                        Log.warning(
                            f"Failed to restore SSH connection after error: {reconnect_error}"
                        )
                    if self.transport and self.transport.active:
                        continue
                else:
                    Log.warning(
                        f"The SSH transport is still active, will not try to reconnect: {str(e)}"
                    )
                # TODO: We need to understand why we are increasing in increments of 60 seconds, then document it.
                # new_timeout = timeout + 60
                # Log.info(f"Increasing Paramiko channel timeout from {timeout} to {new_timeout}")
                # timeout = new_timeout
                # FIXME: We can call ``settimeout``, but the current behaviour is no timeout (``None``);
                #        if we enable that setting now, it could break existing workflows like DestinE's,
                #        so we will have to be careful (it would have been a lot easier if it had been done
                #        earlier...).
                #        https://github.com/BSC-ES/autosubmit/issues/2439
                # chan.settimeout(timeout)

        return False, False, False

    def send_command(self, command: str, ignore_log: bool = False, x11: bool = False) -> bool:
        """Sends a given command to an HPC platform.

        :param command: The command to send to the HPC.
        :param ignore_log: Whether logging is enabled or not for this function.
        :param x11: Whether X11 is enabled for the SSH session.
        :return: True if executed, False if failed
        """
        lang = locale.getlocale()[1] or locale.getdefaultlocale()[1] or "UTF-8"

        stderr_readlines = []
        stdout_chunks = []

        try:
            stdin, stdout, stderr = self.exec_command(command, x11=x11)

            if (False, False, False) == (stdin, stdout, stderr):
                self._record_transport_failure()
                raise AutosubmitError(f'Failed to send (with retries) SSH command {command}', 6005)

            channel = stdout.channel
            if not x11:
                stdin.close()
                channel.shutdown_write()
                stdout_chunks.append(stdout.channel.recv(len(stdout.channel.in_buffer)))

            # In X11, apparently we may get multiple errors related to X client and server communication,
            # not directly related to a job. So, we accumulate all the errors in the ``aux_stderr``, and
            # look for errors related to a platform like Slurm (at the moment ignores PBS/PS/etc.). When
            # we find platform errors, like those that contain a ``job_id`` in the log, then we will use
            # this to copy this output from err to out (do not ask me why...).
            aux_stderr = []
            x11_exit = False

            while (
                    not channel.closed
                    or channel.recv_ready()
                    or channel.recv_stderr_ready()
            ) and not x11_exit:
                # stop if the channel was closed prematurely, and there is no data in the buffers.
                got_chunk = False
                readq, _, _ = select.select([stdout.channel], [], [], 2)
                for c in readq:
                    if c.recv_ready():
                        stdout_chunks.append(stdout.channel.recv(len(c.in_buffer)))
                        got_chunk = True
                    if c.recv_stderr_ready():
                        # make sure to read stderr to prevent stall
                        stderr_readlines.append(
                            stderr.channel.recv_stderr(len(c.in_stderr_buffer))
                        )
                        got_chunk = True
                if x11:
                    if len(stderr_readlines) > 0:
                        aux_stderr.extend(stderr_readlines)
                        for stderr_line in stderr_readlines:
                            stderr_line = stderr_line.decode(lang)
                            # ``salloc`` is the command to allocate resources in Slurm, for PJM it is different.
                            if "salloc" in stderr_line:
                                job_id = re.findall(r"\d+", stderr_line)
                                if job_id:
                                    stdout_chunks.append(job_id[0].encode(lang))
                                    x11_exit = True
                    else:
                        # No stderr from the select() readq this iteration. Before declaring
                        # x11_exit, drain any data Paramiko may have buffered internally
                        # (select() can miss it due to timing). Only exit if the channel is
                        # truly done (exit_status_ready), otherwise loop again to give the
                        # remote command time to produce stderr output.
                        if channel.recv_stderr_ready():
                            aux_stderr.append(
                                stderr.channel.recv_stderr(
                                    len(channel.in_stderr_buffer) or 4096
                                )
                            )
                            x11_exit = True
                        elif channel.exit_status_ready():
                            x11_exit = True
                    if not x11_exit:
                        stderr_readlines = []
                    else:
                        stderr_readlines = aux_stderr
                must_close_channels = (
                        stdout.channel.exit_status_ready()
                        and not stderr.channel.recv_stderr_ready()
                        and not stdout.channel.recv_ready()
                )
                if not got_chunk and must_close_channels:
                    # indicate that we're not going to read from this channel anymore
                    stdout.channel.shutdown_read()
                    # close the channel
                    stdout.channel.close()
                    break
            # check if we have X11 errors
            if x11:
                if len(aux_stderr) > 0:
                    stderr_readlines = aux_stderr
            else:
                # close all the pseudo files
                stdout.close()
                stderr.close()

            self._ssh_output = "".join(
                [s.decode(lang) for s in stdout_chunks if s.decode(lang) != ""]
            )
            self._ssh_output_err = "".join(
                [s.decode(lang) for s in stderr_readlines if s.decode(lang) != ""]
            )
            Log.debug(f"send_command() output: {self._ssh_output}")
            Log.debug(f"send_command() error output: {self._ssh_output_err}")
            self._check_for_unrecoverable_errors()

            if not ignore_log and self._ssh_output_err:
                Log.printlog(
                    f"Command {command} in {self.host} warning: {self._ssh_output_err}",
                    6006,
                )
            self._reset_transport_failures()
            return True
        except AttributeError as e:
            raise AutosubmitError(f"Session not active: {str(e)}", 6005)
        except (paramiko.SSHException, EOFError, ConnectionError, TimeoutError) as e:
            self._record_transport_failure()
            raise AutosubmitError(f"SSH transport error: {str(e)}", 6005)
        except OSError as e:
            # A plain ``OSError`` here is raised by the socket while reading the command output
            self._record_transport_failure()
            raise AutosubmitError(f"I/O issues: {str(e)}", 6016)

    def get_multi_submit_cmd(self, job_scripts: dict[str, 'JobPackageBase']) -> str:
        """Gets command to submit all the current active jobs on HPC

        :param job_scripts: dict of job names and their info (export, x11_options)
        :return: command to submit all the current active jobs on HPC
        """
        if not self._uses_local_api:
            cmd_list = [f"cd {self.remote_log_dir}"]
        else:
            # This is actually covered by "local" marked tests
            cmd_list = []

        for job_name, package in job_scripts.items():
            abs_path = str(self.remote_log_dir / job_name.strip(""))
            export = package.export.strip("") + " ; " if package.export else ""
            timeout = package.timeout if package.timeout else 0
            x11_options = package.x11_options.strip("")
            command_str = self.get_call(
                abs_path, timeout, export, x11_options=x11_options, sub_queue=package.ec_queue,
                fail_count=package.fail_count,
                executable=(package.executable if not self.has_scheduler and not self._uses_local_api else None),
                redirect_out_err=bool(not self.has_scheduler and not self._uses_local_api and not x11_options)
            )
            cmd_list.append(
                f"{command_str}")

        return " ;".join(cmd_list)

    def get_mkdir_cmd(self) -> str:
        """Gets command to create directories on HPC

        :return: command to create directories on HPC
        """
        raise NotImplementedError  # pragma: no cover

    def parse_queue_reason(self, output, job_id):
        raise NotImplementedError  # pragma: no cover

    def get_ssh_output(self) -> str:
        """Gets output from last command executed.

        :return: output from last command
        """
        return self._ssh_output

    def _construct_final_call(
            self, script_name: str, pre: str, post: str, x11_options: str
    ) -> str:
        """Gets the command to submit a job, for the current platform, with the given parameters.
         This needs to be adapted to each scheduler, the default assumes that is being launched directly.

        :param script_name: name of the script to submit
        :param pre: command part to be placed before the script name, e.g. timeout, export, executable
        :param post: command part to be placed after the script name, e.g. redirection of stdout and stderr
        :param x11_options: x11 options to run the script, if any
        :return: command to submit a job
        """
        return (
            f"{pre} {x11_options} {script_name} {post}"
            if x11_options
            else f"nohup {pre} {script_name} {post} & echo $!"
        )

    def get_call(
            self,
            script_name,
            timeout: float,
            export: str,
            executable: str,
            x11_options: str,
            fail_count: int,
            sub_queue: str,
            redirect_out_err: bool = False,
    ) -> str:
        """Gets execution command for the given job.

        It builds the command to execute the script on the remote platform.

        :param script_name: script to run
        :param timeout: timeout for the execution
        :param export: export command to set environment variables
        :param executable: executable to run the script
        :param x11_options: x11 options to run the script
        :param fail_count: number of times the job has failed, used to name the output and error files
        :param sub_queue: alternative queue to run the job, used for some platforms like ECaccess
        :param redirect_out_err: whether to redirect stdout and stderr to files
        :return: command to execute script
        """
        # Some platforms (right now only ECaccess) has a dual queue system, one to run the job and another to submit the job.
        self._set_submit_cmd(sub_queue)
        pre = f"timeout {str(timeout)} " if float(timeout) > 0 else ""
        pre += f"{export} " if export else ""
        pre += f"{executable} " if executable and not self.has_scheduler else ""
        post = (
            f"> {script_name.replace('.cmd', f'.cmd.out.{fail_count}')} 2> {script_name.replace('.cmd', f'.cmd.err.{fail_count}')}"
            if redirect_out_err
            else ""
        )
        submit_cmd = self._construct_final_call(
            script_name, pre.strip(), post.strip(), x11_options
        ).strip(" ;,")
        stat_name = script_name.replace(".cmd", "")
        stat_cmd = f"echo $(date +%s) > {stat_name}_STAT_{fail_count}"
        return f"{stat_cmd} ; {submit_cmd}"

    @staticmethod
    def get_pscall(job_id: int) -> str:
        """Gets command to check if a job is running given a process identifier

        :param job_id: process identifier
        :return: command to check job status script
        """
        # Now it checks if it is a zombie process too
        return (
            f"ps -o stat= -p {job_id} 2>/dev/null | grep -qv '^Z' && echo 0 || echo 1"
        )

    def get_submitted_job_id(self, output: str, x11: bool = False) -> list[str] | list[int]:
        """Parses the output of the submit command to get the job ID.

        :param output: output of the submit command.
        :param x11: whether the job is an x11 job, which has a different output format.
        :return: job ID of the submitted job.
        """
        raise NotImplementedError  # pragma: no cover

    def get_header(self, job: "Job", parameters: dict) -> str:
        """Gets the header to be used by the job.

        :param job: The job.
        :param parameters: Parameters dictionary.
        :return: Job header.
        """
        if not job.packed or str(job.wrapper_type).lower() != "vertical":
            out_filename = f"{job.name}.cmd.out.{job.fail_count}"
            err_filename = f"{job.name}.cmd.err.{job.fail_count}"
        else:
            out_filename = f"{job.name}.cmd.out"
            err_filename = f"{job.name}.cmd.err"

        if len(job.het) > 0:
            header = self.header.calculate_het_header(job, parameters)
        elif str(job.processors) == "1":
            header = self.header.SERIAL
        else:
            header = self.header.PARALLEL

        header = header.replace("%OUT_LOG_DIRECTIVE%", out_filename)
        header = header.replace("%ERR_LOG_DIRECTIVE%", err_filename)
        if job.het.get("HETSIZE", 0) <= 1:
            if hasattr(self.header, "get_queue_directive"):
                header = header.replace(
                    "%QUEUE_DIRECTIVE%",
                    self.header.get_queue_directive(job, parameters),
                )
            if hasattr(self.header, "get_processors_directive"):
                header = header.replace(
                    "%NUMPROC_DIRECTIVE%",
                    self.header.get_processors_directive(job, parameters),
                )
            if hasattr(self.header, "get_partition_directive"):
                header = header.replace(
                    "%PARTITION_DIRECTIVE%",
                    self.header.get_partition_directive(job, parameters),
                )
            if hasattr(self.header, "get_tasks_per_node"):
                header = header.replace(
                    "%TASKS_PER_NODE_DIRECTIVE%",
                    self.header.get_tasks_per_node(job, parameters),
                )
            if hasattr(self.header, "get_threads_per_task"):
                header = header.replace(
                    "%THREADS_PER_TASK_DIRECTIVE%",
                    self.header.get_threads_per_task(job, parameters),
                )
            if job.x11:
                header = header.replace("%X11%", "SBATCH --x11=batch")
            else:
                header = header.replace("%X11%", "")
            if hasattr(self.header, "get_custom_directives"):
                header = header.replace(
                    "%CUSTOM_DIRECTIVES%",
                    self.header.get_custom_directives(job, parameters),
                )
            if hasattr(self.header, "get_exclusive_directive"):
                header = header.replace(
                    "%EXCLUSIVE_DIRECTIVE%",
                    self.header.get_exclusive_directive(job, parameters),
                )
            if hasattr(self.header, "get_account_directive"):
                header = header.replace(
                    "%ACCOUNT_DIRECTIVE%",
                    self.header.get_account_directive(job, parameters),
                )
            if hasattr(self.header, "get_shape_directive"):
                header = header.replace(
                    "%SHAPE_DIRECTIVE%",
                    self.header.get_shape_directive(job, parameters),
                )
            if hasattr(self.header, "get_nodes_directive"):
                header = header.replace(
                    "%NODES_DIRECTIVE%",
                    self.header.get_nodes_directive(job, parameters),
                )
            if hasattr(self.header, "get_reservation_directive"):
                header = header.replace(
                    "%RESERVATION_DIRECTIVE%",
                    self.header.get_reservation_directive(job, parameters),
                )
            if hasattr(self.header, "get_memory_directive"):
                header = header.replace(
                    "%MEMORY_DIRECTIVE%",
                    self.header.get_memory_directive(job, parameters),
                )
            if hasattr(self.header, "get_memory_per_task_directive"):
                header = header.replace(
                    "%MEMORY_PER_TASK_DIRECTIVE%",
                    self.header.get_memory_per_task_directive(job, parameters),
                )
            if hasattr(self.header, "get_hyperthreading_directive"):
                header = header.replace(
                    "%HYPERTHREADING_DIRECTIVE%",
                    self.header.get_hyperthreading_directive(job, parameters),
                )
        return header

    # noinspection PyProtectedMember
    def close_connection(self):
        # Ensure to delete all references to the ssh connection, so that it frees all the file descriptors
        with suppress(Exception):
            if self._ftpChannel:
                self._ftpChannel.close()
        with suppress(Exception):
            if self._ssh._agent:  # May not be in all runs
                self._ssh._agent.close()
        with suppress(Exception):
            if self._ssh._transport:
                self._ssh._transport.close()
                self._ssh._transport.stop_thread()
        with suppress(Exception):
            if self._ssh:
                self._ssh.close()
        with suppress(Exception):
            if self.transport:
                self.transport.close()
                self.transport.stop_thread()

    def check_remote_permissions(self) -> bool:
        """Check remote permissions on a platform.

        This is needed for Paramiko and PS and other platforms.

        It uses the platform scratch project directory to create a subdirectory, and then
        removes it. It does it that way to verify that the user running Autosubmit has the
        minimum permissions required to run Autosubmit.

        It does not check Slurm, queues, modules, software, etc., only the file system
        permissions required.

        :return: ``True`` on success, ``False`` otherwise.
        """
        try:
            path = str(Path(self.scratch) / self.project_dir / self.user / "permission_checker_azxbyc")
            try:
                self._ftpChannel.mkdir(path)
                self._ftpChannel.rmdir(path)
            except OSError as e:
                Log.warning(f"Failed checking remote permissions (1): {str(e)}")
                # TODO: Writing the test, it become confusing as to why we are removing,
                #       then trying again -- if it failed on the first try, we cannot really
                #       assume mkdir or rmdir failed, but yes that there is an I/O problem,
                #       then maybe try again ``mkdir -p path``; or if we cannot do it because
                #       it's SFTP, then maybe break down the operations and capture which one
                #       failed.... or try something else? Quite hard to test this, we will not
                #       cover everything unless we mock (which could hide that this needs to
                #       be reviewed...).
                self._ftpChannel.rmdir(path)
                self._ftpChannel.mkdir(path)
                self._ftpChannel.rmdir(path)
            return True
        except Exception as e:
            Log.warning(f"Failed checking remote permissions (2): {str(e)}")
        return False

    def check_remote_log_dir(self):
        """Creates log dir on remote host."""
        try:
            if self.send_command(self.get_mkdir_cmd()):
                Log.debug(f"{self.remote_log_dir} has been created on {self.host} .")
            else:
                Log.debug(
                    f"Could not create the DIR {self.remote_log_dir} to HPC {self.host}"
                )
        except BaseException as e:
            raise AutosubmitError(
                f"Couldn't send the file {self.remote_log_dir} to HPC {self.host}",
                6004,
                str(e),
            )

    def check_absolute_file_exists(self, src) -> bool:
        with suppress(Exception):
            return self._ftpChannel.stat(src)
        return False

    def read_file(self, src: str, max_size: int | None = None) -> bytes | None:
        """Read file content as bytes. If max_size is set, only the first max_size bytes are read.

        :param src: file path
        :param max_size: maximum size to read
        """
        try:
            with self._ftpChannel.file(str(src), "r") as file:
                return file.read(size=max_size)
        except Exception as e:
            Log.debug(f"Error reading file {src}: {str(e)}")
            return None

    def compress_file(self, file_path):
        Log.debug(
            f"Compressing file {file_path} using {self.remote_logs_compress_type}"
        )
        try:
            if self.remote_logs_compress_type == "xz":
                output = file_path + ".xz"
                compression_level = self.compression_level
                self.send_command(
                    f"xz -{compression_level} -e -c {file_path} > {output}",
                    ignore_log=True,
                )
            else:
                output = file_path + ".gz"
                compression_level = self.compression_level
                self.send_command(
                    f"gzip -{compression_level} -c {file_path} > {output}",
                    ignore_log=True,
                )

            # Validate and remove the input file if compression succeeded
            if self.check_absolute_file_exists(output):
                self.delete_file(file_path)

                Log.debug(f"File {file_path} compressed successfully to {output}")
                return output
            else:
                Log.error(f"Compression failed for file {file_path}")
        except Exception as exc:
            Log.error(f"Error compressing file {file_path}: {exc}")

        return None

    def _init_local_x11_display(self) -> None:
        """Initialize the X11 display on this platform."""
        display = os.getenv("DISPLAY", "localhost:0")
        try:
            self.local_x11_display = xlib_connect.get_display(display)
        except Exception as e:
            Log.warning(f"X11 display not found: {e}")
            self.local_x11_display = None

    def update_cmds(self):
        """Updates commands for this platform. """
        # pragma: no cover

    def _check_and_cancel_duplicated_job_names(self, scripts_to_submit: dict[str, 'JobPackageBase']) -> None:
        """Check for duplicated job names in the submitted packages.

        :param scripts_to_submit: Package script names and their info.
        """
        all_jobs_submitted = [name.split(".cmd")[0] for name in scripts_to_submit]
        cmd = self._get_job_names_cmd(all_jobs_submitted)
        self.send_command(cmd)
        # Gather all jobs that were recently submitted
        parsed_job_names = self._parse_job_names(self.get_ssh_output())
        if parsed_job_names:
            duplicated_job_ids = []
            for job_name, job_ids in parsed_job_names.items():
                if len(job_ids) > 1:
                    Log.warning(
                        f"Duplicated job name found: {job_name} with job ids {job_ids}. Cancelling the oldest."
                    )
                    duplicated_job_ids.append(job_ids[0])
            if duplicated_job_ids:
                self.cancel_jobs(duplicated_job_ids)

    @staticmethod
    def _parse_job_names(output: str) -> dict[str, list[str]]:
        """Parse grouped job-name output into a dictionary.

        The expected output is one or more lines in the form:
        ``JobName:id,id2,id3``

        :param output: Command output to parse.
        :return: Mapping of job name to sorted job IDs.
        """
        parsed_job_names: dict[str, list[str]] = {}

        for line in output.splitlines():
            if not line.strip():
                continue

            job_name, ids = line.split(":", 1)
            if not ids:
                parsed_job_names[job_name.strip()] = []
            elif "," in ids:
                parsed_job_names[job_name.strip()] = sorted(ids.split(","), key=int)
            else:
                parsed_job_names[job_name.strip()] = [ids]

        return parsed_job_names

    def check_file_exists(
            self,
            src: str,
            wrapper_failed: bool = False,
            sleeptime: int = 5,
            max_retries: int = 3,
            warn_missing: bool = True,
    ):
        """Checks if a file exists on the FTP server.

        :param src: The name of the file to check.
        :param wrapper_failed: Whether the wrapper has failed. Defaults to False.
        :param sleeptime: Time to sleep between retries in seconds. Defaults to 5.
        :param max_retries: Maximum number of retries. Defaults to 3.
        :param warn_missing: Whether to log a warning when the file is missing.
        :return: True if the file exists, False otherwise
        """

        file_exist = False
        retries = 0

        while not file_exist and retries < max_retries:
            try:
                # This return IOError if path does not exist
                self._ftpChannel.stat(str(self.files_path / src))
                file_exist = True
            except OSError:  # File does not exist, retry in sleeptime
                if not wrapper_failed:
                    sleep(sleeptime)
                    retries = retries + 1
                else:
                    sleep(2)
                    retries = retries + 1
            except SFTPError as e:  # Unrecoverable error
                if "garbage" in str(e).lower() and not wrapper_failed:
                    sleep(sleeptime)
                    sleeptime = sleeptime + 5
                    retries = retries + 1
                else:
                    raise
        if not file_exist and warn_missing:
            Log.warning(f"File {src} couldn't be found")
        return file_exist

    def _get_job_names_cmd(self, job_names: list) -> str:
        """Return a command that groups job IDs by job name.

        The command returns one line per job name using the format
        ``JobName:id,id2,id3``.
        """
        raise NotImplementedError  # pragma: no cover

    def cancel_jobs(self, job_ids: list[str]) -> None:
        """Cancel jobs with given job ids.

        :param job_ids: List of job ids to cancel
        """
        raise NotImplementedError  # pragma: no cover

    def process_ready_jobs(
            self, scripts_to_submit: dict[str, 'JobPackageBase']
    ) -> None:
        """Retrieve multiple jobs identifiers.

        :param scripts_to_submit: Dictionary with (id => Job package) pairs to be processed.
        """
        jobs_id: list[str] | list[int] = self.submit_multiple_jobs(scripts_to_submit)
        for jobid_index, package in enumerate(scripts_to_submit.values()):
            current_package_id = int(jobs_id[jobid_index])
            package.process_jobs_to_submit(current_package_id)
        self._check_and_cancel_duplicated_job_names(scripts_to_submit)

    def _set_submit_cmd(self, ec_queue):
        ...

    def _check_for_unrecoverable_errors(self):
        """Check for unrecoverable errors in the command output"""
        raise NotImplementedError


class ParamikoPlatformException(Exception):
    """Exception raised from HPC queues."""

    def __init__(self, msg):
        self.message = msg
