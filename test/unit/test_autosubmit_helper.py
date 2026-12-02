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

"""Test file for ``autosubmit_helper.py``."""

from collections.abc import Callable
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

import autosubmit.helpers.autosubmit_helper as helper
from autosubmit.log.log import AutosubmitCritical

_EXPID = "t000"

FROZEN_NOW = datetime.fromisoformat("2020-01-01 03:59:00")
"""Without timezone on purpose, since `handle_start_time` only accepts this format."""


@pytest.fixture
def frozen_clock(mocker):
    """Freeze the clock to a specific time. Only advance the clock when the test calls ``sleep``."""
    clock = {"now": FROZEN_NOW}

    class FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock["now"]

    mocker.patch.object(helper, "datetime", SimpleNamespace(datetime=FrozenDatetime))

    def advance(seconds):
        clock["now"] += timedelta(seconds=seconds)

    sleep = mocker.patch.object(helper, "sleep", side_effect=advance)
    return SimpleNamespace(sleep=sleep, clock=clock)


def test_handle_start_time_without_value(frozen_clock, mocker):
    """If no start time is provided, the function should return immediately."""
    critical = mocker.patch.object(helper.Log, "critical")

    helper.handle_start_time(None)
    helper.handle_start_time("")

    frozen_clock.sleep.assert_not_called()
    critical.assert_not_called()


@pytest.mark.parametrize(
    "start_time",
    [
        "04-00-00",
        "2020:01:01 04:00:00",
        "invalid-date",
        2020,
    ],
    ids=[
        "wrong hours separator",
        "wrong date separator",
        "not a date",
        "not a string",
    ],
)
def test_handle_start_time_rejects_invalid_formats(frozen_clock, start_time):
    """If an invalid start time is provided, the function should raise an exception."""
    with pytest.raises(AutosubmitCritical) as error:
        helper.handle_start_time(start_time)

    assert error.value.code == 7011
    frozen_clock.sleep.assert_not_called()


def test_handle_start_time_only_warns_in_the_past(frozen_clock, mocker):
    """A time in the past is reported as skipped, not wait."""
    critical = mocker.patch.object(helper.Log, "critical")

    helper.handle_start_time("2020-01-01 03:58:00")

    frozen_clock.sleep.assert_not_called()
    critical.assert_called_once()


@pytest.mark.parametrize(
    "start_time",
    [
        "04:00:00",
        "2020-01-01 04:00:00",
    ],
    ids=[
        "time only",
        "full date and time",
    ],
)
def test_handle_start_time_waits_until_target(frozen_clock, mocker, start_time):
    """A time in the future is waited for, with a sleep every second."""
    critical = mocker.patch.object(helper.Log, "critical")

    helper.handle_start_time(start_time)

    frozen_clock.sleep.assert_called()
    assert frozen_clock.clock["now"] == datetime.fromisoformat("2020-01-01 04:00:00")
    critical.assert_not_called()


def test_handle_start_time_now(frozen_clock, mocker):
    """A time equal to now is not waited for."""
    critical = mocker.patch.object(helper.Log, "critical")

    helper.handle_start_time("2020-01-01 03:59:00")

    frozen_clock.sleep.assert_not_called()
    critical.assert_not_called()
    assert frozen_clock.clock["now"] == FROZEN_NOW


@pytest.mark.parametrize(
    'ids,return_list_value,result',
    [
        (None, [''], []),
        ('', [''], AutosubmitCritical),
        (_EXPID, ['a001'], AutosubmitCritical),
        (_EXPID, [_EXPID], [_EXPID]),
        (f'{_EXPID} a001', [_EXPID, 'a001'], [_EXPID, 'a001']),
        (f'{_EXPID} a001', [_EXPID, 'a001', 'a002'], [_EXPID, 'a001']),
    ], ids=[
        'None',
        'expected AScritical members',
        'expected AScritical run_members',
        'one ids',
        'multiple sent ids',
        'multiple return ids'
    ]
)
def test_get_allowed_members(
        ids,
        return_list_value,
        result: str | Exception,
        autosubmit_config: Callable,
        mocker
) -> None:
    """Test the function get_allowed_members inside autosubmit_helper."""
    mocker.patch(
        'autosubmit.helpers.autosubmit_helper.AutosubmitConfig.get_member_list',
        return_value=return_list_value
    )

    as_config = autosubmit_config(_EXPID, experiment_data={})

    if type(result) is str or type(result) is list:
        assert helper.get_allowed_members(ids, as_config) == result
    else:
        with pytest.raises(result):
            helper.get_allowed_members(ids, as_config)


@pytest.mark.parametrize(
    'time,header_skip,experiment_exists',
    [
        (_EXPID, False, False),
        ('04-00-00', False, False),
        ('04-00-00', False, True),
        ('04:00:00', True, False),
        ('04:00:00', True, True),
    ],
    ids=[
        'expid instead of time',
        'wrong format hours',
        'right format hours',
        'fulldate wrong format',
        'fulldate wrong format false'
    ]
)
def test_handle_start_after(mocker, autosubmit_config: Callable, time: str,
                             header_skip: bool, experiment_exists: bool):
    """Test the function handle_start_after inside autosubmit_helper"""
    autosubmit_helper = mocker.patch('autosubmit.helpers.autosubmit_helper.check_experiment_exists')
    mock_experiment_history = mocker.patch('autosubmit.helpers.autosubmit_helper.ExperimentHistory')
    mocked_sleep = mocker.patch('autosubmit.helpers.autosubmit_helper.sleep')

    autosubmit_config(_EXPID, experiment_data={})
    experiment_history = mocker.Mock()
    experiment_history2 = mocker.Mock()

    attr: str
    for attr in ['finish', 'total', 'completed', 'suspended', 'queuing', 'running', 'failed']:
        setattr(experiment_history, attr, 0)
        setattr(experiment_history2, attr, 1)

    experiment_history.total = 1
    experiment_history.__bool__ = lambda _: True

    experiment_history2.total = 2
    experiment_history2.__bool__ = lambda _: True

    mocked_exp_history = mocker.Mock()
    mocked_exp_history.manager.get_experiment_run_dc_with_max_id_or_none.side_effect = [experiment_history,
                                                                                       experiment_history2, None]
    mocked_exp_history.is_header_ready.return_value = header_skip
    mock_experiment_history.return_value = mocked_exp_history

    autosubmit_helper.return_value = experiment_exists
    mocked_sleep.return_value = 0

    result = helper.handle_start_after(time, _EXPID)

    if not experiment_exists:
        assert result == time
        mocked_sleep.assert_not_called()
    elif not header_skip:
        assert result is None
        mocked_sleep.assert_not_called()
    else:
        assert result is None
        assert mocked_exp_history.manager.get_experiment_run_dc_with_max_id_or_none.called
        mocked_sleep.assert_called()
