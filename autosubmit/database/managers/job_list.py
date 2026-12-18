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

"""SQLAlchemy manager for the per-experiment ``job_list`` database."""
import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from sqlalchemy import and_, bindparam, exists, func, or_, select, update
from sqlalchemy.engine import Connection
from sqlalchemy.exc import IntegrityError

from autosubmit.config.basicconfig import BasicConfig
from autosubmit.database.managers.base import DbManager
from autosubmit.database.models.tables import (
    ExperimentStructureTable,
    JobsTable,
    PreviewWrapperInfoTable,
    PreviewWrapperJobsTable,
    SectionsStructureTable,
    Table,
    WrapperInfoTable,
    WrapperJobsTable,
)
from autosubmit.database.schema_version import JOB_LIST_SCHEMA_VERSION
from autosubmit.database.utils import batch_size_for, chunked
from autosubmit.job.job_common import DEFAULT_START_CONDITION, Status, is_edge_satisfied
from autosubmit.log.log import Log

_LOG_EXCLUDE_KEYS = {
    'updated_log', 'updated_stats'
}

if TYPE_CHECKING:
    from autosubmit.job.job import Job


class JobsDbManager(DbManager):
    """A database manager for the job_list that extends DbManager using SQLAlchemy.

    It supports the SQLite and PostgreSQL backends used by Autosubmit.
    """

    SCHEMA_VERSION = JOB_LIST_SCHEMA_VERSION
    """Schema version of the job_list database, recorded in ``schema_version``."""

    SCHEMA_VERSION_TABLE_NAME = "job_list_schema_version"
    """Tracking table name, separate because the job_list schema is shared
    with the history tables on PostgreSQL.
    """

    def __init__(self, schema: str | None = None) -> None:
        if BasicConfig.DATABASE_BACKEND == 'sqlite':
            persistence_full_path = Path(BasicConfig.LOCAL_ROOT_DIR, schema, "db", "job_list.db")
        else:
            persistence_full_path = None
        super().__init__(persistence_full_path, schema)
        self._ACTIVE_STATUSES = ['READY', 'SUBMITTED', 'QUEUING', 'HELD', 'RUNNING']
        self._FINAL_STATUSES = ['COMPLETED', 'FAILED']

    def save_jobs(self, job_list: list["Job"], reset_log_counters: bool = False) -> None:
        """Save the job list to the database.

        Log columns are excluded from the upsert to preserve data written by
        :meth:`save_job_log`.

        :param job_list: List of Job objects to save to the database.
        :param reset_log_counters: Whether to reset log counters.
        :raises: May raise database-related exceptions during upsert operations.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        persistent_data = [job.__getstate__() for job in job_list]

        preserve_data: list = []
        for d in persistent_data:
            if reset_log_counters:
                for k in _LOG_EXCLUDE_KEYS:
                    d[k] = 0
                d['log_recovery_call_count'] = 0
            preserve_data.append(d)
        if preserve_data:
            self.upsert_many(table.name, preserve_data, ['name'], exclude_cols=list(_LOG_EXCLUDE_KEYS) if not reset_log_counters else None)

    def save_job_log(self, job: "Job") -> None:
        """Save only the log information of a single job to the database.

        only update log-related fields (name, log, updated_log, updated_stats, local_logs_out, local_logs_err, remote_logs_out, remote_logs_err).

        :param job: Job object whose log information is to be saved.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        job_data: dict = job.__getstate__()
        where: dict = {'name': job.name}
        log_keys = {'name', 'log', 'updated_log', 'updated_stats', 'local_logs_out', 'local_logs_err', 'remote_logs_out', 'remote_logs_err'}
        job_data = {k: v for k, v in job_data.items() if k in log_keys}

        self.update_where(table.name, job_data, where)

    def load_jobs(
            self,
            full_load: bool = False,
            load_failed_jobs: bool = False,
            members: list[Any] | None = None
    ) -> list[dict[str, Any]]:
        """Return a list of jobs loaded from the database.

        Load jobs according to the requested mode.

        :param full_load: If True, load all jobs.
        :param load_failed_jobs: If True, include failed jobs when loading active jobs.
        :param members: Optional list of member identifiers to filter jobs.
        :return: A list of job dictionaries.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        if full_load:
            job_list = self.select_all_jobs()
        else:
            job_list = self.select_active_jobs(include_failed=load_failed_jobs, members=members)
            job_list.extend(self.select_children_jobs(job_list, members=members))
            job_list = set(job_list)  # remove duplicates

        return [dict(job) for job in job_list]

    def load_job_by_name(self, job_name: str) -> dict[str, Any] | None:
        """
        Load a job by its name from the database.
        :param job_name: Name of the job to load.
        :return: Dictionary containing the job information, or ``None`` if not found.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        job = self.select_job_by_name(job_name)
        return dict(job) if job else None

    def load_job_by_name_case_insensitive(self, job_name: str) -> dict[str, Any] | None:
        """Load a job by name, matching case-insensitively.

        This is the fallback used when an exact name lookup fails, for example when the
        ``updated_list`` file writes a name with a different case.

        :param job_name: Name of the job to load.
        :return: Dictionary containing the job information, or ``None`` if not found.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        with self._get_engine(table.name).connect() as conn:
            row = conn.execute(
                select(table).where(func.lower(table.c.name) == job_name.lower()).limit(1)
            ).fetchone()
        if row is None:
            return None
        return dict(zip(table.c.keys(), row))

    def get_job_list_size(self) -> tuple[int, int, int]:
        """Return the total, completed and failed job counts."""
        table: Table = self.table_registry.get(JobsTable.name)

        self.create_table(table.name)
        job_list_size = self.count(table.name)
        complete_job_list_size = self.count_where(table.name, {'status': "COMPLETED"})
        failed_job_list_size = self.count_where(table.name, {'status': "FAILED"})
        return job_list_size, complete_job_list_size, failed_job_list_size

    def select_job_names_by_sections(
            self,
            sections: list[str],
            exclude_names: set[str] | None = None,
            exclude_completed: bool = False,
            status_filter: str | None = None,
    ) -> set[str]:
        """Return job names from DB filtered by section, status and exclusion.

        The sections are deduplicated and queried in chunks so the bound
        parameters stay below the dialect limit. ``exclude_names`` is
        subtracted in Python.

        :param sections: List of section names to filter by.
        :param exclude_names: Optional set of job names to exclude.
        :param exclude_completed: Whether to exclude COMPLETED jobs.
        :param status_filter: Optional status to filter by.
        :return: Set of job names matching the criteria.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        unique_sections = list(dict.fromkeys(sections))
        if not unique_sections:
            return set()
        reserved = int(exclude_completed) + int(status_filter is not None)
        engine = self._get_engine(table.name)
        names: set[str] = set()
        with engine.connect() as conn:
            batch_size = max(1, batch_size_for(1, conn.dialect.name) - reserved)
            for chunk in chunked(unique_sections, batch_size):
                conditions = [table.c.section.in_(chunk)]
                if exclude_completed:
                    conditions.append(table.c.status != 'COMPLETED')
                if status_filter is not None:
                    conditions.append(table.c.status == status_filter)
                rows = conn.execute(
                    select(table.c.name)
                    .select_from(table)
                    .where(and_(*conditions))
                )
                names.update(row[0] for row in rows.fetchall())
        if exclude_names:
            names -= exclude_names
        return names

    def count_non_completed_parents_not_in_memory(
            self, remaining_names: set[str], loaded_names: set[str]) -> int:
        """Count non-completed parents of remaining jobs that are not in memory.

        :param remaining_names: Set of remaining job names.
        :param loaded_names: Set of job names already in memory.
        :return: Count of non-completed parents not in memory.
        """
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(jobs_table.name)
        self.create_table(structure_table.name)
        if not remaining_names:
            return 0
        count = 0
        with self._get_engine(jobs_table.name).connect() as conn:
            # Reserve one parameter for the status literal in the WHERE clause.
            batch_size = max(1, batch_size_for(1, conn.dialect.name) - 1)
            for chunk in chunked(list(remaining_names), batch_size):
                rows = conn.execute(
                    select(structure_table.c.e_from)
                    .select_from(
                        structure_table.join(
                            jobs_table,
                            structure_table.c.e_from == jobs_table.c.name
                        )
                    )
                    .where(
                        and_(
                            structure_table.c.e_to.in_(chunk),
                            jobs_table.c.status != 'COMPLETED'
                        )
                    )
                )
                count += sum(1 for row in rows if row[0] not in loaded_names)
        return count

    def remaining_blocked_by_package(
            self, remaining_names: set[str], package_names: set[str]) -> bool:
        """Check if remaining jobs are blocked by having unsatisfied parents.

        Returns True only when all non-COMPLETED parents of remaining jobs
        are within the package or the remaining chain itself.

        :param remaining_names: Set of remaining job names.
        :param package_names: Set of job names in the current package.
        :return: True if remaining jobs are blocked by package dependencies.
        """
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(jobs_table.name)
        self.create_table(structure_table.name)
        allowed_names = package_names | remaining_names
        if not remaining_names:
            return True
        with self._get_engine(jobs_table.name).connect() as conn:
            # Reserve one parameter for the status literal in the WHERE clause.
            batch_size = max(1, batch_size_for(1, conn.dialect.name) - 1)
            for chunk in chunked(list(remaining_names), batch_size):
                rows = conn.execute(
                    select(structure_table.c.e_from)
                    .select_from(
                        structure_table.join(
                            jobs_table,
                            structure_table.c.e_from == jobs_table.c.name
                        )
                    )
                    .where(
                        and_(
                            structure_table.c.e_to.in_(chunk),
                            jobs_table.c.status != 'COMPLETED'
                        )
                    )
                )
                if any(row[0] not in allowed_names for row in rows):
                    return False
        return True

    def select_all_jobs(self) -> list[dict[str, Any]]:
        """
        Return the whole job list from the database (without edges).
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        job_list = self.select_all_with_columns(table.name)
        return [dict(job) for job in job_list]

    def select_jobs_by_section(self, section: str) -> list[dict[str, Any]]:
        """
        Return the jobs from the database that belong to a specific section.
        """
        table: Table = self.table_registry.get(JobsTable.name)

        self.create_table(table.name)
        job_list = self.select_where_with_columns(table, {'section': section})
        return [dict(job) for job in job_list]

    def select_loadable_inner_jobs(
            self,
            sections: list[str],
            already_loaded_names: set[str],
    ) -> list[tuple[tuple[str, Any], ...]]:
        """Return non-completed jobs in sections whose cross-section parents are all COMPLETED.

        The sections are deduplicated and queried in chunks with a LEFT OUTER
        JOIN over the job edges so the bound parameters stay below the dialect
        limit. A job is blocked only when an edge to a parent in another
        section has ``is_satisfied`` false and the parent is not COMPLETED.
        ``already_loaded_names`` is filtered in Python.

        :param sections: List of section names to search.
        :param already_loaded_names: Set of job names already in memory.
        :return: List of hashable tuples for loadable jobs.
        """
        # TODO: refactor in smaller pieces
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        parent_alias = jobs_table.alias('p')
        self.create_table(jobs_table.name)
        self.create_table(structure_table.name)

        unique_sections = list(dict.fromkeys(sections))
        if not unique_sections:
            return []

        engine = self._get_engine(jobs_table.name)
        section_set = set(unique_sections)
        columns = jobs_table.c.keys()
        name_index = columns.index('name')
        job_columns = [jobs_table.c[column] for column in columns]
        candidates: dict[str, tuple[tuple[str, Any], ...]] = {}
        blocked_names: set[str] = set()
        with engine.begin() as conn:
            batch_size = max(1, batch_size_for(1, engine.dialect.name) - 1)
            for chunk in chunked(unique_sections, batch_size):
                rows = conn.execute(
                    select(
                        *job_columns,
                        structure_table.c.is_satisfied.label('parent_is_satisfied'),
                        parent_alias.c.section.label('parent_section'),
                        parent_alias.c.status.label('parent_status'),
                    )
                    .select_from(
                        jobs_table.outerjoin(
                            structure_table,
                            structure_table.c.e_to == jobs_table.c.name,
                        ).outerjoin(
                            parent_alias,
                            parent_alias.c.name == structure_table.c.e_from,
                        )
                    )
                    .where(and_(
                        jobs_table.c.section.in_(chunk),
                        jobs_table.c.status != 'COMPLETED',
                    ))
                ).fetchall()
                for row in rows:
                    job_values = row[:len(columns)]
                    name = job_values[name_index]
                    if name in already_loaded_names:
                        continue
                    if name not in candidates:
                        candidates[name] = tuple(zip(columns, job_values))
                    is_blocked = (
                        row.parent_is_satisfied is False
                        and row.parent_section is not None
                        and row.parent_section not in section_set
                        and row.parent_status is not None
                        and row.parent_status != 'COMPLETED'
                    )
                    if is_blocked:
                        blocked_names.add(name)
        return [
            candidate
            for name, candidate in candidates.items()
            if name not in blocked_names
        ]

    def select_active_jobs(
            self,
            include_failed: bool = False,
            members: list[Any] | None = None
    ) -> list[str | Any]:
        """Return active jobs, optionally filtered by members.

        Member filtering happens in Python so large member lists are not bound
        as SQL parameters. Jobs with a ``None`` member are kept when ``members``
        is given.

        :param include_failed: Whether to include FAILED jobs.
        :param members: Optional list of member identifiers to filter jobs.
        :return: List of active jobs as tuples of column-value pairs.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(table.name)
        self.create_table(structure_table.name)

        statuses = self._ACTIVE_STATUSES + (['FAILED'] if include_failed else [])

        condition = or_(
            table.c.status.in_(statuses),
            and_(
                table.c.status == 'WAITING',
                ~exists(
                    select(structure_table.c.e_to)
                    .where(and_(
                        structure_table.c.e_to == table.c.name,
                        structure_table.c.is_satisfied.is_(False)
                    ))
                )
            )
        )

        with self._get_engine(table.name).begin() as conn:
            rows = conn.execute(select(table).where(condition)).fetchall()
            columns = table.c.keys()
            if members is not None:
                allowed_members = set(members)
                member_index = columns.index('member')
                rows = [
                    row for row in rows
                    if row[member_index] is None or row[member_index] in allowed_members
                ]
            return [tuple(zip(columns, row)) for row in rows]

    def select_finished_jobs_needing_log_recovery(self) -> list[dict[str, Any]]:
        """Return COMPLETED/FAILED jobs whose updated_log <= fail_count."""
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        condition = and_(
            table.c.status.in_(self._FINAL_STATUSES),
            table.c.updated_log <= table.c.fail_count
        )
        return [dict(job) for job in self.select_where_with_columns(table, condition)]
    def select_children_jobs(
            self,
            job_list: list[str | Any],
            members: list[Any] | None = None
    ) -> list[str | Any]:
        """
        Select child jobs from the database, optionally filtered by members.

        The child-edge lookup chunks ``e_to`` with the dialect batch size, and
        member filtering happens in Python so large member lists are not bound
        as SQL parameters.

        :param job_list: List of jobs to find children for.
        :param members: Optional list of member identifiers to filter child jobs.
        :return: List of child jobs.
        """
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        experiment_structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)


        self.create_table(jobs_table.name)
        self.create_table(experiment_structure_table.name)
        children_names = set()
        job_list_tmp = [dict(job) for job in job_list]
        by_name = {job['name']: job for job in job_list_tmp}
        # TODO(performance): this issues one SELECT per in-memory job to collect its
        # children. Batch it with ``e_from IN (...)`` and chunk it with the dialect
        # batch size in a follow-up PR.
        for job in job_list_tmp:
            child_rows = [dict(child) for child in
                          self.select_where_with_columns(experiment_structure_table, {'e_from': job['name']})]
            for row in child_rows:
                children_names.add(row['e_to'])

        if children_names:
            with self._get_engine(experiment_structure_table.name).begin() as conn:
                all_edges: dict[str, list] = {}
                batch_size = batch_size_for(1, conn.dialect.name)
                for chunk in chunked(list(children_names), batch_size):
                    rows = conn.execute(
                        select(
                            experiment_structure_table.c.e_from,
                            experiment_structure_table.c.e_to,
                            experiment_structure_table.c.accepted_statuses,
                            experiment_structure_table.c.from_step,
                            jobs_table.c.status.label("parent_status"),
                            jobs_table.c.current_checkpoint_step.label("parent_checkpoint_step"),
                        ).select_from(
                            experiment_structure_table.join(
                                jobs_table,
                                experiment_structure_table.c.e_from == jobs_table.c.name
                            )
                        ).where(
                            experiment_structure_table.c.e_to.in_(chunk)
                        )
                    )
                    for row in rows:
                        all_edges.setdefault(row.e_to, []).append(row)

                keep = set()
                for child_name, edges in all_edges.items():
                    blocked = False
                    for e in edges:
                        parent_status = e.parent_status
                        parent_checkpoint_step = e.parent_checkpoint_step or 0
                        p_job = by_name.get(e.e_from)
                        if p_job is not None:
                            parent_status = p_job.get('status', parent_status)
                            in_memory_step = p_job.get('current_checkpoint_step')
                            if in_memory_step is not None:
                                parent_checkpoint_step = in_memory_step
                        if not is_edge_satisfied(
                            parent_status=parent_status,
                            accepted_statuses=e.accepted_statuses or DEFAULT_START_CONDITION,
                            from_step=e.from_step,
                            parent_checkpoint_step=parent_checkpoint_step,
                        ):
                            blocked = True
                            break
                    if not blocked:
                        keep.add(child_name)

                children_names = keep

        allowed_members = set(members) if members is not None else None
        for child_name in children_names:
            if child_name not in by_name:
                matches = self.select_where_with_columns(jobs_table, {'name': child_name})
                if allowed_members is not None:
                    matches = [
                        match for match in matches
                        if dict(match)['member'] is None or dict(match)['member'] in allowed_members
                    ]
                if matches:
                    child = matches[0]
                    job_list.append(child)

        return job_list

    def save_edges(self, graph: list[dict[str, Any]]) -> None:
        """Save the experiment structure into the database.

        ``is_satisfied`` is excluded from the update so the flag is only written by
        :meth:`update_outgoing_edges_satisfied` and :meth:`reset_outgoing_edges_satisfied`.
        New rows are inserted with the value from ``graph``.
        """
        table: Table = self.table_registry.get(ExperimentStructureTable.name)

        self.create_table(table.name)
        pkeys = ['e_from', 'e_to']
        self.upsert_many(table.name, graph, pkeys, exclude_cols=["is_satisfied"])

    def update_outgoing_edges_satisfied(self, job_name: str, job_status: str, checkpoint_step: int = 0) -> bool:
        """Recompute and store the satisfaction state of the outgoing edges of a job.

        The checkpoint step belongs to the parent job, the one that runs ``%AS_CHECKPOINT%``.
        Each outgoing edge is evaluated with its own ``from_step`` and the same parent step.
        An edge can go back to not satisfied when its parent leaves a final status.

        :param job_name: Name of the parent job.
        :param job_status: String representation of the parent job's status.
        :param checkpoint_step: Checkpoint step reached by the parent job.
        :return: True if at least one edge is satisfied.
        """
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(structure_table.name)
        parent_state = {job_name: (job_status, int(checkpoint_step or 0))}

        with self._get_engine(structure_table.name).begin() as conn:
            rows = conn.execute(
                select(
                    structure_table.c.e_from,
                    structure_table.c.e_to,
                    structure_table.c.accepted_statuses,
                    structure_table.c.from_step,
                    structure_table.c.is_satisfied,
                ).where(structure_table.c.e_from == job_name)
            ).fetchall()
            satisfied_parents = self._apply_edge_satisfaction_changes(
                conn, structure_table, rows, parent_state
            )
        return job_name in satisfied_parents

    def update_outgoing_edges_satisfied_batch(
            self,
            states: list[tuple[str, str, int]],
    ) -> None:
        """Recompute and store the satisfaction of the outgoing edges of many parents.

        Uses one ``SELECT`` per dialect-sized chunk (see :mod:`autosubmit.database.utils`) and
        one ``executemany`` for the edges whose flag changed, so reconciling thousands of
        parents does not open one transaction per parent.

        :param states: ``(job_name, job_status, checkpoint_step)`` per parent.
        """
        parent_state = {name: (status, int(step or 0)) for name, status, step in states}
        if not parent_state:
            return
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(structure_table.name)
        names = list(parent_state)

        with self._get_engine(structure_table.name).begin() as conn:
            for chunk in chunked(names, batch_size_for(1, conn.dialect.name)):
                rows = conn.execute(
                    select(
                        structure_table.c.e_from,
                        structure_table.c.e_to,
                        structure_table.c.accepted_statuses,
                        structure_table.c.from_step,
                        structure_table.c.is_satisfied,
                    ).where(structure_table.c.e_from.in_(chunk))
                ).fetchall()
                self._apply_edge_satisfaction_changes(conn, structure_table, rows, parent_state)

    @staticmethod
    def _apply_edge_satisfaction_changes(
            conn: Connection,
            structure_table: Table,
            rows: list,
            parent_state: dict[str, tuple[str, int]],
    ) -> set[str]:
        """Store the edges whose satisfaction differs from the computed one.

        :param conn: Open connection, reused for the bulk update.
        :param structure_table: Edge table.
        :param rows: Edge rows with ``e_from``, ``e_to``, ``accepted_statuses``, ``from_step`` and ``is_satisfied``.
        :param parent_state: ``job_name -> (job_status, checkpoint_step)`` for the parents in ``rows``.
        :return: Names of the parents with at least one satisfied edge.
        """
        changes = []
        satisfied_parents: set[str] = set()
        for row in rows:
            parent_status, checkpoint_step = parent_state[row.e_from]
            satisfied = is_edge_satisfied(
                parent_status=parent_status,
                accepted_statuses=row.accepted_statuses or DEFAULT_START_CONDITION,
                from_step=row.from_step or 0,
                parent_checkpoint_step=checkpoint_step,
            )
            if satisfied:
                satisfied_parents.add(row.e_from)
            if row.is_satisfied != satisfied:
                changes.append({
                    "b_e_from": row.e_from,
                    "b_e_to": row.e_to,
                    "b_is_satisfied": satisfied,
                })
        if changes:
            # ``b_`` is required because SQLAlchemy rejects a bindparam named like a column
            # in an UPDATE. Each dict key in ``changes`` must match its bindparam name.
            conn.execute(
                update(structure_table)
                .where(and_(
                    structure_table.c.e_from == bindparam("b_e_from"),
                    structure_table.c.e_to == bindparam("b_e_to"),
                ))
                .values(is_satisfied=bindparam("b_is_satisfied")),
                changes,
            )
        return satisfied_parents

    def reset_outgoing_edges_satisfied(self, job_name: str) -> bool:
        """Mark all satisfied outgoing edges of a job as not satisfied.

        :param job_name: Name of the parent job.
        :return: True if at least one edge was reset.
        """
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(structure_table.name)

        with self._get_engine(structure_table.name).begin() as conn:
            result = conn.execute(
                update(structure_table)
                .where(and_(
                    structure_table.c.e_from == job_name,
                    structure_table.c.is_satisfied.is_(True)
                ))
                .values(is_satisfied=False)
            )
        return result.rowcount > 0

    def reset_all_edges_satisfied(self) -> None:
        """Mark every satisfied edge in the experiment structure as not satisfied."""
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(structure_table.name)

        with self._get_engine(structure_table.name).begin() as conn:
            conn.execute(
                update(structure_table)
                .where(structure_table.c.is_satisfied.is_(True))
                .values(is_satisfied=False)
            )

    def load_edges(self, job_list: list[dict[str, Any]] | None = None, full_load: bool = True, remove_unused_edges: bool = True) -> list[dict[str, Any]]:
        table: Table = self.table_registry.get(ExperimentStructureTable.name)

        self.create_table(table.name)
        if full_load:
            graph = self.select_edges()
            if remove_unused_edges:
                self.delete_unused_edges(graph)
                self.save_edges(graph)
        else:
            graph = self.select_edges(job_list)
        return graph

    def select_edges(self, job_list: list[dict[str, Any]] | None = None, only_parents: bool = False) -> list[dict[str, Any]]:
        """Return edges from the database, optionally filtered by job list.

        :param job_list: Optional list of jobs to filter edges by. If None, all edges are returned.
        :param only_parents: If True, return only parent edges (e_from).
        :return: List of edge dictionaries.
        """
        table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(table.name)

        if not job_list:
            return [dict(edge) for edge in self.select_all_with_columns(table.name)]

        graph = set()
        for job in job_list:
            graph.update(self.select_where_with_columns(table, {'e_from': job['name']}))
            if not only_parents:
                graph.update(self.select_where_with_columns(table, {'e_to': job['name']}))

        return [dict(edge) for edge in graph]

    def delete_unused_edges(self, graph: list[dict[str, Any]]) -> None:
        """Replace all stored edges with the given graph."""
        table: Table = self.table_registry.get(ExperimentStructureTable.name)

        self.create_table(table.name)
        self.delete_all(table.name)
        self.save_edges(graph)

    def select_job_by_name(self, job_name: str) -> tuple[tuple[str, Any], ...] | None:
        """Select a job by its name from the database.

        :param job_name: Name of the job to select.
        :return: The job row as a tuple of column-value pairs, or ``None`` if not found.
        """
        table: Table = self.table_registry.get(JobsTable.name)

        self.create_table(table.name)
        job = self.select_where_with_columns(table, {'name': job_name})
        if job:
            return job[0]

    def select_parent_names(self, job_name: str) -> set[str]:
        """Return the names of the jobs that the given job depends on.

        :param job_name: The job name.
        :return: A set of parent job names.
        """
        structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(structure_table.name)
        with self._get_engine(structure_table.name).connect() as conn:
            rows = conn.execute(
                select(structure_table.c.e_from).where(structure_table.c.e_to == job_name)
            )
            return {row[0] for row in rows}

    # WRAPPERS
    # At this point, we already built the wrappers, so we can save them in the database.
    def save_wrappers(
            self,
            wrappers: tuple[list[dict[str, Any]], list[dict[str, Any]]],
            preview: bool = False,
            run_id: int | None = None
    ) -> None:
        """
        Save the wrapper jobs and their associated information to the database.

        :param wrappers: List of dictionaries containing wrapper job data and package info.
        :param preview: If True, use preview tables; otherwise, use production tables.
        :param run_id: Current experiment run ID to associate with these wrappers.
        """
        if preview:
            innerjobs_table: Table = self.table_registry.get(PreviewWrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(PreviewWrapperInfoTable.name)
        else:
            innerjobs_table: Table = self.table_registry.get(WrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)
        self.create_table(innerjobs_table.name)
        self.create_table(wrapper_info_table.name)

        for wrapper_info, inner_jobs in wrappers:
            if isinstance(wrapper_info, list):
                updated_wrappers = [
                    {**wrapper, 'status': Status.VALUE_TO_KEY[int(wrapper['status'])], 'run_id': run_id}
                    for wrapper in wrapper_info
                ]
                self.upsert_many(wrapper_info_table.name, updated_wrappers, ['name'])
            else:
                updated_wrapper = [{**wrapper_info, 'status': Status.VALUE_TO_KEY[int(wrapper_info['status'])], 'run_id': run_id}]
                self.upsert_many(wrapper_info_table.name, updated_wrapper, ['name'])
            inner_jobs_with_run_id = [{**j, 'run_id': run_id} for j in inner_jobs]
            try:
                self.insert_many(innerjobs_table.name, inner_jobs_with_run_id)
            except IntegrityError as e:
                Log.warning(f"Unique constraint failed when inserting inner jobs: {e}")

    def load_wrappers(self, preview: bool = False, job_list: Any = None, run_id: int | None = None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Load the wrapper jobs and their associated information from the database.

        :param preview: If True, use preview tables; otherwise, use production tables.
        :param job_list: Optional list of jobs to filter the loaded wrappers.
        :param run_id: Optional run ID to filter wrappers by experiment run.
        :return: Tuple containing a list of dictionaries with wrapper job info and inner jobs.

        """
        full_load = preview

        if preview:
            innerjobs_table: Table = self.table_registry.get(PreviewWrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(PreviewWrapperInfoTable.name)
        else:
            innerjobs_table: Table = self.table_registry.get(WrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)

        self.create_table(innerjobs_table.name)
        self.create_table(wrapper_info_table.name)
        wrappers_info_filter = {'run_id': run_id} if run_id is not None else {}
        if full_load:
            # Load wrapper jobs
            wrappers_inner_jobs = self.select_latest_inner_jobs(innerjobs_table)
            wrappers_info = self.select_where_with_columns(wrapper_info_table, wrappers_info_filter) if wrappers_info_filter else self.select_all_with_columns(wrapper_info_table.name)
        else:
            # Load only active wrapper jobs
            job_names = [job.name for job in job_list] if job_list else []
            wrappers_inner_jobs = self.select_latest_inner_jobs(innerjobs_table, job_names)
            packages_names = list({job['package_name'] for job in wrappers_inner_jobs})
            wrappers_info_filter_with_names = {**wrappers_info_filter, 'name': packages_names}
            wrappers_info = self.select_where_with_columns(wrapper_info_table, wrappers_info_filter_with_names)
        # change status to the proper value
        for i, wrapper in enumerate(wrappers_info):
            wrapper = dict(wrapper)
            wrapper['status'] = Status.KEY_TO_VALUE[wrapper['status']]
            wrappers_info[i] = tuple(wrapper.items())
        return wrappers_info, wrappers_inner_jobs

    def reset_workflow(self) -> None:
        """Reset the workflow by dropping all tables related to jobs and wrappers."""
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        experiment_structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        preview_wrapper_jobs_table: Table = self.table_registry.get(PreviewWrapperJobsTable.name)
        wrapper_jobs_table: Table = self.table_registry.get(WrapperJobsTable.name)
        preview_wrapper_info_table: Table = self.table_registry.get(PreviewWrapperInfoTable.name)
        wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)

        self.drop_table(preview_wrapper_jobs_table.name)
        self.drop_table(wrapper_jobs_table.name)
        self.drop_table(preview_wrapper_info_table.name)
        self.drop_table(wrapper_info_table.name)
        self.drop_table(jobs_table.name)
        self.drop_table(experiment_structure_table.name)

    def save_sections_data(self, sections_data: list[dict[str, Any]]) -> None:
        """Save the section data to the database.

        :param sections_data: List of dictionaries containing section information.
        """
        section_structure_table: Table = self.table_registry.get(SectionsStructureTable.name)
        self.drop_table(section_structure_table.name)
        self.create_table(section_structure_table.name)
        self.upsert_many(section_structure_table.name, sections_data, ['name'])

    def load_sections_data(self) -> list[tuple[str, Any]]:
        """Load the section data from the database."""
        section_structure_table: Table = self.table_registry.get(SectionsStructureTable.name)

        self.create_table(section_structure_table.name)
        section_data = self.select_all_with_columns(section_structure_table.name)
        return section_data

    def clear_unused_nodes(self, differences: dict[str, dict[str, Any]]) -> None:
        """Remove jobs from the database that are no longer needed based on section differences.

        :param differences: Dictionary describing changes in sections.
        """
        jobs_table: Table = self.table_registry.get(JobsTable.name)
        jobs_to_delete: set[str] = set()

        for section_name, section_diff in differences.items():
            raw_list = self.select_where_with_columns(jobs_table, {'section': section_name})
            jobs_dict = [dict(row) for row in raw_list]

            if section_diff.get('status') == 'removed':
                jobs_to_delete.update(job['name'] for job in jobs_dict)
            elif section_diff.get('status') == 'modified':
                for job in jobs_dict:
                    if self._should_delete_job(job, section_diff):
                        jobs_to_delete.add(job['name'])

        if jobs_to_delete:
            self.delete_where(JobsTable.name, {'name': list(jobs_to_delete)})

    def _should_delete_job(self, job: dict[str, Any], section_diff: dict[str, Any]) -> bool:
        """
        Determine if a job should be deleted based on section differences.

        :param job: Job dictionary.
        :param section_diff: Section difference dictionary.
        :return: True if the job should be deleted, False otherwise.
        """
        if 'numchunks' in section_diff and job.get('chunk') is not None:
            if (job.get('chunk') is None and section_diff['numchunks'] is not None) or \
                    (section_diff['numchunks'] is None and job.get('chunk') is not None):
                return True
            if job['chunk'] > section_diff['numchunks']:
                return True

        if 'splits' in section_diff and job.get('split') is not None:

            if (job.get('split') is None and section_diff['splits'] is not None) or \
                    (section_diff['splits'] is None and job.get('split') is not None):
                return True

            # splits=auto makes a dictionary now
            try:
                section_splits = int(section_diff['splits'])
            except (ValueError, TypeError):
                try:
                    import ast
                    splits_dict = ast.literal_eval(section_diff['splits'])
                except Exception:
                    return True
                if not isinstance(splits_dict, dict) or job.get('date') is None:
                    return True
                date_str = datetime.datetime.fromisoformat(job['date']).strftime('%Y%m%d')
                chunk_idx = job.get('chunk', 1) or 1
                if date_str not in splits_dict:
                    return True
                chunk_splits = splits_dict[date_str]
                if isinstance(chunk_splits, list) and len(chunk_splits) >= chunk_idx:
                    section_splits = chunk_splits[chunk_idx - 1]
                else:
                    return True

            if job['split'] > section_splits or (job['split'] == -1 and section_splits > 0):
                return True

        if 'datelist' in section_diff and job.get('date') is not None:
            if (job.get('date') is None and section_diff['datelist'] is not None) or \
                    (section_diff['datelist'] is None and job.get('date') is not None):
                return True
            datelist = section_diff['datelist'].split()
            date_str = datetime.datetime.fromisoformat(job['date']).strftime('%Y%m%d')
            if date_str not in datelist:
                return True

        if 'members' in section_diff and job.get('member') is not None:
            if (job.get('member') is None and section_diff['members'] is not None) or \
                    (section_diff['members'] is None and job.get('member') is not None):
                return True
            members = section_diff['members'].split()
            if job['member'] not in members:
                return True

        return False

    def clear_edges(self) -> None:
        """Clear all edges from the database."""
        experiment_structure_table: Table = self.table_registry.get(ExperimentStructureTable.name)
        self.create_table(experiment_structure_table.name)
        self.delete_all(experiment_structure_table.name)

    def clear_wrappers(self, preview: bool = True) -> None:
        """
        Clear all wrapper jobs and their associated information from the database.

        :param preview: If True, use preview tables; otherwise, use production tables.
        """
        if preview:
            innerjobs_table: Table = self.table_registry.get(PreviewWrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(PreviewWrapperInfoTable.name)
        else:
            innerjobs_table: Table = self.table_registry.get(WrapperJobsTable.name)
            wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)

        self.create_table(innerjobs_table.name)
        self.create_table(wrapper_info_table.name)
        self.delete_all(innerjobs_table.name)
        self.delete_all(wrapper_info_table.name)

    def update_wrapper_status(self, packages: list[dict[str, Any]]) -> None:
        """
        Update the status of wrapper jobs in the database.

        :param packages: List of wrapper job dictionaries.
        """
        wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)
        self.create_table(wrapper_info_table.name)

        for package in packages:
            where = {'id': package['id']}
            values = {'status': Status.VALUE_TO_KEY[int(package['status'])]}
            self.update_where(wrapper_info_table.name, values, where)

    def get_wrappers_id_from_db(self) -> list[int]:
        """
        Get the IDs of all wrapper jobs in the database.

        :return: List of wrapper job IDs.
        """
        wrapper_info_table: Table = self.table_registry.get(WrapperInfoTable.name)
        self.create_table(wrapper_info_table.name)
        wrappers = self.select_all_with_columns(wrapper_info_table.name)
        return [wrapper[1] for wrapper in wrappers]


    def reset_updated_logs(self) -> None:
        """Reset updated_log and updated_stats to 0 for all jobs with fail_count == 0."""
        table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        self.update_where(
            table.name,
            {'updated_log': 0, 'updated_stats': 0},
            {'fail_count': 0}
        )

    def get_failed_job_data(self) -> list[dict[str, Any]]:
        """Get the names of jobs that have failed.

        :return: List of job names that have failed.
        """
        table: Table = self.table_registry.get(JobsTable.name)
        self.create_table(table.name)
        job_list_data: list[dict[str, Any]] = [
            dict(job) for job in self.select_where_with_columns(table, {'status': "FAILED"})
        ]

        return job_list_data
