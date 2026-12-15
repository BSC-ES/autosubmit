Defining the workflow
=====================

One of the most important steps that you have to do when planning to use autosubmit for an experiment is the definition
of the workflow the experiment will use. In this section, you will learn about the workflow definition syntax so you
will be able to exploit autosubmit's full potential.

.. warning::
   This section is NOT intended to show how to define your jobs. Please go to :doc:`/qstartguide/index` section for a comprehensive
   list of job options.


Simple workflow
---------------

The simplest workflow that can be defined is a sequence of two jobs, with the second one triggering at the end of
the first. To define it, we define the two jobs and then add a ``DEPENDENCIES`` attribute to the second job referring to
the first one.

It is important to remember when defining workflows that ``DEPENDENCIES`` on autosubmit always refer to jobs that should
be finished before launching the job that has the ``DEPENDENCIES`` attribute.

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        ONE:
          FILE: one.sh

        TWO:
          FILE: two.sh
          DEPENDENCIES: One


The resulting workflow can be seen in :numref:`fig-simple`.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: simple.png
    :name: simple
    :figname: fig-simple
    :width: 100%
    :align: center
    :alt: simple workflow plot
    :caption: Example showing a simple workflow with two sequential jobs


Running jobs once per startdate, member or chunk
------------------------------------------------

Autosubmit is capable of running ensembles made of various startdates and members. It also has the capability to
divide member execution on different chunks.

To set at what level a job has to run you have to use the ``RUNNING`` attribute. It has four possible values: ``once``,
``date``,
``member`` and ``chunk`` corresponding to running once, once per startdate, once per member or once per chunk
respectively.


.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101 20000101
          MEMBERS: Member1 Member2
          CHUNKSIZEUNIT: month
          CHUNKSIZE: '4'
          NUMCHUNKS: '2'
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
          ONCE:
              FILE: Once.sh

          DATE:
              FILE: date.sh
              DEPENDENCIES: once
              RUNNING: date

          MEMBER:
              FILE: Member.sh
              DEPENDENCIES: date
              RUNNING: member

          CHUNK:
              FILE: Chunk.sh
              DEPENDENCIES: member
              RUNNING: chunk


The resulting workflow can be seen in :numref:`fig-running`.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: running.png
    :name: running
    :figname: fig-running
    :width: 100%
    :align: center
    :alt: Example showing how to run jobs once per startdate, member or chunk.
    :caption: Example showing how to run jobs once per startdate, member or chunk.


Dependencies
------------

Dependencies on autosubmit were introduced on the first example, but in this section you will learn about some special
cases that will be very useful on your workflows.

Dependencies with previous jobs
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Autosubmit can manage dependencies between jobs that are part of different chunks, members or startdates. The next
example will show how to make a simulation job wait for the previous chunk of the simulation. To do that, we add
``sim-1`` on the ``DEPENDENCIES`` attribute. As you can see,
you can add as much dependencies as you like separated by spaces

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101
          MEMBERS: Member1 Member2
          CHUNKSIZEUNIT: month
          CHUNKSIZE: 1
          NUMCHUNKS: 5
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          SIM:
            FILE: sim.sh
            DEPENDENCIES: ini sim-1
            RUNNING: chunk

          POSTPROCESS:
            FILE: postprocess.sh
            DEPENDENCIES: sim
            RUNNING: chunk


The resulting workflow can be seen in :numref:`fig-dependencies-previous` for an experiment with 2 startdates, 2 members
per startdate and 2 chunks per member.

.. warning::

   Autosubmit simplifies the dependencies, so the final graph usually does not show all the lines that you may expect to
   see. In this example you can see that there are no lines between the ``ini`` and the ``sim`` jobs for chunks 2 to 5 because
   that dependency is redundant with the one on the previous ``sim``


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: dependencies_previous.png
    :name: dependency_previous
    :figname: fig-dependencies-previous
    :width: 100%
    :align: center
    :alt: Example showing dependencies between sim jobs on different chunks.
    :caption: Example showing dependencies between sim jobs on different chunks.

Dependencies between running levels
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

As seen on the previous examples, jobs can run at different levels (for example: ``member`` or ``chunk`` levels),
and dependencies behave differently depending on this.

* If a job depends on a **higher-level job** (e.g. a ``chunk`` job depends on a ``member`` job): the low-level job will wait for **ONLY ITS DEPENDENCIES** high-level jobs to be finished. That is the case on the ``ini sim-1`` dependency of :numref:`fig-dependencies-previous`. Job ``a000_19900101_Member1_SIM`` (chunk level) must wait for job ``a000_19900101_Member1_INI`` (member level) to be finished before being launched.

* If a job depends on a **lower-level job** (e.g. a ``member`` job depends on a ``chunk`` job): the high-level job will wait for **ALL** the low-level jobs to be finished. In :numref:`fig-dependencies-running` you can see that ``a000_19900101_Member1_COMBINE`` job (member level)  must wait for both ``a000_19900101_Member1_1_POSTPROCESS`` and ``a000_19900101_Member1_2_POSTPROCESS`` jobs (chunk level) to be finished before being launched.

In short:

- A lower to higher dependency will be 1-to-1: wait for one job

- A higher to lower dependency will be 1-to-all: wait for all jobs

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101 20000101
          MEMBERS: Member1 Member2
          CHUNKSIZEUNIT: month
          CHUNKSIZE: 4
          NUMCHUNKS: 2
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          SIM:
            FILE: sim.sh
            DEPENDENCIES: ini sim-1
            RUNNING: chunk

          POSTPROCESS:
            FILE: postprocess.sh
            DEPENDENCIES: sim
            RUNNING: chunk

          COMBINE:
            FILE: combine.sh
            DEPENDENCIES: postprocess
            RUNNING: member


The resulting workflow can be seen in :numref:`fig-dependencies-running`.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: dependencies_running.png
    :name: dependencies_running
    :figname: fig-dependencies-running
    :width: 100%
    :align: center
    :alt: Example showing dependencies between jobs running at different levels.
    :caption: Example showing dependencies between jobs running at different levels.

Dependencies rework
~~~~~~~~~~~~~~~~~~~

The ``DEPENDENCIES`` key is used to define the dependencies of a job. It can be used in the following ways:

* Basic: The dependencies are a list of jobs, separated by '', that runs before the current task is submitted.
* New: The dependencies is a list of YAML sections, separated by "\\n", that runs before the current job is submitted.

  * For each dependency section, you can designate the following keywords to control the current job-affected tasks:

    * ``DATES_FROM``: Selects the job dates that you want to alter.
    * ``MEMBERS_FROM``: Selects the job members that you want to alter.
    * ``CHUNKS_FROM``: Selects the job chunks that you want to alter.

  * For each dependency section and ``\*_FROM`` keyword, you can designate the following keywords to control the destination of the dependency:

    * ``DATES_TO``: Links current selected tasks to the dependency tasks of the dates specified.
    * ``MEMBERS_TO``: Links current selected tasks to the dependency tasks of the members specified.
    * ``CHUNKS_TO``: Links current selected tasks to the dependency tasks of the chunks specified.

  * Important keywords for ``[DATES|MEMBERS|CHUNKS]_TO``:

    * 'natural': Will keep the default linkage. Will link if it would be normally. Example, ``SIM_FC00_CHUNK_1`` -> ``DA_FC00_CHUNK_1``.
    * 'all': Will link all selected tasks of the dependency with current selected tasks. Example, ``SIM_FC00_CHUNK_1`` -> ``DA_FC00_CHUNK_1``, ``DA_FC00_CHUNK_2``, ``DA_FC00_CHUNK_3``...
    * 'none': Will unlink selected tasks of the dependency with current selected tasks.

For the new format, consider that the priority is hierarchy and goes like this ``DATES_FROM`` -(includes)->
``MEMBERS_FROM`` -(includes)-> ``CHUNKS_FROM``.

* You can define a ``DATES_FROM`` inside the ``DEPENDENCY``.
* You can define a ``MEMBERS_FROM`` inside the ``DEPENDENCY`` and ``DEPENDENCY.DATES_FROM``.
* You can define a ``CHUNKS_FROM`` inside the ``DEPENDENCY``, ``DEPENDENCY.DATES_FROM``, ``DEPENDENCY.MEMBERS_FROM``, ``DEPENDENCY.DATES_FROM.MEMBERS_FROM``

Start conditions
~~~~~~~~~~~~~~~~

Sometimes you want to run a job only when a certain condition is met. For example, you may want to run a job only when a
certain task is running.
This can be achieved using the ``START_CONDITIONS`` feature based on the dependencies rework.

Start conditions are achieved by adding the keyword ``STATUS`` and optionally ``FROM_STEP`` into any dependency
that you want.

``STATUS`` accepts one or more status names. A job starts when its parent is in any of the listed statuses.
The possible values (case-insensitive) are the statuses listed in :ref:`job_status_reference`:

.. list-table::
    :widths: 25 75
    :header-rows: 1

    * - Values
      - Description
    * - ``WAITING``
      - The task is waiting for its dependencies to be completed.
    * - ``DELAYED``
      - The task is delayed by a delay condition.
    * - ``PREPARED``
      - The task is prepared to be submitted.
    * - ``READY``
      - The task is ready to be submitted.
    * - ``SUBMITTED``
      - The task is submitted.
    * - ``HELD``
      - The task is held.
    * - ``QUEUING``
      - The task is queuing.
    * - ``RUNNING``
      - The task is running.
    * - ``SKIPPED``
      - The task is skipped.
    * - ``FAILED``
      - The task is failed.
    * - ``COMPLETED``
      - The task is completed.

``UNKNOWN`` and ``SUSPENDED`` are not valid ``STATUS`` values. A parent in either one never satisfies a
start condition.

A ``STATUS`` value can be a single status, a comma or whitespace separated string, or a YAML
list:

.. code-block:: yaml

    DEPENDENCIES:
      SIM:
        STATUS: RUNNING
      OTHER:
        STATUS: [RUNNING, FAILED]
      THIRD:
        STATUS: 'RUNNING,SUCCEEDED'
      FOURTH:
        STATUS: 'RUNNING, FAILED'
      FIFTH:
        STATUS: 'RUNNING FAILED'
      SIXTH:
        STATUS:
          - RUNNING
          - FAILED

Each status is exact. Autosubmit compares the start condition against the last status it sees for the
parent on the platform, so if the platform moves the parent on faster than Autosubmit checks (for
example, the parent goes from ``WAITING`` to ``COMPLETED`` between two checks), the intermediate status
is never observed and the job stays ``WAITING``. Add the terminal statuses you want to accept to the
list, or use the ``SUCCEEDED`` or ``FINISHED`` aliases.

The following aliases are available:

.. list-table::
    :widths: 25 75
    :header-rows: 1

    * - Alias
      - Expands to
    * - ``SUCCEEDED``
      - ``COMPLETED`` and ``SKIPPED``.
    * - ``FINISHED``
      - ``COMPLETED``, ``SKIPPED`` and ``FAILED``.

If ``STATUS`` is omitted, the dependency waits for a successful ending. This is the same as
``STATUS: SUCCEEDED`` and accepts a parent that is ``COMPLETED`` or ``SKIPPED``. ``COMPLETED`` and
``SKIPPED`` are distinct statuses: ``STATUS: COMPLETED`` accepts only ``COMPLETED``, and
``STATUS: FAILED,COMPLETED`` accepts ``FAILED`` or ``COMPLETED`` but not ``SKIPPED``.

.. note::
   A parent in ``FAILED`` is not treated as a failed dependency while it still has retries left.
   It only satisfies a condition that accepts ``FAILED`` (``FAILED``, ``FINISHED`` or
   ``FAILED,COMPLETED``) once its retries are exhausted (``fail_count >= RETRIALS``). While
   retries remain, the dependency stays blocked.

Common examples:

.. list-table::
    :widths: 35 65
    :header-rows: 1

    * - Configuration
      - The job starts when the parent is
    * - ``STATUS`` omitted or ``SUCCEEDED``
      - ``COMPLETED`` or ``SKIPPED``.
    * - ``STATUS: COMPLETED``
      - ``COMPLETED`` only.
    * - ``STATUS: FINISHED``
      - ``COMPLETED``, ``SKIPPED`` or ``FAILED``.
    * - ``STATUS: RUNNING``
      - ``RUNNING`` only.
    * - ``STATUS: RUNNING,SUCCEEDED``
      - ``RUNNING``, or the parent already ``COMPLETED`` or ``SKIPPED``.
    * - ``STATUS: RUNNING,FAILED``
      - ``RUNNING`` or ``FAILED``.
    * - ``STATUS: FAILED,COMPLETED``
      - ``FAILED`` or ``COMPLETED``, but not ``SKIPPED``.

.. note::
   Since 4.2.0 ``STATUS`` accepts a set of exact statuses. Before, a parent that had already moved
   past the selected status also satisfied the dependency. See :ref:`upgrading_from_4_1` for how to
   migrate an experiment.

.. tab-set-code::

    .. code-block:: yaml

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          MONITOR:
            FILE: monitor.sh
            DEPENDENCIES:
              SIM:
                STATUS: 'RUNNING'
            RUNNING: chunk

          POSTPROCESS:
            FILE: postprocess.sh
            DEPENDENCIES:
              SIM:
                STATUS: [RUNNING, SUCCEEDED]
            RUNNING: chunk

In the example above, ``MONITOR`` starts only while ``SIM`` is running, while ``POSTPROCESS`` also
starts if ``SIM`` already completed or was skipped. To also run ``POSTPROCESS`` when ``SIM`` failed,
use ``STATUS: FINISHED``.

The ``FROM_STEP`` keyword can be used to select the **internal** step of the dependency that you want to check. It is
used together with ``STATUS: 'RUNNING'`` or ``STATUS: 'FAILED'``. The possible value is a non-negative integer. When
``FROM_STEP`` is greater than zero, ``STATUS`` must include ``RUNNING`` or ``FAILED``. Additionally, the target dependency
must call ``%AS_CHECKPOINT%`` inside their scripts. This will create a checkpoint that will be used to check the
amount of steps processed.

With ``STATUS: 'RUNNING'`` the child runs while the parent is still running and has reached ``FROM_STEP``. With
``STATUS: 'FAILED'`` the child runs when the parent failed after reaching ``FROM_STEP``.

Retry finality also applies to ``FROM_STEP``. A parent in ``FAILED`` that still has retries remaining does not
satisfy the edge even if it reached ``FROM_STEP``. Once its retries are exhausted, the ``FROM_STEP`` threshold
still applies and the parent must have reached it in its final attempt for the child to run.

To start the child as soon as the parent reaches ``FROM_STEP`` regardless of how the parent ends, include ``RUNNING``
in ``STATUS``, for example ``STATUS: 'RUNNING'`` or ``STATUS: 'RUNNING,FAILED'``. The edge is satisfied while the
parent is ``RUNNING`` with a checkpoint at or past ``FROM_STEP``, so the child starts while the parent is still
running. A later failure or retry of the parent does not undo that start.

``FROM_STEP`` only filters the ``RUNNING`` and ``FAILED`` branches. ``COMPLETED`` and ``SKIPPED`` ignore it, because a
parent that finished already ran all its steps. If a parent fails before reaching ``FROM_STEP``, the child stays in
``WAITING``. That is a valid outcome for a branch that is not meant to run, since a workflow does not need every job to
complete.

The ``%AS_CHECKPOINT%`` counter belongs to the parent job, the one that calls it. A single parent counter can satisfy
several dependency edges with different ``FROM_STEP`` values, and each edge uses the counter of its own parent.

.. note::

   Known limitation: ``FROM_STEP`` is not tracked across the internal retries of a job that runs
   inside a vertical wrapper. A child waiting on that job may see checkpoints from the previous
   attempt. This will be fixed in a later release.

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        A:
          FILE: a.sh
          RUNNING: once
          SPLITS: 2
        A_2:
          FILE: a_2.sh
          RUNNING: once
          DEPENDENCIES:
            A:
              SPLITS_TO: '2'
              STATUS: 'RUNNING'
              FROM_STEP: 2

There is now a new function that is automatically added in your scripts which is called ``as_checkpoint``. This is the
function that is generating the checkpoint file. You can see the function below:

.. code-block:: bash

    ###################
    # AS CHECKPOINT FUNCTION
    ###################
    # Creates a new checkpoint file upon call based on the current numbers of calls to the function

    AS_CHECKPOINT_CALLS=0
    function as_checkpoint {
        AS_CHECKPOINT_CALLS=$((AS_CHECKPOINT_CALLS+1))
        touch ${job_name_ptrn}_CHECKPOINT_%CHECKPOINT_ATTEMPT%_${AS_CHECKPOINT_CALLS}
    }

And what you would have to include in your target dependency or dependencies is the call to this function which in this
example is a.sh. The attempt segment isolates the checkpoint files of a retry or a rerun from the previous attempt.

The amount of calls is strongly related to the ``FROM_STEP`` value.

``$expid/proj/$projname/as.sh``

.. code-block:: bash

  ##compute somestuff
  as_checkpoint
  ## compute some more stuff
  as_checkpoint


To select an specific task, you have to combine the ``STATUS`` and ``CHUNKS_TO`` , ``MEMBERS_TO`` and ``DATES_TO``,
``SPLITS_TO`` keywords.

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        A:
          FILE: a
          RUNNING: once
          SPLITS: 1
        B:
          FILE: b
          RUNNING: once
          SPLITS: 2
          DEPENDENCIES: A
        C:
          FILE: c
          RUNNING: once
          SPLITS: 1
          DEPENDENCIES: B
        RECOVER_B_2:
          FILE: fix_b
          RUNNING: once
          DEPENDENCIES:
            B:
              SPLITS_TO: '2'
              STATUS: 'RUNNING'

Job frequency
~~~~~~~~~~~~~

Some times you just don't need a job to be run on every chunk or member.
For example, you may want to launch the postprocessing job after various chunks have completed.
This behaviour can be achieved using the ``FREQUENCY`` attribute. You can specify
an integer I for this attribute and the job will run only once for each I iterations on the running level.

.. hint::
   You don't need to adjust the frequency to be a divisor of the total jobs. A job will always execute at the last
   iteration of its running level

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101
          MEMBERS: Member1 Member2
          CHUNKSIZEUNIT: month
          CHUNKSIZE: '1'
          NUMCHUNKS: '5'
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          SIM:
            FILE: sim.sh
            DEPENDENCIES: ini sim-1
            RUNNING: chunk

          POSTPROCESS:
            FILE: postprocess.sh
            DEPENDENCIES: sim
            RUNNING: chunk
            FREQUENCY: 3

          COMBINE:
            FILE: combine.sh
            DEPENDENCIES: postprocess
            RUNNING: member


The resulting workflow can be seen in :numref:`fig-frequency`

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: frequency.png
    :name: frequency
    :figname: fig-frequency
    :width: 100%
    :align: center
    :caption: Example showing dependencies between jobs running at different frequencies.

Job synchronize
~~~~~~~~~~~~~~~

For jobs running at chunk level, and this job has dependencies, you could want
not to run a job for each experiment chunk, but to run once for all member/date dependencies, maintaining
the chunk granularity. In this cases you can use the ``SYNCHRONIZE`` job parameter to determine which kind
of synchronization do you want. See the below examples with and without this parameter.

.. hint::
   This job parameter works with jobs with ``RUNNING`` parameter equals to 'chunk'.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 20000101 20010101
          MEMBERS: Member1 Member2
          CHUNKSIZEUNIT: month
          CHUNKSIZE: 1
          NUMCHUNKS: 3
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          SIM:
            FILE: sim.sh
            DEPENDENCIES: INI SIM-1
            RUNNING: chunk

          ASIM:
            FILE: asim.sh
            DEPENDENCIES: SIM
            RUNNING: chunk

The resulting workflow can be seen in :numref:`fig-nosync`

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: no_synchronize.png
    :name: no_synchronize
    :figname: fig-nosync
    :width: 100%
    :align: center
    :caption: Example showing dependencies between chunk jobs running without synchronize.

.. tab-set-code::

    .. code-block:: yaml

        ASIM:
            FILE: asim.sh
            DEPENDENCIES: SIM
            RUNNING: chunk
            SYNCHRONIZE: member

The resulting workflow of setting ``SYNCHRONIZE`` parameter to 'member' can be seen in :numref:`fig-synchronize`


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: synchronize.png
    :name: synchronize
    :figname: fig-synchronize
    :width: 100%
    :align: center
    :alt: Example showing dependencies between chunk jobs running with member synchronize.
    :caption: Example showing dependencies between chunk jobs running with member synchronize.

.. tab-set-code::

    .. code-block:: yaml

        ASIM:
            FILE: asim.sh
            DEPENDENCIES: SIM
            RUNNING: chunk
            SYNCHRONIZE: date

The resulting workflow of setting ``SYNCHRONIZE`` parameter to 'date' can be seen in :numref:`fig-dsynchronize`


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: dsynchronize.png
    :name: dsynchronize
    :figname: fig-dsynchronize
    :width: 100%
    :align: center
    :alt: simple workflow plot
    :caption: Example showing dependencies between chunk jobs running with date synchronize.

.. _job_split:

Job split
~~~~~~~~~

For jobs running at any level (``once``, ``date``, ``member``, ``chunk``), you can split each logical task into
multiple sub-tasks with the ``SPLITS`` attribute.

This is useful when you want multiple tasks to be run in parallel
(e.g. multiple independent ``APP`` instances for the same chunk).

Basic behavior
^^^^^^^^^^^^^^

* ``SPLITS: N``: with ``N >= 2``, creates ``N`` split jobs per task.
* ``SPLITS: 1``: no split, the job will run as a single task.
* ``SPLITS: auto``: only valid with ``RUNNING: chunk``. The number of splits is computed automatically from calendar settings.

How split dependencies are resolved
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

When a child job depends on a parent job and both have splits, Autosubmit decides parent-child split links using
``SPLITS_FROM`` and ``SPLITS_TO``:

* ``SPLITS_FROM`` selects child splits where a rule applies.
* ``SPLITS_TO`` selects parent splits to connect for that child selection.

If a child split is not selected by any ``SPLITS_FROM`` rule, Autosubmit will link it to all parent splits by default.

Supported values in ``SPLITS_FROM`` and ``SPLITS_TO``

``SPLITS_FROM`` (child selection):

* ``all``: apply the rule to all child splits.
* explicit indices/ranges, for example ``1,2,3`` or ``[1:3]``. Only positive numbers are accepted as range limits.

``SPLITS_TO`` (parent selection/mapping):

* ``all``: connect to all parent splits.
* ``none``: connect to no parent splits.
* ``natural``: keep natural/default split linkage.
* ``previous``: connect child split ``i`` to parent split ``i-1`` if it exists.
* explicit indices/ranges, for example ``1,2,3`` or ``[1:3]``.
* open ranges, for example ``[2:-1]`` or ``[2:auto]``. Accepted keywords for last split index are ``auto``, ``last``, and ``-1``.

Advanced mapping syntax in ``SPLITS_TO``:

* ``K*``: index-based mapping for index ``K``. For example, ``2*`` maps child split 2 to parent split 2.
* ``[A:B]*\G``: grouped mapping with group size ``G``. This is useful for N-to-1 and 1-to-N relationships.

.. note::
  ``none`` and ``natural`` are accepted in both ``SPLITS_FROM`` and ``SPLITS_TO``.
  In practice, they are most useful in ``SPLITS_TO``:

  * ``SPLITS_TO: none`` removes parent split links for the selected child splits.
  * ``SPLITS_TO: natural`` keeps the default split linkage.

  For ``SPLITS_FROM`` selection, prefer explicit indices/ranges when possible for clearer and more predictable rules.

.. hint::
   Expressions containing ``*`` and ``\`` should be quoted in YAML.
   Example: ``'[1:auto]*\1'``.

Example 1: explicit split mapping

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101
          MEMBERS: '00'
          CHUNKSIZEUNIT: day
          CHUNKSIZE: '1'
          NUMCHUNKS: '2'
          CALENDAR: standard

        JOBS:
          FIRST:
            FILE: FIRST.sh
            RUNNING: once

          SECOND:
            FILE: SECOND.sh
            DEPENDENCIES: FIRST SECOND-1
            RUNNING: once

          THIRD:
            FILE: THIRD.sh
            DEPENDENCIES: SECOND THIRD-1
            RUNNING: once
            SPLITS: 3

          FOURTH:
            FILE: FOURTH.sh
            RUNNING: once
            DEPENDENCIES:
              THIRD:
                SPLITS_FROM:
                  2,3: # [2:3] is also valid
                    SPLITS_TO: 1,2*,3* # 1,[2:3]* is also valid, you can also specify the step with [2:3:step]
            SPLITS: 3


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits.png
    :name: splits
    :figname: fig-splits
    :width: 100%
    :align: center
    :alt: Example showing dependencies between jobs with different split relationships.
    :caption: Example showing dependencies between jobs with different split relationships.

In this example:

* ``FOURTH`` job will be split into 3 parts.
* ``FOURTH`` job split 1 will depend on all the splits of the ``THIRD`` job due to not being present in ``SPLITS_FROM`` (default split linkage).
* ``FOURTH`` job split 2 will depend on the splits 1 and 2 of the ``THIRD`` job due to the 2* mapping.
* ``FOURTH`` job split 3 will depend on the splits 1 and 3 of the ``THIRD`` job due to the 3* mapping.

Example 2: 1-to-1 dependency

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        TEST:
          FILE: TEST.sh
          RUNNING: once
          SPLITS: 2
          WALLCLOCK: 00:30

        TEST2:
          FILE: TEST2.sh
          DEPENDENCIES:
            TEST:
              SPLITS_FROM:
                all:
                  SPLITS_TO: '[1:auto]*\1'
          RUNNING: once
          SPLITS: 2
          WALLCLOCK: 00:30


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_1_to_1.png
    :name: splits_1_to_1
    :width: 100%
    :align: center
    :alt: Example showing dependencies between jobs with 1-to-1 split relationships.
    :caption: Example showing dependencies between jobs with 1-to-1 split relationships.

In this example:

* ``TEST`` and ``TEST2`` jobs will be split into 2 parts each.
* ``[1:auto]*\1`` mapping creates one-to-one mapping across all existing splits indices.
* So ``TEST2`` job split 1 will depend on ``TEST`` job split 1 and ``TEST2`` job split 2 will depend on ``TEST`` job split 2.

Example 3: N-to-1 dependency

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        TEST_DEPENDENCY:
          SCRIPT: TEST_DEPENDENCY.sh
          RUNNING: once
          SPLITS: '4'

        TEST_DEPENDENCY2:
          SCRIPT: TEST_DEPENDENCY2.sh
          DEPENDENCIES:
            TEST_DEPENDENCY:
              SPLITS_FROM:
                '[1:2]':
                  SPLITS_TO: '[1:4]*\2'
          RUNNING: once
          SPLITS: '2'


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_n_to_1.png
    :name: splits_n_to_1
    :figname: fig-splits-n-to-1
    :width: 100%
    :align: center
    :caption: Example showing dependencies between jobs with N-to-1 split relationships.

In this example:

* ``TEST_DEPENDENCY`` job will be split into 4 parts and ``TEST_DEPENDENCY2`` job will be split into 2 parts.
* ``[1:4]*\2`` mapping creates a grouped mapping with group size 2.
* So split 1 of ``TEST_DEPENDENCY2`` job will depend on splits 1 and 2 of ``TEST_DEPENDENCY`` job and split 2 of ``TEST_DEPENDENCY2`` job will depend on splits 3 and 4 of ``TEST_DEPENDENCY`` job.

Example 4: 1-to-N dependency

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        TEST:
          FILE: TEST.sh
          RUNNING: once
          SPLITS: '2'

        TEST2:
          FILE: TEST2.sh
          DEPENDENCIES:
            TEST:
              SPLITS_FROM:
                '[1:4]':
                  SPLITS_TO: '[1:2]*\2'
          RUNNING: once
          SPLITS: '4'


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_1_to_n.png
    :name: splits_1_to_n
    :figname: fig-splits-1-to-n
    :width: 100%
    :align: center
    :caption: Example showing dependencies between jobs with 1-to-N split relationships.

In this example:

* ``TEST`` job will be split into 2 parts and ``TEST2`` job will be split into 4 parts.
* ``[1:2]*\2`` mapping creates a grouped mapping with group size 2.
* So splits 1 and 2 of ``TEST2`` job will depend on split 1 of ``TEST`` job and splits 3 and 4 of ``TEST2`` job will depend on split 2 of ``TEST`` job.

Example 5: using ``previous`` and ``none``

.. tab-set-code::

    .. code-block:: yaml

      JOBS:
        A:
          FILE: A.sh
          RUNNING: once
          SPLITS: 4

        B:
          FILE: B.sh
          RUNNING: once
          SPLITS: 4
          DEPENDENCIES:
            A:
              SPLITS_FROM:
                '[2:-1]':
                  SPLITS_TO: previous
                '1':
                  SPLITS_TO: none


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_prev_none.png
    :name: splits_prev_none
    :figname: fig-splits-prev-none
    :width: 100%
    :align: center
    :caption: Example showing dependencies between jobs using 'previous' and 'none' split mapping.


In this example:

* ``B`` split 1 has no dependency on ``A`` (``none``).
* ``B`` split 2 depends on ``A`` split 1.
* ``B`` split 3 depends on ``A`` split 2.
* ``B`` split 4 depends on ``A`` split 3.

Example 6: ``previous-N`` split dependency

The ``previous`` keyword in ``SPLITS_TO`` links each split to its **immediately preceding** split.
The generalised form ``previous-N`` links each split to the split that is **N positions earlier**.

In the example below ``DN`` uses ``previous`` (= ``previous-1``) for its own self-dependency while
``POST`` uses ``previous-2`` for its dependency on ``DN`` and ``previous`` for its self-dependency.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101
          MEMBERS: fc0
          CHUNKSIZEUNIT: day
          CHUNKSIZE: 1
          NUMCHUNKS: 1
          CALENDAR: standard

        JOBS:
          DN:
            FILE: dn.sh
            RUNNING: chunk
            SPLITS: 4
            DEPENDENCIES:
              DN:
                SPLITS_FROM:
                  all:
                    SPLITS_TO: previous       # same as previous-1

          POST:
            FILE: post.sh
            RUNNING: chunk
            SPLITS: 4
            DEPENDENCIES:
              DN:
                SPLITS_FROM:
                  all:
                    SPLITS_TO: previous-2     # each POST split waits for DN split N-2
              POST:
                SPLITS_FROM:
                  all:
                    SPLITS_TO: previous       # each POST split waits for POST split N-1

.. note::

   ``SPLITS_TO: previous`` and ``SPLITS_TO: previous-1`` are identical. Use ``previous-N`` with
   N > 1 when you need a larger look-back window between splits.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_previous.png
    :name: splits_previous
    :width: 100%
    :align: center
    :caption: Example showing ``previous`` (``previous-1``) and ``previous-2`` split dependencies.

Job Splits with calendar
~~~~~~~~~~~~~~~~~~~~~~~~

``SPLITS: auto`` lets Autosubmit compute the split count from calendar configuration.
This mode requires ``RUNNING: chunk``. This is useful for instance when you want to split a monthly chunk into daily
splits, but you don't want to compute the exact amount of days for each month.

Autosubmit computes split count from:

* ``CHUNKSIZE`` and ``CHUNKSIZEUNIT``: defines the chunk size of the experiment. For example, if you have a monthly experiment, you can set ``CHUNKSIZE: 1`` and ``CHUNKSIZEUNIT: month``.
* ``SPLITSIZE`` and ``SPLITSIZEUNIT``: defines the size of each split. For example, if you want each split to cover 15 days, you can set ``SPLITSIZE: 15`` and ``SPLITSIZEUNIT: day``.
* ``SPLITPOLICY``: ``flexible`` (default) or ``strict``.

  * ``flexible``: rounds up when the division is not exact.
  * ``strict``: requires an exact division; otherwise workflow creation fails.

Notes:

* ``SPLITSIZEUNIT`` cannot be larger than ``CHUNKSIZEUNIT``
* ``CHUNKSIZEUNIT`` in hours is not supported for auto splits.

Quick example: simple auto split

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101
          MEMBERS: fc0
          CHUNKSIZEUNIT: day
          CHUNKSIZE: 30
          SPLITSIZEUNIT: day
          SPLITSIZE: 15
          SPLITPOLICY: flexible
          NUMCHUNKS: 1
          CALENDAR: standard

        JOBS:
          DN:
            FILE: dn.sh
            RUNNING: chunk
            SPLITS: auto


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_auto_simple.png
    :name: splits_auto_simple
    :figname: fig-splits-auto-simple
    :width: 100%
    :align: center
    :alt: Simple example showing automatically computed splits based on calendar settings.
    :caption: Simple example showing automatically computed splits based on calendar settings.


In this example:

* The experiment has a chunk size of 30 days and a split size of 15 days.
* The ``DN`` job will be split into 2 parts, with the first split covering days 1-15 and the second split covering days 16-30.

Detailed example: auto split with split-aware dependencies

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19900101
          MEMBERS: fc0
          CHUNKSIZEUNIT: month
          SPLITSIZEUNIT: day
          CHUNKSIZE: 1
          SPLITSIZE: 15
          SPLITPOLICY: flexible
          NUMCHUNKS: 2
          CALENDAR: standard

        JOBS:
          APP:
            FILE: app.sh
            FOR:
              DEPENDENCIES:
              - APP_ENERGY_ONSHORE:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: previous
                OPA_ENERGY_ONSHORE_1:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: all
                OPA_ENERGY_ONSHORE_2:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: all
              NAME: '%RUN.APP_NAMES%'
              SPLITS: '[1]'
            PLATFORM: 'local'
            RUNNING: chunk
            WALLCLOCK: 00:05
          DN:
            DEPENDENCIES:
              APP_ENERGY_ONSHORE-1:
                SPLITS_TO: '1'
              DN:
                SPLITS_FROM:
                  all:
                    SPLITS_TO: previous
            FILE: dn.sh
            PLATFORM: 'local'
            RUNNING: chunk
            SPLITS: auto
            WALLCLOCK: 00:05
          OPA:
            CHECK: on_submission
            FILE: opa.sh
            FOR:
              DEPENDENCIES:
              - DN:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: '[1:%JOBS.DN.SPLITS%]*\1'
                OPA_ENERGY_ONSHORE_1:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: previous
              - DN:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: '[1:%JOBS.DN.SPLITS%]*\1'
                OPA_ENERGY_ONSHORE_2:
                  SPLITS_FROM:
                    all:
                      SPLITS_TO: previous
              NAME: '%RUN.OPA_NAMES%'
              SPLITS: '[auto, auto]'
            PLATFORM: 'local'
            RUNNING: chunk
            WALLCLOCK: 00:05
        RUN:
          APP_NAMES:
          - ENERGY_ONSHORE
          OPA_NAMES:
          - energy_onshore_1
          - energy_onshore_2


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: splits_auto.png
    :name: splits_auto
    :figname: fig-splits-auto
    :width: 100%
    :align: center
    :caption: Example showing dependencies between jobs when splits are automatically computed based on the calendar settings.
    :alt: Example showing dependencies between jobs when splits are automatically computed based on the calendar settings.

In this example:

* ``DN`` uses ``SPLITS: auto``, so splits are computed from chunk/split calendar settings.
* ``OPA`` uses ``[1:%JOBS.DN.SPLITS%]*\1`` to map each OPA split to the corresponding DN split.
* ``previous`` is used to create split-wise chaining across chunks/runs where required.

.. seealso::
  For patterns that generate multiple related jobs, see :ref:`loops_for_key`.

Job delay
~~~~~~~~~

Some times you need a job to be run after a certain number of chunks. For example, you may want to launch the asim
job after various chunks have completed. This behaviour can be achieved using the ``DELAY`` attribute. You can specify
an integer N for this attribute and the job will run only after N chunks.

.. hint::
   This job parameter works with jobs with RUNNING parameter equals to 'chunk'.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 20000101 20010101
          MEMBERS: fc0
          CHUNKSIZEUNIT: month
          SPLITSIZEUNIT: day
          CHUNKSIZE: 1
          SPLITSIZE: 1
          SPLITPOLICY: flexible
          NUMCHUNKS: 4
          CALENDAR: standard

        JOBS:
          INI:
            FILE: ini.sh
            RUNNING: member

          SIM:
            FILE: sim.sh
            DEPENDENCIES: ini sim-1
            RUNNING: chunk

          ASIM:
            FILE: asim.sh
            DEPENDENCIES: sim asim-1
            RUNNING: chunk
            DELAY: 2

          POST:
            FILE: post.sh
            DEPENDENCIES: sim asim
            RUNNING: chunk

The resulting workflow can be seen in :numref:`fig-delay`


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: delay.png
    :name: delay
    :figname: fig-delay
    :width: 100%
    :align: center
    :caption: Example showing the asim job starting only from chunk 3.
    :alt: simple workflow with delay option


.. _loops_for_key:

Loops (FOR jobs)
----------------

The ``FOR`` key lets you generate multiple job variants from a single section.
This is useful when several jobs share the same template but differ in values such as name,
resources, or dependencies.

.. seealso::
  For split-to-split dependency mapping rules, see :ref:`job_split`.
  For complete YAML examples, see :ref:`workflow_examples`.

You need to use the ``FOR`` and ``NAME`` keys to define a loop.
The ``NAME`` key defines the list of suffixes used to build each generated job name.

.. note:: If you use a value in ``NAME`` that is not a string, like ``0_2``,
          it will be parsed first by the YAML parser, and that value will
          be converted to the string ``2``. To avoid issues like this, it is
          recommended to wrap such values in quotes, i.e. ``'0_2'``.

To generate the following jobs:

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101
          MEMBERS: '00'
          CHUNKSIZEUNIT: day
          CHUNKSIZE: '1'
          NUMCHUNKS: '2'
          CALENDAR: standard

        JOBS:
          POST_20:
            DEPENDENCIES:
              POST_20:
              SIM_20:
            FILE: POST.sh
            PROCESSORS: '20'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

          POST_40:
            DEPENDENCIES:
              POST_40:
              SIM_40:
            FILE: POST.sh
            PROCESSORS: '40'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

          POST_80:
            DEPENDENCIES:
              POST_80:
              SIM_80:
            FILE: POST.sh
            PROCESSORS: '80'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

          SIM_20:
            DEPENDENCIES:
              SIM_20-1:
            FILE: SIM.sh
            PROCESSORS: '20'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

          SIM_40:
            DEPENDENCIES:
              SIM_40-1:
            FILE: SIM.sh
            PROCESSORS: '40'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

          SIM_80:
            DEPENDENCIES:
              SIM_80-1:
            FILE: SIM.sh
            PROCESSORS: '80'
            RUNNING: chunk
            THREADS: '1'
            WALLCLOCK: 00:05

One can use now the following configuration:

.. tab-set-code::

    .. code-block:: yaml

        JOBS:
          SIM:
            FOR:
              NAME: [ 20,40,80 ]
              PROCESSORS: [ 20,40,80 ]
              THREADS: [ 1,1,1 ]
              DEPENDENCIES: [ SIM_20-1,SIM_40-1,SIM_80-1 ]
            FILE: SIM.sh
            RUNNING: chunk
            WALLCLOCK: '00:05'

          POST:
              FOR:
                NAME: [ 20,40,80 ]
                PROCESSORS: [ 20,40,80 ]
                THREADS: [ 1,1,1 ]
                DEPENDENCIES: [ SIM_20 POST_20,SIM_40 POST_40,SIM_80 POST_80 ]
              FILE: POST.sh
              RUNNING: chunk
              WALLCLOCK: '00:05'


.. warning:: The mutable parameters must be inside the ``FOR`` key.


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: for.png
    :name: for
    :figname: fig-for
    :width: 100%
    :align: center
    :caption: Example showing jobs generated with the FOR key.
    :alt: for


.. _workflow_examples:

Workflow examples:
------------------

Example 1: How to select a specific chunk
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. WARNING::
   This example illustrates the old select_chunk.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101
          MEMBERS: '00'
          CHUNKSIZEUNIT: day
          CHUNKSIZE: '10'
          NUMCHUNKS: '10'
          CALENDAR: standard

        JOBS:
          LOCAL_SETUP:
            FILE: LOCAL_SETUP.sh
            PLATFORM: LOCAL
            RUNNING: once
          REMOTE_SETUP:
            FILE: REMOTE_SETUP.sh
            DEPENDENCIES: LOCAL_SETUP
            WALLCLOCK: 00:05
            RUNNING: once
          INI:
            FILE: INI.sh
            DEPENDENCIES: REMOTE_SETUP
            RUNNING: member
            WALLCLOCK: 00:05
          SIM:
            FILE: templates/sim.tmpl.sh
            DEPENDENCIES:
              INI:
              SIM-1:
              POST-1:
                CHUNKS_FROM:
                  all:
                    chunks_to: 1
              CLEAN-5:
            RUNNING: chunk
            WALLCLOCK: 0:30
            PROCESSORS: 768
          POST:
            FILE: POST.sh
            DEPENDENCIES: SIM
            RUNNING: chunk
            WALLCLOCK: 00:05
          CLEAN:
            FILE: CLEAN.sh
            DEPENDENCIES: POST
            RUNNING: chunk
            WALLCLOCK: 00:05
          CLEAN_MEMBER:
            FILE: CLEAN_MEMBER.sh
            DEPENDENCIES: CLEAN
            RUNNING: member
            WALLCLOCK: 00:05
          CLEAN_EXPERIMENT:
            FILE: CLEAN_EXPERIMENT.sh
            DEPENDENCIES: CLEAN_MEMBER
            RUNNING: member
            WALLCLOCK: 00:05


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: select_chunks.png
    :name: select_chunks
    :figname: fig-select-chunks
    :width: 100%
    :align: center

Example 2: SKIPPABLE
~~~~~~~~~~~~~~~~~~~~

In this workflow you can see an illustrated example of ``SKIPPABLE`` parameter used in an dummy workflow.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101 19650101 19700101
          MEMBERS: fc0 fc1
          CHUNKSIZEUNIT: month
          SPLITSIZEUNIT: day
          CHUNKSIZE: 1
          SPLITSIZE: 1
          SPLITPOLICY: flexible
          NUMCHUNKS: 4
          CALENDAR: standard

        JOBS:
          SIM:
            FILE: sim.sh
            DEPENDENCIES: INI POST-1
            WALLCLOCK: 00:15
            RUNNING: chunk
            QUEUE: debug
            SKIPPABLE: TRUE

          POST:
            FILE: post.sh
            DEPENDENCIES: SIM
            WALLCLOCK: 00:05
            RUNNING: member


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: skip.png
    :name: skip
    :width: 100%
    :align: center
    :caption: Example showing the asim job starting only from chunk 3.
    :alt: skip_workflow

Example 3: Multiple start conditions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A dependency can accept several statuses. The ``FINISHED`` alias is useful when the child should run
once the parent has finished, regardless of the outcome (``COMPLETED``, ``SKIPPED`` or ``FAILED``
after its retries are exhausted).

In the workflow below ``CALC_STATS`` runs once ``IT`` completes and ``GET_FILES`` reaches any final
state (``COMPLETED``, ``SKIPPED`` or ``FAILED`` after its retries are exhausted):

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 2021102412
          MEMBERS: MONARCH SILAM CAMS
          CHUNKSIZEUNIT: month
          SPLITSIZEUNIT: day
          CHUNKSIZE: 1
          SPLITSIZE: 1
          SPLITPOLICY: flexible
          NUMCHUNKS: 1
          CALENDAR: standard

        JOBS:
         GET_FILES:
           FILE: templates/fail.sh
           RUNNING: chunk

         IT:
           FILE: templates/work.sh
           RUNNING: chunk
           QUEUE: debug

         CALC_STATS:
           FILE: templates/work.sh
           DEPENDENCIES:
             IT:
             GET_FILES:
               STATUS: FINISHED
           RUNNING: chunk
           SYNCHRONIZE: member


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: dashed.png
    :name: dashed
    :figname: fig-dashed
    :width: 100%
    :align: center
    :caption: Example showing a dependency with multiple start conditions.
    :alt: dashed_workflow

Example 4: Select a member
~~~~~~~~~~~~~~~~~~~~~~~~~~

In this workflow you can see an illustrated example of select member.
Using 4 members 1 datelist and 4 different job sections.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101
          MEMBERS: '00 01 02 03'
          CHUNKSIZE: 1
          NUMCHUNKS: 2
          CHUNKINI: ''
          CALENDAR: standard

        JOBS:
            SIM:
                RUNNING: chunk
                QUEUE: debug

            DA:
                DEPENDENCIES:
                    SIM:
                        members_from:
                            all:
                                members_to: 00,01,02
                RUNNING: chunk
                SYNCHRONIZE: member

            REDUCE:
                DEPENDENCIES: SIM
                RUNNING: member
                FREQUENCY: 4

            REDUCE_AN:
                FILE: templates/05b_sim.sh
                DEPENDENCIES: DA
                RUNNING: chunk
                SYNCHRONIZE: member


.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: select_members.png
    :name: select_members
    :figname: fig-select-members
    :width: 100%
    :align: center
    :caption: Example showing the asim job starting only from chunk 3.
    :alt: select_members

Example 5: Select startdates
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

``DATES_FROM`` selects which startdates of the child job a dependency applies to, and ``DATES_TO``
selects which startdates of the parent job it waits for.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: 19600101 19650101 19700101
          MEMBERS: "00"
          CHUNKSIZEUNIT: day
          CHUNKSIZE: '1'
          NUMCHUNKS: '2'
          CALENDAR: standard

        JOBS:
          SIM:
            SCRIPT: 'sleep 0'
            RUNNING: date

          POST:
            SCRIPT: 'sleep 0'
            RUNNING: date
            DEPENDENCIES:
              SIM:
                DATES_FROM:
                  '[19600101:19650101]':
                    DATES_TO: all

The rule covers the first two startdates, so ``POST`` at ``19600101`` and ``19650101`` waits for
all three ``SIM`` startdates. ``POST`` at ``19700101`` is not selected by the rule and keeps the
default dependency, meaning it waits for the ``SIM`` of its own startdate.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: select_startdates.png
    :name: select_startdates
    :figname: fig-select-startdates
    :width: 100%
    :align: center
    :caption: ``POST`` on the first two startdates waits for every ``SIM`` startdate.
    :alt: select_startdates

Example 6: Select a split
~~~~~~~~~~~~~~~~~~~~~~~~~

``SPLITS_FROM`` selects which child splits a rule applies to, and ``SPLITS_TO`` selects the parent
splits they wait for. Child splits that no rule selects keep the default link to all parent splits.

.. tab-set-code::

    .. code-block:: yaml

        EXPERIMENT:
          DATELIST: '19600101'
          MEMBERS: "00"
          CHUNKSIZEUNIT: month
          CHUNKSIZE: '4'
          NUMCHUNKS: '1'
          CALENDAR: standard

        JOBS:
          SIM:
            SCRIPT: 'sleep 0'
            RUNNING: chunk
            SPLITS: '4'

          POST:
            SCRIPT: 'sleep 0'
            RUNNING: chunk
            SPLITS: '4'
            DEPENDENCIES:
              SIM:
                SPLITS_FROM:
                  '[1:2]':
                    SPLITS_TO: '1'

``POST`` splits 1 and 2 wait for split 1 of ``SIM`` only. Splits 3 and 4 are outside the range, so
they wait for all four ``SIM`` splits.

.. autosubmitfigure::
    :command: create
    :args: -plt
    :expid: a000
    :type: png
    :figure: select_split.png
    :name: select_split
    :figname: fig-select-split
    :width: 100%
    :align: center
    :caption: The first two ``POST`` splits wait for a single ``SIM`` split.
    :alt: select_split

