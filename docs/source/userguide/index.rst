##########
User Guide
##########

This guide explains how to use Autosubmit to create, configure, run and manage
experiments. It is intended for users who want to set up their own workflows,
whether on a local machine or on remote HPC platforms.

The sections follow the typical life cycle of an experiment, from creating and
configuring it, through defining and running its workflow, to monitoring and
managing it. Advanced topics such as provenance, metrics and debugging are
covered at the end.

New to Autosubmit? Run a dummy experiment in the
:doc:`Getting started guide </qstartguide/index>` before defining your own workflow.

.. toctree::
   :maxdepth: 1
   :caption: Setting up an experiment

   /userguide/create/index
   /userguide/configure/index
   /userguide/expids

.. toctree::
   :maxdepth: 1
   :caption: Defining the workflow

   /userguide/defining_workflows/index
   /userguide/templates
   /userguide/variables
   /userguide/wrappers/index

.. toctree::
   :maxdepth: 1
   :caption: Running and managing

   /userguide/upgrading
   /userguide/run/index
   /userguide/retries/retries.rst
   /userguide/modifying_workflow/index
   /userguide/manage/index
   /userguide/locking

.. toctree::
   :maxdepth: 1
   :caption: Monitoring and output

   /userguide/monitor_and_check/index
   /userguide/debug/index
   /userguide/log_operations
   /userguide/user_metrics/index
   /userguide/performance/index

.. toctree::
   :maxdepth: 1
   :caption: Configuration and provenance

   /userguide/set_and_share_the_configuration/index
   /userguide/configure/develop_a_project
   /userguide/user_mapping
   /userguide/provenance
   /userguide/traceability

Tutorials (How to)
------------------

Step-by-step guides for common tasks:

* :doc:`create/index`

* :doc:`configure/index`

* :ref:`run_modes`

* :ref:`workflow_recovery`

* :ref:`autoStatistics`

* :ref:`archive`

* :ref:`advanced_features`

