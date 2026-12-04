"""Runtime fixes for running Toil's TES batch system inside the Turbine image.

Python imports ``sitecustomize`` automatically at startup when it is on the
path, so dropping this file into site-packages patches every ``toil-cwl-runner``
invocation in this image (manager and nested TES workers alike).

Two problems are solved here, both caused by the ``toil-batch-system-tes``
plugin making assumptions that do not hold in Turbine's setup:

1. ``applianceSelf()`` registry probe.
   The TES batch system calls ``applianceSelf()`` to pick the image its nested
   workers run from. ``applianceSelf()`` validates the image by fetching its
   manifest from the *public* registry (e.g. quay.io). Our runner image is built
   and tagged locally (``quay.io/calypr/turbine-toil:local``) and is not
   published, so that probe returns 401 and Toil aborts with
   ``ApplianceImageNotFound`` before the workflow starts.

   We replace the plugin's ``applianceSelf`` with one that returns
   ``TOIL_APPLIANCE_SELF`` verbatim (read lazily, so it tracks the per-task env).
   The image name is still well-formed, and Funnel runs the workers from the
   locally-tagged image, so skipping the remote existence check is safe here.

2. AWS credentials are not forwarded to nested workers.
   When the job store lives in object storage (``aws:...``), every nested TES
   worker calls ``resumeJobStore`` and needs the same ``AWS_*`` configuration
   the manager has (access key, secret, region, and the S3 endpoint URL that
   points at S2/MinIO). Toil populates the worker environment from its own
   curated ``self.environment`` (OMP_NUM_THREADS, TOIL_*, ...) and NOT from the
   manager's full ``os.environ``, so the ``AWS_*`` vars Turbine injects into the
   manager task never reach the workers -- the worker then dies with
   ``botocore.exceptions.NoCredentialsError``.

   We wrap ``TESBatchSystem.issueBatchJob`` to merge every ``AWS_*`` variable
   from the manager's ``os.environ`` into the per-job environment, so the
   workers can reach the same object store as the manager.
"""

import logging
import os

# Environment variables that must be copied from the manager into every nested
# TES worker so the worker can talk to the same S3-compatible object store.
# Matched by prefix so this also covers AWS_SESSION_TOKEN, AWS_PROFILE, etc.
_FORWARD_ENV_PREFIXES = ("AWS_",)


def _forwarded_env() -> dict:
    return {
        k: v
        for k, v in os.environ.items()
        if any(k.startswith(p) for p in _FORWARD_ENV_PREFIXES)
    }


def _patch() -> None:
    try:
        import toil_batch_system_tes.tes_batch_system as _tes_bs
    except Exception:
        # If the plugin is absent, leave Toil alone; nothing to patch.
        return

    try:

        def _appliance_self(*_args, **_kwargs):
            return os.environ["TOIL_APPLIANCE_SELF"]

        _tes_bs.applianceSelf = _appliance_self
    except Exception:
        pass

    try:
        cls = _tes_bs.TESBatchSystem
        _orig_issue = cls.issueBatchJob

        def _issue_batch_job(self, command, job_desc, job_environment=None):
            merged = _forwarded_env()
            if job_environment:
                merged.update(job_environment)
            return _orig_issue(self, command, job_desc, merged or None)

        cls.issueBatchJob = _issue_batch_job
    except Exception:
        # Same defensive fallback: if the plugin internals changed, the worker
        # simply will not receive the forwarded AWS_* vars.
        pass


# Toil's debug dump includes the TES password and bearer token. Suppress the
# full options dump while keeping the rest of the debug output.
logging.getLogger("toil.common").addFilter(
    lambda record: record.msg != "Loaded configuration: %s"
)

_patch()
