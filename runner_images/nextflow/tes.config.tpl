// Turbine Nextflow runner — runtime TES configuration (auto-generated).
//
// This template is the single source of truth for the TES executor wiring.
// The runner entrypoint substitutes the {{...}} placeholders (and splices the
// optional __TES_AUTH__ lines and __AWS_CONFIG__ block) to produce the config
// passed to `nextflow run`.
//
// The `nf-ga4gh` plugin is declared here so that pipelines do NOT need to
// configure the TES executor themselves. Nextflow merges multiple `plugins {}`
// blocks, so a pipeline that already declares the plugin still works.

plugins {
    id '__NF_GA4GH_ID__'
}

// Spliced in by the entrypoint when NXF_S3_ENDPOINT is set — needed for
// nf-amazon to resolve an s3:// -work-dir (and any other s3:// references)
// against a non-AWS S3-compatible endpoint. Left empty otherwise.
__AWS_CONFIG__
process {
    executor = 'tes'
    // Default container for pipeline processes. Pipelines may override this
    // per-process; it is only a fallback for processes that do not set one.
    container = 'nextflow/bash'
}

tes {
    endpoint     = '{{TES_ENDPOINT}}'
    pollInterval = '{{TES_POLL_INTERVAL}}'
    // NOTE: the nf-ga4gh plugin reads this as an integer number of seconds
    // (`config.navigate('tes.timeout') as int`), so it must be a bare integer —
    // NOT a duration string like '10s'. The entrypoint normalizes TES_TIMEOUT
    // to an integer before substitution.
    timeout      = __TES_TIMEOUT__
    __TES_AUTH__
    // Spliced in by the entrypoint when TURBINE_RUN_ID is set — tags every
    // nested TES task the executor submits with the WES run id, so Turbine can
    // enumerate them (ListTasks tag filter) to build the run's task_logs.
    // Left empty otherwise.
    __TES_TAGS__
}
