#!/usr/bin/env nextflow
/*
 * Checksum pipeline for the Turbine Nextflow runner.
 *
 * Exercises the exact path the real test wants: a single pipeline parameter
 * (`params.file`) that names the file to checksum. The runner entrypoint
 * stages any `s3://` value locally before Nextflow runs (see the entrypoint),
 * so by the time this workflow sees `params.file` it is a plain local path.
 *
 * NOTE: the input is bound via `channel.from(params.file)`, NOT a direct
 * `CHECKSUM(file: params.file)`. In Nextflow 25.10.0 a direct `path` input
 * bound from a config/param string fails with
 *   "Not a valid path value type: java.util.LinkedHashMap"
 * whereas the identical value wrapped in `channel.from(...)` binds correctly.
 * This is a DSL2 channel-binding requirement, not an S3 issue.
 *
 * The CHECKSUM process emits md5 / sha1 / sha256 digests of the input file.
 * Because the digest is a pure function of the (deterministically generated)
 * input bytes, the test can assert on the exact expected values.
 */
nextflow.enable.dsl = 2

// Publish the workflow's emitted artifacts into the runner's declared output
// dir. The Turbine Nextflow runner (v3) declares /turbine/outputs as the task's
// DIRECTORY output (NXF_OUT env) and Funnel uploads that directory to the run's
// s3:// output destination. Without publishDir the emitted files only live in
// the per-process TES work dir and never reach the declared output dir, so
// Funnel would upload an empty directory.

// In Nextflow DSL2, publishDir is a process directive, not a workflow block.
// The directive must be attached to the process that emits the artifacts.

// The file to checksum. A plain string — a LOCAL path. In the v3 model the
// pipeline and its input files are both materialized by Funnel into the
// workflow directory (WORKFLOW_URL) before the manager starts, so by the time
// this workflow sees params.file it is already a local path.
params.file = null

process CHECKSUM {
    tag { "checksum" }
    publishDir path: System.getenv('NXF_OUT') ?: '/turbine/outputs', mode: 'copy'

    input:
    path file
    output:
    path "checksums.md5",   emit: md5
    path "checksums.sha1",  emit: sha1
    path "checksums.sha256", emit: sha256
    script:
    """
    md5sum     ${file} > checksums.md5
    sha1sum    ${file} > checksums.sha1
    sha256sum  ${file} > checksums.sha256
    """
}

workflow {
    // Bind through a channel: a direct `CHECKSUM(file: params.file)` fails on
    // Nextflow 25.10.0 ("Not a valid path value type: LinkedHashMap").
    CHECKSUM(channel.from(params.file))
}
