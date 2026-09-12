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

// The file to checksum. A plain string — a local path (the runner entrypoint
// stages any remote `s3://` value to a local path before Nextflow runs).
params.file = null

process CHECKSUM {
    tag { "checksum" }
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
