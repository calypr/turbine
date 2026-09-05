#!/usr/bin/env nextflow
/*
 * Minimal multi-process smoke pipeline for the Turbine Nextflow runner.
 *
 * Exercises:
 *  - a pipeline parameter (--params-file)
 *  - two sequentially dependent process steps (each dispatched as its own TES
 *    task by the nf-ga4gh executor)
 *  - a single emitted output file, written to the -outdir directory
 */
nextflow.enable.dsl = 2

params.name = "Turbine"

process SAY_HELLO {
    tag { "${params.name}" }
    input:
    val name
    output:
    path "greeting.txt", emit: out
    script:
    """
    echo "Hello, ${name}!" > greeting.txt
    """
}

process UPPER {
    input:
    path txt
    output:
    path "upper.txt", emit: out
    script:
    """
    tr '[:lower:]' '[:upper:]' < ${txt} > upper.txt
    """
}

workflow {
    S = SAY_HELLO(params.name)
    U = UPPER(S.out)
    U.out.collectFile()
}
