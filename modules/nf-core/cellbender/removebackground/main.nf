process CELLBENDER_REMOVEBACKGROUND {
    tag "$meta.id"
    label 'process_medium'
    label 'process_gpu'

    conda "${moduleDir}/environment.yml"
    container "${ task.ext.use_gpu ? 'us.gcr.io/broad-dsde-methods/cellbender:0.3.2' :
        workflow.containerEngine in ['singularity', 'apptainer'] && !task.ext.singularity_pull_docker_container ?
        'https://community-cr-prod.seqera.io/docker/registry/v2/blobs/sha256/eb/ebcf140f995f79fcad5c17783622e000550ff6f171771f9fc4233484ee6f63cf/data':
        'community.wave.seqera.io/library/cellbender_webcolors:156d413fdfc16cdb' }"

    input:
    // cellranger_metrics: Cell Ranger's metrics_summary.csv for this library,
    // or [] for aligners without one (see the script block). Fork patch.
    tuple val(meta), path(h5ad), path(cellranger_metrics)

    output:
    tuple val(meta), path("${prefix}.h5")               , emit: h5
    tuple val(meta), path("${prefix}_filtered.h5")      , emit: filtered_h5
    tuple val(meta), path("${prefix}_posterior.h5")     , emit: posterior_h5
    tuple val(meta), path("${prefix}_cell_barcodes.csv"), emit: barcodes
    tuple val(meta), path("${prefix}_metrics.csv")      , emit: metrics
    tuple val(meta), path("${prefix}_report.html")      , emit: report, optional: true
    tuple val(meta), path("${prefix}.pdf")              , emit: pdf
    tuple val(meta), path("${prefix}.log")              , emit: log
    tuple val(meta), path("ckpt.tar.gz")                , emit: checkpoint
    tuple val("${task.process}"), val('cellbender'), eval('cellbender --version'), emit: versions_cellbender, topic: versions

    when:
        task.ext.when == null || task.ext.when
    script:
        prefix = task.ext.prefix ?: "${meta.id}"
        args = task.ext.args ?: ""
        use_gpu = task.ext.use_gpu ? "--cuda" : ""
        // --estimator-multiple-cpu parallelises the MCKP estimator across a
        // ProcessPoolExecutor, which can deadlock indefinitely on larger inputs:
        // the pool repeatedly pickles large COO sparse matrices to spawned
        // workers, and under that pressure the run hangs at "Computing the
        // output in asynchronous chunks in parallel..." with no error, workers
        // blocked on IPC. See broadinstitute/CellBender#362. Previously this
        // flag was passed unconditionally with no way to disable it, so an
        // affected sample could not be completed at any walltime. Now opt-in.
        estimator_multiple_cpu = task.ext.estimator_multiple_cpu ? "--estimator-multiple-cpu" : ""
        // Cell Ranger's cell estimate as CellBender's prior, mirroring
        // DCD.umass_kent.2025 R/processing_tenx.R run_cellbender_library():
        // --expected-cells = Cell Ranger's estimate, one rule for every library.
        // The droplet window (--total-droplets-included) is left to CellBender:
        // DCD's 3x-expected window gave GSE324668 SRX32451795 (GEM-X snRNA, empty
        // prior 4 UMI) an 82,065-droplet window ending at 4 UMI, below
        // CellBender's 5-UMI low-count threshold, so it had no empties and
        // crashed (ZeroDivisionError). CellBender's own window ran on all 114
        // wave-1 libraries. (User, 2026-12-17; haemProcessR ADR-0034.) Upstream passed neither, so
        // CellBender picked its own prior from the barcode-rank curve and could
        // call empty droplets cells: GSE343640 SRX34779705 had 8,560 Cell
        // Ranger cells, a CellBender expected_cells of 33,149, and 66,340 cells
        // found with 684 empties (99% of analysed droplets called cells).
        //
        // The value is read from the metrics file WHEN THE TASK RUNS, and a
        // missing or ambiguous value fails the task. DCD's first version fell
        // back to 3,000 expected / 9,000 droplets when the file was absent and
        // so truncated every library above ~9,000 cells; there is no fallback.
        //
        // Accepts both Cell Ranger layouts: count's one-row metrics_summary.csv
        // ("Estimated Number of Cells"), and multi's long per_sample_outs file,
        // where the PARENT GEX library's estimate is the row Category=Library,
        // Library Type=Gene Expression, Grouped By=Physical library ID, named
        // "Estimated number of cells" or "Cells" depending on the Cell Ranger
        // release. No metrics file ([]) means a non-Cell-Ranger aligner: no
        // prior, as upstream. The workflow fails a Cell Ranger library that
        // arrives without one, so that case cannot reach here silently.
        cellranger_prior = cellranger_metrics ? """\
        EXP=\$(python - ${cellranger_metrics} <<'PYEOF'
        import csv, sys
        rows = list(csv.reader(open(sys.argv[1])))
        hdr = rows[0]
        if 'Estimated Number of Cells' in hdr:
            vals = [r[hdr.index('Estimated Number of Cells')] for r in rows[1:]]
        else:
            ix = {k: hdr.index(k) for k in ('Category', 'Library Type', 'Grouped By', 'Metric Name', 'Metric Value')}
            vals = [r[ix['Metric Value']] for r in rows[1:]
                    if r[ix['Category']] == 'Library' and r[ix['Library Type']] == 'Gene Expression'
                    and r[ix['Grouped By']] == 'Physical library ID'
                    and r[ix['Metric Name']] in ('Estimated number of cells', 'Cells')]
        if len(vals) != 1:
            sys.exit('%s: expected one Cell Ranger cell estimate, found %d' % (sys.argv[1], len(vals)))
        n = int(vals[0].replace(',', ''))
        if n <= 0:
            sys.exit('%s: Cell Ranger cell estimate is %d' % (sys.argv[1], n))
        print(n)
        PYEOF
        )
        echo "CellBender ${meta.id}: expected_cells=\$EXP (Cell Ranger ${cellranger_metrics}, read at run time); droplet window chosen by CellBender" >&2
        """ : ""
        expected_cells = cellranger_metrics ? "--expected-cells \$EXP" : ""
        """
        ${cellranger_prior}
        TMPDIR=. cellbender remove-background \
            ${args} \
            --cpu-threads ${task.cpus} \
            ${estimator_multiple_cpu} \
            ${use_gpu} \
            ${expected_cells} \
            --input ${h5ad} \
            --output ${prefix}.h5
        """

    stub:
        prefix = task.ext.prefix ?: "${meta.id}"
        """
        touch "${prefix}.h5"
        touch "${prefix}_filtered.h5"
        touch "${prefix}_posterior.h5"
        touch "${prefix}_cell_barcodes.csv"
        touch "${prefix}_metrics.csv"
        touch "${prefix}_report.html"
        touch "${prefix}.pdf"
        touch "${prefix}.log"
        echo "" | gzip > ckpt.tar.gz
        """
}
