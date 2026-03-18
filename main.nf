#!/usr/bin/env nextflow
/*
 * viralflow_proxy — workflow registrado no MacWorp.
 * Recebe os parâmetros do usuário via interface MacWorp,
 * chama a API do ViralFlow via HTTP e aguarda os resultados
 * serem gravados diretamente na pasta do projeto (NFS).
 */

nextflow.enable.dsl = 2

// ── Parâmetros — espelham o workflow_definition.json ──────────────────

// Entrada / Saída
params.inDir              = ""
params.outDir             = ""

// Vírus
params.virus              = "sars-cov2"
params.refGenomeCode      = "null"
params.referenceGFF       = "null"
params.referenceGenome    = "null"

// Análise
params.runSnpEff          = "true"
params.writeMappedReads   = "true"
params.dedup              = "false"

// Qualidade e filtragem
params.minLen             = 75
params.depth              = 25
params.minDpIntrahost     = 100
params.trimLen            = 0
params.ndedup             = 3
params.nextflowSimCalls   = 0

// Recursos computacionais
params.fastp_threads      = 1
params.bwa_threads        = 1
params.mafft_threads      = 1

// API do ViralFlow (estáticos — não aparecem na UI)
params.viralflowUrl       = "http://localhost:8001"
params.viralflowApiKey    = "change-me-in-production"


// ── Processo principal ─────────────────────────────────────────────────
process submitToViralFlow {

    output:
        path "viralflow_job.json"

    script:
    // Converte string "true"/"false" → Python True/False
    def pySnpEff   = (params.runSnpEff        == "true") ? "True" : "False"
    def pyMapped   = (params.writeMappedReads  == "true") ? "True" : "False"
    def pyDedup    = (params.dedup             == "true") ? "True" : "False"

    """
    #!/usr/bin/env python3
    import json, time, sys, urllib.request, urllib.error

    API_URL = "${params.viralflowUrl}"
    API_KEY = "${params.viralflowApiKey}"
    IN_DIR  = "${params.inDir}"
    OUT_DIR = "${params.outDir}"

    HEADERS = {
        "Content-Type": "application/json",
        "X-Api-Key": API_KEY,
    }

    def api(method, path, body=None):
        url  = API_URL + path
        data = json.dumps(body).encode() if body else None
        req  = urllib.request.Request(url, data=data, headers=HEADERS, method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            print(f"[ERROR] {method} {path} -> HTTP {e.code}: {e.read().decode()}", flush=True)
            sys.exit(1)
        except Exception as e:
            print(f"[ERROR] {method} {path} -> {e}", flush=True)
            sys.exit(1)

    # 1. Submete o job
    print("[ViralFlow] Submetendo job...", flush=True)
    payload = {
        "macworp_project_id":  "macworp",
        "macworp_run_id":      "run",
        "in_dir":              IN_DIR,
        "out_dir":             OUT_DIR,
        "virus":               "${params.virus}",
        "depth":               ${params.depth},
        "min_len":             ${params.minLen},
        "run_snpeff":          ${pySnpEff},
        "write_mapped_reads":  ${pyMapped},
        "min_dp_intrahost":    ${params.minDpIntrahost},
        "extra_params": {
            "dedup":             ${pyDedup},
            "trimLen":           ${params.trimLen},
            "ndedup":            ${params.ndedup},
            "nextflowSimCalls":  ${params.nextflowSimCalls},
            "fastp_threads":     ${params.fastp_threads},
            "bwa_threads":       ${params.bwa_threads},
            "mafft_threads":     ${params.mafft_threads},
            "refGenomeCode":     "${params.refGenomeCode}",
            "referenceGFF":      "${params.referenceGFF}",
            "referenceGenome":   "${params.referenceGenome}",
        }
    }
    resp   = api("POST", "/jobs", payload)
    job_id = resp["job_id"]
    print(f"[ViralFlow] Job criado: {job_id}", flush=True)

    # 2. Polling ate concluir
    poll_interval = 20
    max_attempts  = 360
    last_status   = None

    for attempt in range(max_attempts):
        time.sleep(poll_interval)
        s      = api("GET", f"/jobs/{job_id}")
        status = s["status"]

        if status != last_status:
            msg = s.get("progress_message") or ""
            print(f"[ViralFlow] [{attempt+1}] Status: {status}  {msg}", flush=True)
            last_status = status

        if status == "completed":
            break
        elif status in ("failed", "cancelled"):
            result = api("GET", f"/jobs/{job_id}/results")
            log    = (result.get("nextflow_log") or "")[-2000:]
            err    = result.get("error_message") or "sem detalhes"
            print(f"[ERROR] Job terminou com '{status}': {err}", flush=True)
            print(f"[LOG]\\n{log}", flush=True)
            sys.exit(1)
    else:
        print(f"[ERROR] Timeout: job {job_id} nao concluiu", flush=True)
        sys.exit(1)

    # 3. Resultados
    result = api("GET", f"/jobs/{job_id}/results")
    dur    = result.get("duration_seconds") or 0
    files  = result.get("output_files") or []

    print(f"[ViralFlow] Concluido em {dur:.1f}s | {len(files)} arquivos:", flush=True)
    for f in files:
        print(f"  - {f['name']}  ({f.get('size_bytes','?')} bytes)  {f.get('description','')}", flush=True)

    # 4. Salva resumo para MacWorp renderizar
    with open("viralflow_job.json", "w") as fh:
        json.dump(result, fh, indent=2, default=str)

    print(f"[ViralFlow] Resultados em: {OUT_DIR}", flush=True)
    """
}


// ── Workflow ───────────────────────────────────────────────────────────
workflow {
    if (!params.inDir)  error "Parametro --inDir e obrigatorio."
    if (!params.outDir) error "Parametro --outDir e obrigatorio."

    submitToViralFlow()
}
