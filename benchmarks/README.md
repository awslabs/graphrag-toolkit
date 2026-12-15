# Benchmarking Guide

This guide explains how to run benchmarks for the graphrag-toolkit across all four datasets (CUAD, ConcurrentQA, WikiHow, PGA) and multiple retriever configurations.

## Overview

The benchmarking pipeline has up to four stages:

1. **Extract** — Extract propositions and topics from raw documents using LLM-based extraction (optional if pre-extracted data is available)
2. **Build** — Build graph and vector stores from extracted chunks
3. **Query** — Query the graph with QA pairs and collect responses
4. **Evaluate** — Score responses using LLM-as-judge (correctness and IDK metrics)

## Prerequisites

- AWS account with permissions for CloudFormation, SageMaker, Neptune, OpenSearch, Bedrock, and S3
- AWS CLI configured with appropriate credentials
- A clone of the graphrag-toolkit repository
- An S3 bucket for test assets and results
- Pre-extracted data uploaded to S3 (or raw documents if running extraction)

## Configuration

Benchmarks are deployed using `integration-tests/build-tests.sh`. Create a `.env` file in the `integration-tests/` directory:

```bash
cd integration-tests
cp env.template .env
# Edit .env with your bucket name, region, and benchmark preferences
```

See `integration-tests/env.template` for the full list of configuration variables. `build-tests.sh` sources `.env` before it parses flags. A variable set in `.env` replaces the one exported in your shell, and a `--flag` replaces both. Settings with no flag, such as the three batch settings below, can only be changed in `.env`; the launch summary prints the values the run will use. Key benchmark variables:

- `BENCHMARK_DATA_S3_URI` — S3 URI containing your benchmark datasets
- `BENCHMARK_DATA_DIR` — Local directory with benchmark data (alternative to S3)
- `BENCHMARK_QA_LIMIT` — Limit QA pairs for quick prototype runs
- `BENCHMARK_EXTRACT_DOC_LIMIT` — Cap the number of source documents extracted, by the `batch_extract.py` tests and by the benchmark extract and build steps (only the first N docs are extracted, and the counts those steps assert drop to match); lets one corpus be run at several sizes
- `BENCHMARK_IS_PROTOTYPE` — Use prototype (small) datasets. The CUAD, WikiHow and PGA extract benchmarks have no prototype data and ignore it; set `BENCHMARK_EXTRACT_DOC_LIMIT` for a small extract run
- `BENCHMARK_DOC_STORE` — Where extracted documents are staged between extract and build: `file` (default) or `s3`
- `BENCHMARK_S3_JSONL` — With `BENCHMARK_DOC_STORE=s3`, store one JSONL object per source document instead of one per chunk
- `EXTRACTION_NUM_THREADS_PER_WORKER` — Threads each extraction worker runs, default 4. It sets LLM concurrency and the S3 upload pool size, so it is the knob a throughput sweep varies. No integration test pins it, so a high value also raises Bedrock concurrency for any other suite the same run executes
- `BENCHMARK_MAX_BATCH_SIZE` — Most records in one Bedrock batch job for the extract benchmarks, from 100 to 50000, default 40000. It is not `EXTRACTION_BATCH_SIZE`, which counts documents per extraction group. Use it to vary job size across runs, for example 25000 to match the `BatchConfig` default
- `BENCHMARK_MAX_NUM_CONCURRENT_BATCHES` — Size of each worker's batch job pool for the extract benchmarks, at least 1, default 1. Auto-tuning ignores it: with `BENCHMARK_AUTO_TUNE=true`, `EXTRACTION_NUM_WORKERS` sets how many jobs run at once, capped at the notebook's CPU count (4 on `ml.m5.xlarge`)
- `BENCHMARK_AUTO_TUNE` — Turn on `BatchConfig.auto_tune` for the extract benchmarks, default false. Use it to compare auto-tuned job sizing with the fixed `EXTRACTION_BATCH_SIZE` path. Auto-tuning does not follow a run plan, so a batch run that sets it with `BENCHMARK_RESTARTS` is refused. A batch run records the three batch settings in its outputs, plus `num_workers`, the worker count after the CPU cap
- `BENCHMARK_RESTARTS` — Interrupt extraction this many times and restart it under the same run id, or `every-document` for one interruption per document. Needs `BENCHMARK_DOC_STORE=s3`, since a restart reads the collection it is resuming, and is refused with `BENCHMARK_S3_JSONL`, since a JSONL collection keeps its node ids where the listing a resume reads cannot see them, and with `BENCHMARK_AUTO_TUNE=true` on a batch run. Unset is a single uninterrupted run, the baseline the restart profiles are compared against. The results carry `first_run_seconds`, `restart_seconds` and `documents_staged_per_run`

Two things to know before quoting restart numbers:

- **Pair `every-document` with `BENCHMARK_EXTRACT_DOC_LIMIT`.** Every run rebuilds its staging handler, which reads the manifest and lists a collection that keeps growing, so the listing work alone grows with the square of the document count. On the full NTSB corpus `every-document` is 1,103 runs. Measure the per-restart overhead at 100 documents and multiply it out before committing to a larger slice.
- **An interruption is cheaper than a crash.** The run is stopped by raising inside the staging generator, and tearing that down runs the uploader's `ThreadPoolExecutor.__exit__`, which waits for the chunk uploads already in flight. A process killed outright does not. Restart timings are therefore slightly optimistic against a real crash.
- `EXISTING_VPC_ID` / `EXISTING_SUBNET_IDS` — Reuse an existing VPC to avoid quota limits

## S3 Data Layout

When using `BENCHMARK_DATA_S3_URI`, the benchmark data must follow this structure:

```
s3://<BUCKET>/benchmark-data/
├── cuad/
│   ├── qa.json                          # QA pairs (questions + ground-truth answers)
│   ├── documents/                       # Raw documents (only needed for extraction)
│   └── extracted/
│       └── 2026-02-17/                  # Pre-extracted chunks (collection_id)
│           ├── doc-001.json
│           ├── doc-002.json
│           └── ...
├── concurrentqa/
│   ├── qa.json                          # QA pairs
│   ├── documents/                       # Raw documents (only needed for extraction)
│   └── extracted/
│       └── 20260513-174224/             # Pre-extracted chunks (collection_id)
│           ├── doc-001.json
│           ├── doc-002.json
│           └── ...
├── wikihow/
│   ├── qa.json                          # QA pairs (300 questions)
│   ├── documents/                       # Raw documents (5,000 .txt files)
│   └── extracted/                       # Created by extraction step
│       └── wikihow/                     # collection_id defaults to dataset name
│           └── ...
└── pga/
    ├── pga_bio.json                     # QA pairs (biographical questions)
    ├── pga_stat.json                    # QA pairs (statistical questions)
    ├── documents/                       # Raw documents (507 .txt files)
    └── extracted/
        └── pga/                         # Pre-extracted chunks
            └── ...
```

## Running Benchmarks

### CUAD (Build → Query → Evaluate)

CUAD is a contract understanding dataset with 510 documents and 500 QA pairs. Pre-extracted data is used by default.

`benchmark_extract.CuadBenchmarkExtract` is a standalone extraction measurement. It writes to `cuad/extracted/` (or the S3 doc store with `BENCHMARK_DOC_STORE=s3`), but `CuadBenchmarkBuild` reads the pinned `extracted/2026-02-17` snapshot, so a build after it does not use the new extraction.

```bash
cd integration-tests
source .env

export STACK_PREFIX=cuad
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test "benchmark_build.CuadBenchmarkBuild benchmark_query.CuadBenchmarkQuery benchmark_evaluate.CuadBenchmarkEvaluate"
```

**Resource requirements:**
- Notebook: `ml.m5.xlarge` (16GB) — sufficient for 510 documents
- Neptune: `db.r8g.2xlarge`

### ConcurrentQA (Build → Query → Evaluate)

ConcurrentQA is a larger dataset with 13,501 documents and 400 QA pairs.

```bash
cd integration-tests
source .env

export STACK_PREFIX=cqa
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --notebook-instance-type ml.m5.4xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test "benchmark_build.ConcurrentQaBenchmarkBuild benchmark_query.ConcurrentQaBenchmarkQuery benchmark_evaluate.ConcurrentQaBenchmarkEvaluate"
```

**Resource requirements:**
- Notebook: `ml.m5.4xlarge` (64GB) — required for 13,501 documents
- Neptune: `db.r8g.2xlarge`

### ConcurrentQA with Extraction

If you need to extract from raw documents first (e.g., first-time setup or re-extraction with a different model):

```bash
cd integration-tests
source .env

export STACK_PREFIX=cqa
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --notebook-instance-type ml.m5.4xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test "benchmark_extract.ConcurrentQaBenchmarkExtract benchmark_build.ConcurrentQaBenchmarkBuild benchmark_query.ConcurrentQaBenchmarkQuery benchmark_evaluate.ConcurrentQaBenchmarkEvaluate"
```

Extraction uses Bedrock batch inference for large datasets. The following environment variables are set automatically by the stack:
- `BATCH_INFERENCE_ROLE` — IAM role for batch inference jobs
- `S3_RESULTS_BUCKET` / `S3_RESULTS_PREFIX` — S3 location for batch job I/O
- `AWS_REGION_NAME` — Region for Bedrock API calls

### WikiHow (Extract → Build → Query → Evaluate)

WikiHow is a how-to instructional dataset with 5,000 documents and 300 QA pairs. Since there is no pre-extracted data, the full pipeline including extraction is required.

```bash
cd integration-tests
source .env

export STACK_PREFIX=wiki
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --notebook-instance-type ml.m5.4xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test "benchmark_extract.WikihowBenchmarkExtract benchmark_build.WikihowBenchmarkBuild benchmark_query.WikihowBenchmarkQuery benchmark_evaluate.WikihowBenchmarkEvaluate"
```

Or using the test file:

```bash
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --notebook-instance-type ml.m5.4xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test-file benchmarks/datasets/benchmark.wikihow
```

**Resource requirements:**
- Notebook: `ml.m5.4xlarge` (64GB) — recommended for 5,000 documents with extraction
- Neptune: `db.r8g.2xlarge`

### PGA (Build → Query → Evaluate)

PGA is a sports statistics dataset with 507 documents and 400 QA pairs (split across biographical and statistical questions). Pre-extracted data is used by default.

```bash
cd integration-tests
source .env

export STACK_PREFIX=pga
sh build-tests.sh \
  --neptune-instance-type db.r8g.2xlarge \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --test "benchmark_build.PgaBenchmarkBuild benchmark_query.PgaBenchmarkQuery benchmark_evaluate.PgaBenchmarkEvaluate"
```

**Resource requirements:**
- Notebook: `ml.m5.xlarge` (16GB) — sufficient for 507 documents
- Neptune: `db.r8g.2xlarge`

### BYOKG KGQA (WebQSP, CWQ, CronQuestions, MedQA)

BYOKG works on an existing knowledge graph, not a lexical graph built from documents, so
it has its own suite on four KGQA datasets that ship with their KGs. There is no extract
or build step: each test downloads its question and graph files from
`BYOKG_DATA_S3_URI`, loads the graph in memory (`LocalKGStore`), and scores BYOKG with
whole-token exact-match Hit (H@2 for MedQA: the first KG answer plus the LLM's own first
answer). The stack's graph and vector stores are provisioned but not used.

The data prefix must be in `BUCKET_NAME`: the notebook role's S3 access is scoped to
that bucket, so a prefix anywhere else fails with AccessDenied. The response LLM is
`TEST_RESPONSE_LLM`.

```bash
cd integration-tests
source .env

export STACK_PREFIX=byokg
sh build-tests.sh \
  --env-type neptune-graph \
  --notebook-instance-type ml.m5.4xlarge \
  --byokg-data-s3-uri s3://my-benchmarking-bucket/byokg-data/ \
  --test-file benchmark.byokg-kgqa
```

The suite runs its four datasets one after another on one notebook. To run them in parallel, launch one stack per dataset with a distinct
`STACK_PREFIX` and `--test benchmark_byokg_kgqa.<Dataset>ByokgKgqa`
(`Medqa`, `Cronquestions`, `Webqsp`, `Cwq`), one `build-tests.sh` call at a time —
calls share the local `temp/` and `target/` directories.

To sample, set `BYOKG_WEBQSP_LIMIT` and `BYOKG_CWQ_LIMIT` in `.env` (e.g. `500`): each takes
a seeded random subset of that dataset only, so MedQA (236) and CronQuestions (600) still
run in full, matching their references. `BYOKG_CRONQUESTIONS_LIMIT` and
`BYOKG_MEDQA_LIMIT` exist too. Avoid `--benchmark-qa-limit` for this suite: it is the
harness-wide limit and samples every dataset in the run, CronQuestions included.
`aggregate.json` records `n_questions` and `n_available`, so a sampled run is visible.

Optional `.env` settings: `BYOKG_KGQA_RUNS` (repeats per setting, default 3),
`BYOKG_SINGLE_BEST_MATCH` (`off`/`on`/`both`, default `both`), `BYOKG_MAX_ITERATIONS`
(default 2). `build-tests.sh` sources `.env` after the shell environment, so values set
there override inline ones. Results land under `benchmark-results/byokg-kgqa/<dataset>/`:
`aggregate.json` (mean/min/max/spread per setting, with published reference scores)
and per run `predictions.jsonl`, `summary.json`, `showcase_candidates.jsonl` — questions
BYOKG answered from the graph that the LLM alone got wrong and that need multi-hop,
multi-entity or temporal reasoning.

**Resource requirements:**
- Notebook: `ml.m5.4xlarge` (64GB) for WebQSP and CWQ — parsing the CWQ questions file
  peaks at ~7.2 GB; `ml.m5.xlarge` is enough for MedQA and CronQuestions
- Disk: the default 5 GB notebook volume fits all four datasets (~2.2 GB) because only
  the question and graph files are fetched — with text retrieval and embedding linking
  (below) off. With either on, add the embedding cache per dataset (~0.65 GB CronQuestions, ~1.2 GB
  CWQ, ~1.35 GB WebQSP; up to twice that while the first stack builds it, since chunk
  checkpoints are kept until the table is written), so run one stack per dataset

**Optional retrieval changes.** All off by default, so a run reproduces the library
defaults; turn them on in `.env` to measure them, one stack per arm:

- `BYOKG_TEXT_RETRIEVAL=true` — adds text-based triplet retrieval (`TextTripletRetriever`,
  top `BYOKG_TEXT_TOPK`, default 10) alongside agentic retrieval.
- `BYOKG_TEXT_LEXICAL=true` — with text retrieval on, also ranks triplets by BM25 and fuses
  the two rankings (`TextTripletRetriever(lexical=True)`), for exact names and years.
- `BYOKG_EMBEDDING_LINKING=true` — links entities by embedding as well as fuzzy matching
  (`HybridEntityMatcher`).
- `BYOKG_KEEP_VERBATIM_NAMES=true` — when the fuzzy length filter leaves a mention with no
  candidate, as with a line listing several entities, links the node names written in it
  word for word (`FuzzyStringIndex(keep_verbatim_names=True)`). Draft answers too.
- `BYOKG_SPLIT_ENTITY_LINES=true` — also links each part of an extracted line that lists
  several entities (`KGLinker(split_entity_lines=True)`).

The last two need no embeddings. Text retrieval and embedding linking embed the graph's
node names and relation labels once with `BYOKG_EMBED_MODEL`
(default `cohere.embed-english-v3`). The stack's notebook role may only invoke
`cohere.embed-english-v3`, in the stack's region, so another model needs an IAM change.
The vectors are cached under `<BYOKG_DATA_S3_URI>/embeddings/<graph-hash>-<model>/`: the
first stack computes and uploads them (CronQuestions is ~1.8K embedding calls), later
stacks and `--s3-data` local runs download them. A cache that no longer matches the graph
or model (e.g. after a change to which nodes are embedded) fails the run rather than being
reused; delete that prefix to rebuild it. Every flag, `BYOKG_TEXT_TOPK` and the model
enter the resume fingerprint, so an arm never reuses another arm's runs. Each run also reports
`seed_recall`: the share of a question's gold topic entities among the nodes BYOKG linked
(not computed for MedQA, which has none).

**Optional traversal steps.** `BYOKG_TRAVERSAL_STEPS` (default: the library's 3) sets how
many exploration steps the agentic retriever takes per round; `BYOKG_MAX_ITERATIONS` sets the
rounds. Both enter the resume fingerprint, so give each setting of a sweep its own stack or
`--out`. Each record lists, per round, the steps taken, whether it ended on FINISH, and
whether entities were left to explore; `exploration_capped` in `summary.json` is the share
of questions where a round used every step with entities still to explore, so more steps
might have helped.

**Token usage and failed calls.** Every Bedrock Converse call's tokens are recorded, per
question for the KG path (`llm_tokens`) and the no-KG answer (`vanilla_llm_tokens`), with
per-run means and totals in `summary.json`. Embedding calls are not counted. A model call
that never succeeds within the generator's retries now errors the question: the generator
returns failure text instead of raising, which used to be scored as an answer.

**Optional answer selection.** Off by default. `BYOKG_ANSWER_SELECTION=true` reranks the
retrieved context against the question (`ContextSelector` with the BGE reranker, on GPU
if there is one), keeps the top `BYOKG_CONTEXT_MAX_LINES` lines (default 20) plus up to as many
lines chained to them through opaque ids, and answers with the `generate-response-qa-grounded`
prompt. The LLM-only answer keeps the default prompt. Both settings enter the resume
fingerprint. `answer_in_context` and `context_chars_median` are measured on the pruned
context, so they show what pruning cost; `answer_in_retrieved_context` and
`retrieved_context_lines` are measured before it, so a miss shows whether retrieval never
found the answer or selection dropped it. Replayed on recorded CWQ and WebQSP contexts
(scored with the same BGE reranker), 20 lines plus at most 20 chained ones lost the answer
for 2.2 and 0.8 points of questions, cut the median context by 18% and 9%, and never
returned more than 40 lines where the full context reached 237.

**LLM + graph-query baseline.** `BYOKG_GRAPH_QUERY_AGENT=true` replaces BYOKG with an LLM
that answers by querying the graph in Neptune through the official
[Amazon Neptune MCP server](https://github.com/awslabs/mcp/tree/main/src/amazon-neptune-mcp-server),
run with `uvx` (pinned to 1.1.1; for a local run, `pip install uv`). It gets the question and the schema BYOKG's KG-Linker gets,
the same model, Converse API, output cap and throttling retries, and up to
`BYOKG_AGENT_MAX_CALLS` model calls (default 15, BYOKG's ceiling at its defaults), and
answers in BYOKG's `<answers>` format, so both arms are scored the same way, with the same
no-KG answer beside them. The run is one setting
(`graph-query-agent`); turn off the BYOKG options above for it.

The dataset's graph is exported to openCypher CSV under `<BYOKG_DATA_S3_URI>/neptune/` (once
per graph file) and loaded with `CALL neptune.load` into the stack's own Neptune Analytics
graph, or the one `BYOKG_NEPTUNE_GRAPH` names. A marker node records the load, so a rerun
reuses it. A graph holding anything else is refused rather than cleared, so **run one
dataset per stack** (`--test benchmark_byokg_kgqa.<Dataset>ByokgKgqa`). CronQuestions'
relations are loaded without their year suffix, with `start_year`/`end_year`/`qualifier`
properties, matching the schema BYOKG gives the model. The MCP server runs whatever query it
is sent, so the harness rejects any query with a write or procedure clause, and fails the
run if the graph's node or edge count changed. A query that outruns the server's 60 s read
timeout is not resent; the model is told it timed out, and the harness cancels it on the
graph if the notebook role may (`neptune-graph:ListQueries` and `CancelQuery`; otherwise it
holds a graph worker until the graph's own query timeout). The stack's templates grant neither,
so on stack runs the cancel is off and the harness only logs a warning; add both to the
notebook role's Neptune Analytics policy to turn it on. A load that stopped partway leaves the
graph neither empty nor marked, so every rerun is refused until you reset the graph. Note that the stack's graph has a public
endpoint (IAM-authenticated). For a private one, the notebook needs a VPC and the graph a
private endpoint.

**Expected runtime and cost.** Questions run one at a time, and each runs once per
`single_best_match` setting per repeat — 6 times with the defaults. Measured with Claude
Haiku 4.5 (`TEST_RESPONSE_LLM=us.anthropic.claude-haiku-4-5-20251001-v1:0`): wall clock
is median KG-path latency × question-runs (the no-KG call adds a little on top); call
counts include the no-KG call. The stack defaults `TEST_RESPONSE_LLM` to Sonnet 4.6, which
will differ in both time and cost.

| Dataset | Questions | Question-runs | Wall clock | Bedrock calls |
|---|---|---|---|---|
| MedQA | 236 | 1,416 | ~12 h | ~18k |
| CronQuestions | 600 | 3,600 | ~13 h | ~34k |
| WebQSP | 500 (`BYOKG_WEBQSP_LIMIT=500`) | 3,000 | ~33 h | ~32k |
| CWQ | 500 (`BYOKG_CWQ_LIMIT=500`) | 3,000 | ~33 h | ~38k |

Slow questions have long tails (WebQSP p95 is ~140 s), so allow headroom. Unsampled, CWQ
(3,531 Q) is ~21k question-runs — over 200 hours — which is why WebQSP and CWQ are
sampled. For a quick check, use `BYOKG_KGQA_RUNS=1` with a small `--benchmark-qa-limit`
(here sampling every dataset is the point).

**Resume.** A run whose `summary.json` already exists is reused only if its fingerprint
matches: same question IDs, setting, iterations, inference config, and content hashes of
byokg-rag, this benchmark's code and the data files. A mismatch fails loudly, and a run
whose KG or no-KG error rate exceeded 5% is rerun. Resume works within an output
directory (a rerun on the same notebook, or locally — `--no-resume` forces a full rerun);
each new stack starts fresh.

**No regression gate yet.** The suite's assertions check that every run's KG and no-KG
error rates are within 5% and that scores are valid percentages — they do not fail on a
quality drop. `paper_delta_*` outputs compare against published scores from other models
and question sets, so they are context, not a gate. To compare two runs, diff their
`aggregate.json` files: the shared `question_ids` and the `provenance` hashes show whether
they differ only in the code under test.

**LLM-judge scoring.** `python -m benchmarks.scripts.judge_byokg_kgqa --results <dir>`
rescores saved runs (`<dataset>/<setting>/<run>/predictions.jsonl`, the layout the suite
writes to S3) with Claude Opus 5.5 on Bedrock (`global.anthropic.claude-opus-5-5`, effort
`low`). For each answer list, the judge says whether any answer names a gold answer, allowing
aliases and format variants: string Hit's any-match rule. MedQA's H@2 judges the first KG
answer and the first no-KG answer, and either being right is a hit. Each run gets
`judge.jsonl` and `judge_summary.json` beside the string scores, which it recomputes with
the current scorer; `judge_aggregate.json` keys each setting by its path under `--results`,
so stacks and arms are never averaged together. A refusal or an unparsable reply is
counted, never scored as a miss; more than 5% of them stops judging early. If any judged
score of a run (KG, no-KG, MedQA's H@2) lacks a verdict for more than 5% of its questions,
the files are still written with `gate.passed: false` and the command exits non-zero, unless
`--allow-unscored` is passed. Verdicts are cached in `judge_cache.jsonl`, keyed by
the prompt texts, so arms with the same answers, and reruns, are judged once; a truncated
or invalid verdict is not cached, so a rerun retries it (a truncated one with a larger
`--max-tokens`). `--dataset` and `--setting` score only the selected runs, and
their entries update `judge_aggregate.json`; the other entries stay (unless an earlier judge model, effort or rubric made them). `--dry-run`
counts the calls and estimates their cost; `--limit 50` is a smoke run. It needs the `anthropic` SDK
(in `benchmarks/requirements.txt`) and `bedrock:InvokeModel` on the profile.

Running locally instead (no stack): `pip install -e lexical-graph -e byokg-rag`, then
`python -m benchmarks.scripts.benchmark_byokg_kgqa --dataset cronquestions --s3-data
s3://my-benchmarking-bucket/byokg-data/`. Data defaults to `./byokg-data`; keep it out
of `benchmarks/`, which `build-tests.sh` packages wholesale.

## Running Multi-Retriever Comparison

After the initial build + traversal run completes for a dataset, you can run all other retrievers against the same graph without rebuilding. This is done directly on the SageMaker notebook.

### Step 1: Get the notebook URL

```bash
aws sagemaker create-presigned-notebook-instance-url \
  --notebook-instance-name aws-neptune-<stack-name> \
  --region us-west-2 \
  --query 'AuthorizedUrl' --output text
```

### Step 2: Run all retrievers on the notebook

Open a terminal on the notebook and run:

Replace `<Dataset>` with the appropriate class name:
- CUAD: `Cuad`
- ConcurrentQA: `ConcurrentQa`
- WikiHow: `Wikihow`
- PGA: `Pga`

```bash
source /home/ec2-user/anaconda3/bin/activate JupyterSystemEnv
cd /home/ec2-user/SageMaker/graphrag-toolkit

# Source environment files (created by build-tests.sh during stack deployment)
source .env.testing
source .env

# Loop through all retrievers
for RETRIEVER in topic_based entity_based chunk_based entity_network chunk_based_semantic semantic_guided semantic-path_weighted; do
  export BENCHMARK_RETRIEVER=$RETRIEVER
  export TESTS="benchmark_query.<Dataset>BenchmarkQuery benchmark_evaluate.<Dataset>BenchmarkEvaluate"
  echo "=== Running $RETRIEVER ==="
  python test_suite.py
done
```

### Available Retrievers

| Retriever ID | Type | Description |
|---|---|---|
| `traversal` | Composite | ChunkBasedSearch + EntityNetworkSearch (default) |
| `topic_based` | Single sub-retriever | TopicBasedSearch only |
| `entity_based` | Single sub-retriever | EntityBasedSearch only |
| `chunk_based` | Single sub-retriever | ChunkBasedSearch only |
| `entity_network` | Single sub-retriever | EntityNetworkSearch only |
| `chunk_based_semantic` | Single sub-retriever | ChunkBasedSemanticSearch only |
| `semantic_guided` | Beam search | StatementCosine + KeywordRanking + SemanticBeamGraph |
| `semantic-path_weighted` | Contributor config | StatementCosine + RerankingBeamGraph |
| `custom:<module>:<attr>` | Your own retriever | See [Benchmark your own retriever](#benchmark-your-own-retriever) |

### Step 3: Copy results to S3

After all retrievers complete, copy results from the notebook to S3:

```bash
# On the notebook (replace <dataset> with cuad, concurrentqa, wikihow, or pga)
aws s3 sync /home/ec2-user/SageMaker/graphrag-toolkit/benchmark-results/<dataset>/ \
  s3://<your-bucket>/<dataset>-benchmark-results/ --region us-west-2
```

### Step 4: Download results locally and generate comparison report

```bash
# Locally
aws s3 sync s3://<your-bucket>/cuad-benchmark-results/ benchmark-results/cuad/ --region us-west-2
aws s3 sync s3://<your-bucket>/concurrentqa-benchmark-results/ benchmark-results/concurrentqa/ --region us-west-2
aws s3 sync s3://<your-bucket>/wikihow-benchmark-results/ benchmark-results/wikihow/ --region us-west-2
aws s3 sync s3://<your-bucket>/pga-benchmark-results/ benchmark-results/pga/ --region us-west-2

# Generate comparison reports
python -c "
from benchmarks.utils.comparison_report import generate_comparison_report
generate_comparison_report('cuad', '/path/to/benchmark-results')
generate_comparison_report('concurrentqa', '/path/to/benchmark-results')
generate_comparison_report('wikihow', '/path/to/benchmark-results')
generate_comparison_report('pga', '/path/to/benchmark-results')
"
```

Reports are written to `benchmark-results/<dataset>/comparison_report.json`.

### Prototype Runs (Quick Validation)

Use prototype mode to validate the pipeline with a small subset of data (2 documents, limited QA pairs):

```bash
# CUAD prototype
sh build-tests.sh \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --benchmark-prototype \
  --test-file benchmarks/datasets/benchmark.cuad.prototype

# ConcurrentQA prototype (includes extraction)
sh build-tests.sh \
  --benchmark-data-s3-uri s3://my-benchmarking-bucket/benchmark-data/ \
  --benchmark-prototype \
  --test-file benchmarks/datasets/benchmark.concurrentqa.prototype
```

## Benchmark your own retriever

Set `BENCHMARK_RETRIEVER` to `custom:<module>:<attr>` or `custom:<module>.<attr>` and the query phase runs your retriever in place of a built-in one. With a colon, the module is everything before it; with only dots, the last dot splits module from attribute. Both parts are dotted Python names: no relative imports, no spaces.

`<attr>` may be:

| What | How it is used |
|---|---|
| A `TraversalBasedBaseRetriever` subclass | Wrapped as `WeightedTraversalBasedRetriever(retriever=<attr>, weight=1.0)` |
| An instance of any `BaseRetriever` | Used as is. A plain retriever must be wrapped in `ExternalRetrieverAdapter(...)` when the module is imported |
| Anything else (a function, a class that is not a traversal retriever) | `TypeError` |

The engine is built the same way as for the single-retriever ids (`topic_based` and so on), with the same search settings, so your retriever is compared with the built-ins under the same conditions. How to write the retriever, and what an adapter-wrapped one must return, is on the [Custom Retrievers](https://awslabs.github.io/graphrag-toolkit/lexical-graph/custom-retrievers/) page.

`BENCHMARK_RETRIEVER` is set by whoever runs the benchmark, and the import runs that module's code. Only name modules you trust.

The module must be importable where the benchmark runs, so put its folder on `PYTHONPATH`:

```bash
export PYTHONPATH=/path/to/my/folder:$PYTHONPATH
export BENCHMARK_RETRIEVER=custom:my_retrievers:LongTopicsSearch
```

On the stack's notebook, run the same `export` lines in the terminal, then run `python test_suite.py` as in Step 2 above, with your id as `BENCHMARK_RETRIEVER` instead of the loop's value. `build-tests.sh` packages `benchmarks/` and the toolkit sources only, so copy your module onto the notebook yourself.

A class, with an optional `get_config()` (a `classmethod` or `staticmethod` on a class, an ordinary method on an instance) whose JSON dict is recorded in the results:

<!-- runnable: my_retrievers -->
```python
from typing import List

from llama_index.core.schema import QueryBundle

from graphrag_toolkit.lexical_graph.retrieval.model import (
    SearchResult, SearchResultCollection, Source, Statement, Topic, Versioning
)
from graphrag_toolkit.lexical_graph.retrieval.retrievers import TraversalBasedBaseRetriever


class LongTopicsSearch(TraversalBasedBaseRetriever):

    def __init__(self, graph_store, vector_store, min_length: int = 20, **kwargs):
        super().__init__(graph_store, vector_store, **kwargs)
        self.min_length = min_length

    @classmethod
    def get_config(cls):
        return {'min_length': 20}

    def get_start_node_ids(self, query_bundle: QueryBundle) -> List[str]:
        return []

    def do_graph_search(self, query_bundle: QueryBundle, start_node_ids: List[str]) -> SearchResultCollection:
        rows = self.graph_store.execute_query(
            'MATCH (t:`__Topic__`) WHERE size(t.value) >= $minLength RETURN t.value AS value LIMIT $limit',
            {'minLength': self.min_length, 'limit': self.args.query_limit}
        )
        results = [
            SearchResult(
                source=Source(sourceId=f'topic-{i}', metadata={}, versioning=Versioning()),
                topics=[Topic(topic=row['value'], topicId=f'topic-{i}',
                              statements=[Statement(statement=row['value'])])]
            )
            for i, row in enumerate(rows)
        ]
        return SearchResultCollection(results=results, entity_contexts=self.entity_contexts)
```

Use it with `BENCHMARK_RETRIEVER=custom:my_retrievers:LongTopicsSearch`.

An instance: any LlamaIndex retriever, wrapped in the adapter at import time:

<!-- runnable: my_adapters -->
```python
from typing import List

from llama_index.core.base.base_retriever import BaseRetriever
from llama_index.core.schema import NodeWithScore, QueryBundle, TextNode

from graphrag_toolkit.lexical_graph.retrieval.retrievers import ExternalRetrieverAdapter


class FixedTextRetriever(BaseRetriever):
    """Stands in for your own retriever: returns one fixed node."""

    def _retrieve(self, query_bundle: QueryBundle) -> List[NodeWithScore]:
        return [NodeWithScore(node=TextNode(text='Refunds are paid within 30 days.'), score=0.9)]


retriever = ExternalRetrieverAdapter(FixedTextRetriever(), max_results=5)
```

Use it with `BENCHMARK_RETRIEVER=custom:my_adapters:retriever`. An instance gets no weight, so `max_results` caps how many results it adds.

`metrics_summary.json` records the retriever under `retriever_config`: `module`, `attribute`, `kind` (`class` or `instance`), `weight` (`null` for an instance), the search settings the harness applies, and, when the object has a `get_config()` that returns a JSON-serializable dict, that dict under `custom`. A `get_config()` that raises or returns anything else stops the run with a `ValueError` before the queries start.

## Monitoring

### Check stack status

```bash
aws cloudformation describe-stacks \
  --stack-name <stack-name>-tests \
  --region us-west-2 \
  --query 'Stacks[0].StackStatus' --output text
```

### On the SageMaker notebook

Connect via the SageMaker console or use the presigned URL:

```bash
aws sagemaker create-presigned-notebook-instance-url \
  --notebook-instance-name aws-neptune-<stack-name> \
  --region us-west-2 \
  --query 'AuthorizedUrl' --output text
```

Then in a terminal on the notebook:

```bash
# Check build progress
grep "Running build pipeline" /home/ec2-user/SageMaker/graphrag-toolkit/test-logs/00-*Build.log | tail -1

# Check for errors
grep -i "error\|exception" /home/ec2-user/SageMaker/graphrag-toolkit/test-logs/00-*Build.log | tail -10

# Check memory usage
free -h

# Check test results as they complete
ls /home/ec2-user/SageMaker/graphrag-toolkit/test-results/
```

### Check results in S3

```bash
aws s3 ls s3://<BUCKET>/graphrag-toolkit-tests/<stack-name>/results/test-runs/ \
  --recursive --region us-west-2
```

## Build Configuration

The build stage uses conservative settings to avoid OOM on large datasets:

| Parameter | Value | Notes |
|-----------|-------|-------|
| `build_num_workers` | 2 | Parallel workers for graph writes |
| `build_batch_size` | 10 | Documents per batch |
| `build_batch_write_size` | 25 | Graph write batch size |

These are set in `benchmarks/scripts/benchmark_build.py` and apply to all benchmark datasets. For smaller datasets (like CUAD), these are more conservative than necessary but ensure stability.

## Dataset Details

| Dataset | Documents | QA Pairs | Extraction Model | Notes |
|---------|-----------|----------|------------------|-------|
| CUAD | 510 | 500 | Claude Sonnet | Contract understanding, legal terminology |
| ConcurrentQA | 13,501 | 400 | Claude Sonnet | Multi-document QA, temporal reasoning |
| WikiHow | 5,000 | 300 | Claude Sonnet | How-to instructional, procedural steps |
| PGA | 507 | 400 | Claude Sonnet | Sports statistics, entity ambiguity |

## Evaluation Metrics

- **Correctness** — LLM-as-judge grades whether the response correctly answers the question given the ground-truth answer
- **IDK (I Don't Know)** — Classifies responses as "answerable" or "unanswerable" to measure how often the system declines to answer
- **Latency** — End-to-end time per query in milliseconds (retrieval + LLM response generation), reported as avg/p50/p95
- **Token Usage** — Total input and output tokens across all queries (proxy for cost)
- **Estimated Cost** — USD per query using model-specific pricing
- **Hop Classification** — Each question classified as single-hop, multi-hop, or unknown for breakdown analysis

Results are written to `benchmark-results/<dataset>/<retriever>/` on the notebook:
- `responses.jsonl` — Per-query responses with latency, tokens, and hop classification
- `metrics_summary.json` — Aggregate latency (avg/p50/p95), total tokens, estimated cost
- `correctness.json` — Aggregate correctness score
- `idk.json` — Aggregate IDK rate
- `correctness_evals.json` — Per-question correctness grades
- `idk_evals.json` — Per-question IDK classifications

After running all retrievers, generate `comparison_report.json` at `benchmark-results/<dataset>/` with cross-retriever rankings.

## Troubleshooting

| Issue | Cause | Fix |
|-------|-------|-----|
| Empty `.FAIL.json` file | Process killed before writing results | Check `dmesg` for OOM kills; increase notebook instance type |
| `BulkIndexError` during build | OpenSearch Serverless rate limiting | Reduce `build_num_workers` to 2 and `build_batch_write_size` to 25 |
| VPC limit exceeded | Account VPC quota reached | Delete old stacks before creating new ones |
| Batch inference model error | Model not supported for batch | Use a non-legacy model ID (e.g., `us.anthropic.claude-sonnet-4-6`) |
| IAM permission denied for model | Model not in CFN IAM policy | Add the model ARN to `graphrag-toolkit-tests.json` |
| Notebook crashes on ConcurrentQA | Insufficient memory | Use `ml.m5.4xlarge` (64GB) or reduce `build_batch_size` |

## Adding a New Benchmark Dataset

1. Add a dataset entry to `DATASET_CONFIG` in `benchmarks/scripts/benchmark_build.py`:
   ```python
   'my-dataset': {
       'num_docs': 100,
       'extracted_dir': 'extracted',
       'collection_id': 'my-collection-id',  # optional, defaults to dataset name
   }
   ```

2. Add QA file mapping in `benchmarks/utils/dataset_config.py`:
   ```python
   QA_FILE_MAP = {
       ...
       'my-dataset': {'files': ['qa.json']},
       # For a split that shares a parent directory:
       # 'my-dataset_subset': {'files': ['subset.json'], 'parent': 'my-dataset'},
   }
   ```

3. Upload data to S3 following the layout in [S3 Data Layout](#s3-data-layout).

4. Create test classes for Build, Query, and Evaluate (follow the CUAD/ConcurrentQA patterns).

5. Optionally create a suite file (e.g., `benchmarks/datasets/benchmark.my-dataset`) listing the test classes.
