#!/bin/bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
get_toml_value() {
    # Takes three parameters:
    # - TOML file path ($1)
    # - section ($2)
    # - the key ($3)
    # 
    # It first gets the section using the get_section function
    # Then it finds the key within that section
    # using grep and cut.

    local file="$1"
    local section="$2"
    local key="$3"

    get_section() {
        # Function to get the section from a TOML file
        # Takes two parameters:
        # - TOML file path ($1)
        # - section name ($2)
        # 
        # It uses sed to find the section
        # A section is terminated by a line with [ in pos 0 or the end of file.

        local file="$1"
        local section="$2"

        sed -n "/^\[$section\]/,/^\[/p" "$file" | sed '$d'
    }
        
    get_section "$file" "$section" | grep "^$key " | cut -d "=" -f2- | tr -d ' "'
} 

if [[ "$#" -gt 0 ]]; then
	if [[ "$1" == "--help" ]]; then
	  echo "Usage: build-tests.sh [options]"
		echo ""
		echo "where options include:"
		echo ""
		echo "  --test-file <comma-separated list of files containing test names>"
		echo "  --test <quoted, space-separated list of test names>"
		echo "  --toolkit-dir <graphrag-toolkit source directory>"
		echo "  --lexical-graph-install <lexical graph install URI>"
		echo "  --byokg-rag-install <byokg rag install URI>"
		echo "  --bucket <bucket name>"
		echo "  --region <AWS region>"
		echo "  --env-type <environment type enum>"
		echo "             Allowed values:"
		echo "               neptune-db-aoss"
		echo "               neptune-db-postgresql"
    echo "               neptune-db-s3vectors"
		echo "               neptune-graph"
		echo "               neptune-graph-aoss"
		echo "               neptune-graph-postgresql"
    echo "               neptune-graph-s3vectors"
		echo "               neo4j-aoss"
		echo "  --description <test description>"
		echo "  --neptune-engine-version <Neptune engine version, e.g. 1.4.6.2>"
    echo "  --neptune-instance-type <Neptune instance type>"
		echo "             Allowed values:"
		echo "               db.serverless"
		echo "               db.r8g.large"
		echo "               db.r8g.xlarge"
		echo "               db.r8g.2xlarge"
		echo "               db.r8g.4xlarge"
    echo "  --notebook-instance-type <Notebook instance type>"
		echo "             Allowed values:"
		echo "               ml.m5.xlarge"
		echo "               ml.m5.2xlarge"
		echo "               ml.m5.4xlarge"
		echo "               ml.p3.2xlarge"
    echo "  --opensearch-engine <engine enum>"
		echo "             Allowed values:"
		echo "               nmslib"
		echo "               faiss"
		echo "  --db-password <database password>"
		echo "  --topic <SNS topic name>"
		echo "  --extraction-llm <Model id or profile name>"
    echo "  --response-llm <Model id or profile name>"
    echo "  --judge-llm <Model id for evaluation judge>"
    echo "  --embeddings-model <Embeddings model id>"
    echo "  --embeddings-dimensions <Embeddings dimensions>"
    echo "  --lexical-graph-wheel <path to local .whl file to upload to S3 and install>"
    echo "  --byokg-rag-wheel <path to local .whl file to upload to S3 and install>"
    echo "  --ssh-cidr <SSH CIDR block (default: auto-detected IP/32, use 0.0.0.0/0 for open access)>"
    echo "  --benchmark-data-dir <local directory containing benchmark data to upload>"
    echo "  --benchmark-data-s3-uri <S3 URI for benchmark data (synced at runtime instead of uploading)>"
    echo "  --byokg-data-s3-uri <S3 prefix of the BYOKG KGQA datasets, for the benchmark.byokg-kgqa suite; BYOKG_KGQA_RUNS, BYOKG_SINGLE_BEST_MATCH, BYOKG_MAX_ITERATIONS are read from .env>"
    echo "  --benchmark-qa-limit <max number of QA pairs to evaluate (for prototype runs)>"
    echo "  --benchmark-extract-doc-limit <cap the number of source documents extracted by the batch_extract.py tests (only the first N docs are extracted); speeds up benchmark runs>"
    echo "  --benchmark-restarts <interrupt extraction this many times and restart under the same run id, or 'every-document' for one interruption per document; needs BENCHMARK_DOC_STORE=s3; overrides BENCHMARK_RESTARTS from .env>"
    echo "  --extraction-num-threads-per-worker <threads per extraction worker; overrides EXTRACTION_NUM_THREADS_PER_WORKER from .env>"
    echo "  --benchmark-prototype"
    echo "  --benchmark-all-retrievers  Run all retrievers in a single pass (loops query+evaluate per retriever)"
    echo "  --benchmark-dataset <dataset>  Dataset for all-retrievers mode (cuad|concurrentqa|pga|pga_bio|pga_stat|wikihow)"
    echo "  --existing-vpc-id <Existing VPC ID to reuse (skip VPC creation)>"
    echo "  --existing-subnet-ids <Comma-separated existing subnet IDs (min 2, spanning 2 AZs)>"
    echo "  --prev-stack <Previous stack name or ID>"
		echo "  --delete-on-pass"
		echo "  --fail-fast"
		echo "  --dry-run"
	  exit 0
	fi
fi

source ./.env

# These values are optional inputs from .env or CLI flags. Define them before
# enabling nounset checks throughout the build and upload path.
: "${STACK_PREFIX:=}" "${ENV_TYPE:=}" "${NEPTUNE_ENGINE_VERSION:=}"
: "${OPENSEARCH_ENGINE:=}" "${DELETE_ON_PASS:=}" "${TEST_MODE:=}"
: "${FAIL_FAST:=}" "${TEST_EXTRACTION_LLM:=}" "${TEST_RESPONSE_LLM:=}"
: "${BENCHMARK_JUDGE_LLM:=}" "${NEPTUNE_INSTANCE_TYPE:=}"
: "${NOTEBOOK_INSTANCE_TYPE:=}" "${TEST_FILE:=}" "${SSHCIDR:=}"
: "${DB_PASSWORD:=}" "${TOPIC:=}" "${LEXICAL_GRAPH_WHEEL:=}"
: "${LEXICAL_GRAPH_INSTALL_URI:=}" "${BYOKG_RAG_WHEEL:=}"
: "${BYOKG_RAG_INSTALL_URI:=}" "${BENCHMARK_DATA_DIR:=}"
: "${BENCHMARK_DATA_S3_URI:=}" "${BENCHMARK_IS_PROTOTYPE:=}"
: "${BENCHMARK_QA_LIMIT:=}" "${BENCHMARK_DOC_STORE:=}"
: "${BENCHMARK_S3_JSONL:=}" "${EMBEDDINGS_MODEL:=}"
: "${EMBEDDINGS_DIMENSIONS:=}" "${DRY_RUN:=}"
: "${EXISTING_VPC_ID:=}" "${EXISTING_SUBNET_IDS:=}"
: "${ADDITIONAL_IAM_POLICY_ARN:=}" "${DELETE_STACK_ROLE:=}"

ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
if [[ -z "$STACK_PREFIX" ]]; then
	STACK_PREFIX="gr"
fi
GRAPH_NAME="$STACK_PREFIX-$(date +%s)"
TEST_DESCRIPTION="graphrag-toolkit integration test"
TESTS=""
PREV_STACK_NAME=""

if [[ -z "$ENV_TYPE" ]]; then
	ENV_TYPE="neptune-db-aoss"
fi

if [[ -z "$NEPTUNE_ENGINE_VERSION" ]]; then
	NEPTUNE_ENGINE_VERSION="1.4.7.0"
fi

if [[ -z "$OPENSEARCH_ENGINE" ]]; then
	OPENSEARCH_ENGINE="faiss"
fi

if [[ -z "$DELETE_ON_PASS" ]]; then
	DELETE_ON_PASS="False"
fi

if [[ -z "$TEST_MODE" ]]; then
	TEST_MODE="all"
fi

if [[ -z "$FAIL_FAST" ]]; then
	FAIL_FAST="False"
fi

if [[ -z "$TEST_EXTRACTION_LLM" ]]; then
	TEST_EXTRACTION_LLM="us.anthropic.claude-sonnet-4-6"
fi

if [[ -z "$TEST_RESPONSE_LLM" ]]; then
	TEST_RESPONSE_LLM="us.anthropic.claude-sonnet-4-6"
fi

if [[ -z "$BENCHMARK_JUDGE_LLM" ]]; then
	BENCHMARK_JUDGE_LLM="us.anthropic.claude-sonnet-4-6"
fi

if [[ -z "$NEPTUNE_INSTANCE_TYPE" ]]; then
	NEPTUNE_INSTANCE_TYPE="db.r8g.large"
fi

if [[ -z "$NOTEBOOK_INSTANCE_TYPE" ]]; then
	NOTEBOOK_INSTANCE_TYPE="ml.m5.xlarge"
fi

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --test-file) TEST_FILE="$2"; shift ;;
        --test) TESTS="$2"; shift ;;
				--lexical-graph-install) LEXICAL_GRAPH_INSTALL_URI="$2"; shift ;;
				--lexical-graph-wheel) LEXICAL_GRAPH_WHEEL="$2"; shift ;;
				--byokg-rag-install) BYOKG_RAG_INSTALL_URI="$2"; shift ;;
				--byokg-rag-wheel) BYOKG_RAG_WHEEL="$2"; shift ;;
        --bucket) BUCKET_NAME="$2"; shift ;;
        --region) REGION_NAME="$2"; shift ;;
				--env-type) ENV_TYPE="$2"; shift ;;
				--description) TEST_DESCRIPTION="$2"; shift ;;
				--neptune-engine-version) NEPTUNE_ENGINE_VERSION="$2"; shift ;;
        --neptune-instance-type) NEPTUNE_INSTANCE_TYPE="$2"; shift ;;
        --notebook-instance-type) NOTEBOOK_INSTANCE_TYPE="$2"; shift ;;
        --opensearch-engine) OPENSEARCH_ENGINE="$2"; shift ;;
        --db-password) DB_PASSWORD="$2"; shift ;;
				--topic) TOPIC="$2"; shift ;;
				--extraction-llm) TEST_EXTRACTION_LLM="$2"; shift ;;
        --response-llm) TEST_RESPONSE_LLM="$2"; shift ;;
        --judge-llm) BENCHMARK_JUDGE_LLM="$2"; shift ;;
        --embeddings-model) EMBEDDINGS_MODEL="$2"; shift ;;
        --embeddings-dimensions) EMBEDDINGS_DIMENSIONS="$2"; shift ;;
				--toolkit-dir) GRAPHRAG_TOOLKIT_DIR="$2"; shift ;;
        --ssh-cidr) SSHCIDR="$2"; shift ;;
        --benchmark-data-dir) BENCHMARK_DATA_DIR="$2"; shift ;;
        --benchmark-data-s3-uri) BENCHMARK_DATA_S3_URI="$2"; shift ;;
        --byokg-data-s3-uri) BYOKG_DATA_S3_URI="$2"; shift ;;
        --benchmark-qa-limit) BENCHMARK_QA_LIMIT="$2"; shift ;;
        --benchmark-extract-doc-limit) BENCHMARK_EXTRACT_DOC_LIMIT="$2"; shift ;;
        --benchmark-restarts) BENCHMARK_RESTARTS="$2"; shift ;;
        --extraction-num-threads-per-worker) EXTRACTION_NUM_THREADS_PER_WORKER="$2"; shift ;;
        --benchmark-prototype) BENCHMARK_IS_PROTOTYPE=true ;;
        --benchmark-all-retrievers) BENCHMARK_ALL_RETRIEVERS=true ;;
        --benchmark-dataset) BENCHMARK_DATASET="$2"; shift ;;
        --existing-vpc-id) EXISTING_VPC_ID="$2"; shift ;;
        --existing-subnet-ids) EXISTING_SUBNET_IDS="$2"; shift ;;
        --prev-stack) PREV_STACK_NAME="$2"; shift ;;
				--delete-on-pass) DELETE_ON_PASS=True ;;
				--fail-fast) FAIL_FAST=True ;;
				--dry-run) DRY_RUN=True ;;
        *) echo "Unknown parameter passed: $1"; exit 1 ;;
    esac
    shift
done

if [[ -z "$SSHCIDR" ]]; then
  echo "Auto-detecting public IP address..."
  MY_IP=$(curl -4 -s --max-time 10 ifconfig.co)
  if [[ -z "$MY_IP" ]]; then
    echo "ERROR: Failed to auto-detect public IPv4 address. Please specify --ssh-cidr manually."
    exit 1
  fi
  SSHCIDR="$MY_IP/32"
  echo "Detected IP: $MY_IP — SSH will be restricted to $SSHCIDR"
fi

if [[ -z "$DB_PASSWORD" ]]; then
	DB_PASSWORD="p!$(uuidgen)"
fi

S3_PREFIX="graphrag-toolkit-tests/$GRAPH_NAME"
S3_URL_ROOT="https://$BUCKET_NAME.s3.amazonaws.com/$S3_PREFIX"
S3_ROOT="s3://$BUCKET_NAME/$S3_PREFIX"
S3_RESULTS_BUCKET="$BUCKET_NAME"
S3_RESULTS_PREFIX="$S3_PREFIX/results"
GRAPHRAG_TOOLKIT_S3_URI="$S3_ROOT/packages/graphrag-toolkit.zip"
TOPIC_ARN=""

if [[ "$TOPIC" ]]; then
	TOPIC_ARN="arn:aws:sns:$REGION_NAME:$ACCOUNT_ID:$TOPIC"
fi

if [[ "$TEST_FILE" ]]; then
  files=$(echo $TEST_FILE | tr "," "\n")
  for f in $files
  do
    suite_file="$f"
    if [[ ! -f "$suite_file" ]]; then
      base_name=$(basename "$f")
      alt_path="../benchmarks/datasets/$base_name"
      if [[ -f "$alt_path" ]]; then
        suite_file="$alt_path"
      else
        echo "ERROR: Suite file not found: $f (searched CWD and ../benchmarks/datasets/)"
        exit 1
      fi
    fi
  	while IFS= read -r line || [[ -n "$line" ]]; do
  			if [[ "$TESTS" ]]; then
  				TESTS+=" $line"
  			else
  				TESTS+="$line"
  			fi
  	done < $suite_file
  done
fi

BATCH_INFERENCE_ROLE="arn:aws:iam::$ACCOUNT_ID:role/graphrag-toolkit/$GRAPH_NAME-batch-inference-role"

pushd $GRAPHRAG_TOOLKIT_DIR
find . -name '*.DS_Store' -type f -delete
popd

rm -rf temp
mkdir temp
rm -rf target
mkdir target

pushd temp

toolkit_version=$(get_toml_value "$GRAPHRAG_TOOLKIT_DIR/lexical-graph/pyproject.toml" "project" "version")
current_timestamp=$(date +%s000)

mkdir -p graphrag/assets/packages
mkdir graphrag-toolkit
mkdir lexical-graph-examples

if [[ "$LEXICAL_GRAPH_WHEEL" ]]; then
    if [[ "$LEXICAL_GRAPH_INSTALL_URI" ]]; then
        echo "ERROR: --lexical-graph-wheel and --lexical-graph-install are mutually exclusive."
        exit 1
    fi
    if [[ ! -f "$LEXICAL_GRAPH_WHEEL" ]]; then
        echo "ERROR: Wheel file not found: $LEXICAL_GRAPH_WHEEL"
        exit 1
    fi
    if [[ "$LEXICAL_GRAPH_WHEEL" != *.whl ]]; then
        echo "ERROR: --lexical-graph-wheel expects a .whl file, got: $LEXICAL_GRAPH_WHEEL"
        exit 1
    fi
    WHEEL_FILENAME=$(basename "$LEXICAL_GRAPH_WHEEL")
    echo "Copying wheel $WHEEL_FILENAME into packages for S3 upload..."
    cp "$LEXICAL_GRAPH_WHEEL" graphrag/assets/packages/"$WHEEL_FILENAME"
    LEXICAL_GRAPH_INSTALL_URI="$S3_ROOT/packages/$WHEEL_FILENAME"
fi

if [[ "$BYOKG_RAG_WHEEL" ]]; then
    if [[ "$BYOKG_RAG_INSTALL_URI" ]]; then
        echo "ERROR: --byokg-rag-wheel and --byokg-rag-install are mutually exclusive."
        exit 1
    fi
    if [[ ! -f "$BYOKG_RAG_WHEEL" ]]; then
        echo "ERROR: Wheel file not found: $BYOKG_RAG_WHEEL"
        exit 1
    fi
    if [[ "$BYOKG_RAG_WHEEL" != *.whl ]]; then
        echo "ERROR: --byokg-rag-wheel expects a .whl file, got: $BYOKG_RAG_WHEEL"
        exit 1
    fi
    WHEEL_FILENAME=$(basename "$BYOKG_RAG_WHEEL")
    echo "Copying wheel $WHEEL_FILENAME into packages for S3 upload..."
    cp "$BYOKG_RAG_WHEEL" graphrag/assets/packages/"$WHEEL_FILENAME"
    BYOKG_RAG_INSTALL_URI="$S3_ROOT/packages/$WHEEL_FILENAME"
fi

if [[ -z "$LEXICAL_GRAPH_INSTALL_URI" ]]; then
    # Only copy source code to test notebook if install URI not supplied
	cp -r $GRAPHRAG_TOOLKIT_DIR/lexical-graph/src/* graphrag-toolkit
fi

cp -r $GRAPHRAG_TOOLKIT_DIR/lexical-graph-contrib/* graphrag-toolkit
cp -r $GRAPHRAG_TOOLKIT_DIR/byokg-rag/src/* graphrag-toolkit
cp $GRAPHRAG_TOOLKIT_DIR/integration-tests/requirements-integ-test.txt graphrag-toolkit/
cp -r $GRAPHRAG_TOOLKIT_DIR/examples/lexical-graph/notebooks/* lexical-graph-examples
cp -r $GRAPHRAG_TOOLKIT_DIR/examples/byokg-rag/* lexical-graph-examples
cp -r ./../test-scripts/* lexical-graph-examples
cp -r ./../source-data lexical-graph-examples/source-data
cp -r $GRAPHRAG_TOOLKIT_DIR/benchmarks lexical-graph-examples/benchmarks

# Include benchmark data if local dir is specified and no S3 URI is provided
# Only copies dataset subdirectories that match the tests being run
if [[ "$BENCHMARK_DATA_DIR" ]] && [[ -z "$BENCHMARK_DATA_S3_URI" ]]; then
	mkdir -p lexical-graph-examples/source-data
	BENCHMARK_DATASETS=""
	protype_string=""
	if [[ "$BENCHMARK_IS_PROTOTYPE" == "true" ]]; then
		protype_string="-prototype"
	fi
	if echo "$TESTS" | grep -qi "Cuad"; then
		BENCHMARK_DATASETS="$BENCHMARK_DATASETS cuad$protype_string"
	fi
	if echo "$TESTS" | grep -qi "Pga"; then
		BENCHMARK_DATASETS="$BENCHMARK_DATASETS pga$protype_string"
	fi
	if echo "$TESTS" | grep -qi "Concurrentqa"; then
		BENCHMARK_DATASETS="$BENCHMARK_DATASETS concurrentqa$protype_string"
	fi
	if echo "$TESTS" | grep -qi "Wikihow"; then
		BENCHMARK_DATASETS="$BENCHMARK_DATASETS wikihow$protype_string"
	fi
	for ds in $BENCHMARK_DATASETS; do
		if [[ -d "$BENCHMARK_DATA_DIR/$ds" ]]; then
			echo "Including benchmark data for $ds from $BENCHMARK_DATA_DIR/$ds"
			cp -r "$BENCHMARK_DATA_DIR/$ds" lexical-graph-examples/source-data/
		else
			echo "WARNING: Benchmark data directory not found: $BENCHMARK_DATA_DIR/$ds"
		fi
	done
fi

echo "__version__ = '$toolkit_version.$current_timestamp'" >> ./graphrag-toolkit/graphrag_toolkit/lexical_graph/_version.py

printf 'export GRAPHRAG_TOOLKIT_S3_URI=%q\n' "$GRAPHRAG_TOOLKIT_S3_URI" >> lexical-graph-examples/.env.testing
printf 'export S3_RESULTS_BUCKET=%q\n' "$S3_RESULTS_BUCKET" >> lexical-graph-examples/.env.testing
printf 'export S3_RESULTS_PREFIX=%q\n' "$S3_RESULTS_PREFIX" >> lexical-graph-examples/.env.testing
printf 'export APPLICATION_ID=%q\n' "$GRAPH_NAME" >> lexical-graph-examples/.env.testing
printf 'export TOPIC_ARN=%q\n' "$TOPIC_ARN" >> lexical-graph-examples/.env.testing
printf 'export AWS_REGION_NAME=%q\n' "$REGION_NAME" >> lexical-graph-examples/.env.testing
printf 'export NEPTUNE_ENGINE_VERSION=%q\n' "$NEPTUNE_ENGINE_VERSION" >> lexical-graph-examples/.env.testing
printf 'export NEPTUNE_INSTANCE_TYPE=%q\n' "$NEPTUNE_INSTANCE_TYPE" >> lexical-graph-examples/.env.testing
printf 'export NOTEBOOK_INSTANCE_TYPE=%q\n' "$NOTEBOOK_INSTANCE_TYPE" >> lexical-graph-examples/.env.testing
printf 'export OPENSEARCH_ENGINE=%q\n' "$OPENSEARCH_ENGINE" >> lexical-graph-examples/.env.testing
printf 'export TEST_DESCRIPTION=%q\n' "$TEST_DESCRIPTION" >> lexical-graph-examples/.env.testing
printf 'export DELETE_ON_PASS=%q\n' "$DELETE_ON_PASS" >> lexical-graph-examples/.env.testing
printf 'export DELETE_STACK_ROLE=%q\n' "$DELETE_STACK_ROLE" >> lexical-graph-examples/.env.testing
printf 'export BATCH_INFERENCE_ROLE=%q\n' "$BATCH_INFERENCE_ROLE" >> lexical-graph-examples/.env.testing
printf 'export FAIL_FAST=%q\n' "$FAIL_FAST" >> lexical-graph-examples/.env.testing
printf 'export TEST_EXTRACTION_LLM=%q\n' "$TEST_EXTRACTION_LLM" >> lexical-graph-examples/.env.testing
printf 'export TEST_RESPONSE_LLM=%q\n' "$TEST_RESPONSE_LLM" >> lexical-graph-examples/.env.testing
printf 'export BENCHMARK_JUDGE_LLM=%q\n' "$BENCHMARK_JUDGE_LLM" >> lexical-graph-examples/.env.testing
GRAPHRAG_TOOLKIT_GIT_SHA=$(git -C "$GRAPHRAG_TOOLKIT_DIR" rev-parse HEAD 2>/dev/null || echo unknown)
if [ -n "$(git -C "$GRAPHRAG_TOOLKIT_DIR" status --porcelain 2>/dev/null)" ]; then  # also catches untracked files
	GRAPHRAG_TOOLKIT_GIT_SHA="$GRAPHRAG_TOOLKIT_GIT_SHA-dirty"
fi
printf 'export GRAPHRAG_TOOLKIT_GIT_SHA=%q\n' "$GRAPHRAG_TOOLKIT_GIT_SHA" >> lexical-graph-examples/.env.testing
printf 'export INCLUDE_CLASSIFICATION_IN_ENTITY_ID=%q\n' "False" >> lexical-graph-examples/.env.testing
if [[ "$TESTS" ]]; then
	printf 'export TESTS=%q\n' "$TESTS" >> lexical-graph-examples/.env.testing
fi
if [[ "$LEXICAL_GRAPH_INSTALL_URI" ]]; then
	printf 'export LEXICAL_GRAPH_INSTALL_URI=%q\n' "$LEXICAL_GRAPH_INSTALL_URI" >> lexical-graph-examples/.env.testing
fi
if [[ "$BYOKG_RAG_INSTALL_URI" ]]; then
	printf 'export BYOKG_RAG_INSTALL_URI=%q\n' "$BYOKG_RAG_INSTALL_URI" >> lexical-graph-examples/.env.testing
fi
if [[ "$EMBEDDINGS_MODEL" ]]; then
	printf 'export EMBEDDINGS_MODEL=%q\n' "$EMBEDDINGS_MODEL" >> lexical-graph-examples/.env.testing
fi
if [[ "$EMBEDDINGS_DIMENSIONS" ]]; then
	printf 'export EMBEDDINGS_DIMENSIONS=%q\n' "$EMBEDDINGS_DIMENSIONS" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_DATA_S3_URI" ]]; then
	printf 'export BENCHMARK_DATA_S3_URI=%q\n' "$BENCHMARK_DATA_S3_URI" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_DATA_DIR" ]] && [[ -z "$BENCHMARK_DATA_S3_URI" ]]; then
	printf 'export BENCHMARK_DATA_DIR=%q\n' "data" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_QA_LIMIT" ]]; then
	printf 'export BENCHMARK_QA_LIMIT=%q\n' "$BENCHMARK_QA_LIMIT" >> lexical-graph-examples/.env.testing
fi
if [[ "${BENCHMARK_EXTRACT_DOC_LIMIT:-}" ]]; then
	printf 'export BENCHMARK_EXTRACT_DOC_LIMIT=%q\n' "$BENCHMARK_EXTRACT_DOC_LIMIT" >> lexical-graph-examples/.env.testing
fi

if [[ "${BENCHMARK_RESTARTS:-}" ]]; then
	printf 'export BENCHMARK_RESTARTS=%q\n' "$BENCHMARK_RESTARTS" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_IS_PROTOTYPE" ]]; then
	printf 'export BENCHMARK_IS_PROTOTYPE=%q\n' "$BENCHMARK_IS_PROTOTYPE" >> lexical-graph-examples/.env.testing
fi
if [[ "${BENCHMARK_ALL_RETRIEVERS:-}" ]]; then
	printf 'export BENCHMARK_ALL_RETRIEVERS=%q\n' "$BENCHMARK_ALL_RETRIEVERS" >> lexical-graph-examples/.env.testing
fi
if [[ "${BENCHMARK_DATASET:-}" ]]; then
	printf 'export BENCHMARK_DATASET=%q\n' "$BENCHMARK_DATASET" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_DOC_STORE" ]]; then
	printf 'export BENCHMARK_DOC_STORE=%q\n' "$BENCHMARK_DOC_STORE" >> lexical-graph-examples/.env.testing
fi
if [[ "$BENCHMARK_S3_JSONL" ]]; then
	printf 'export BENCHMARK_S3_JSONL=%q\n' "$BENCHMARK_S3_JSONL" >> lexical-graph-examples/.env.testing
fi

# Benchmarks require this. Defaulting to true.
printf 'export BENCHMARK_USE_BATCH=%q\n' "${BENCHMARK_USE_BATCH:-true}" >> lexical-graph-examples/.env.testing
# Forwarded only when set, so the notebook keeps the library defaults otherwise.
for setting in EXTRACTION_NUM_WORKERS EXTRACTION_BATCH_SIZE EXTRACTION_NUM_THREADS_PER_WORKER \
	BENCHMARK_MAX_BATCH_SIZE BENCHMARK_MAX_NUM_CONCURRENT_BATCHES BENCHMARK_AUTO_TUNE \
	SOURCE_ID_WIDTH DETECT_SOURCE_ID_COLLISIONS \
	BYOKG_DATA_S3_URI BYOKG_KGQA_RUNS BYOKG_SINGLE_BEST_MATCH BYOKG_MAX_ITERATIONS \
	BYOKG_WEBQSP_LIMIT BYOKG_CWQ_LIMIT BYOKG_CRONQUESTIONS_LIMIT BYOKG_MEDQA_LIMIT \
	BYOKG_TEXT_RETRIEVAL BYOKG_TEXT_TOPK BYOKG_EMBED_MODEL \
	BYOKG_EMBEDDING_LINKING BYOKG_KEEP_VERBATIM_NAMES BYOKG_SPLIT_ENTITY_LINES \
	BYOKG_TEXT_LEXICAL BYOKG_TRAVERSAL_STEPS \
	BYOKG_GRAPH_QUERY_AGENT BYOKG_NEPTUNE_GRAPH BYOKG_AGENT_MAX_CALLS \
	BYOKG_ANSWER_SELECTION BYOKG_CONTEXT_MAX_LINES; do
	if [[ "${!setting:-}" ]]; then
		printf "export $setting=%q\n" "${!setting}" >> lexical-graph-examples/.env.testing
	fi
done

zip -r graphrag-toolkit.zip graphrag-toolkit # zip under directory

pushd lexical-graph-examples
zip -r ../lexical-graph-examples.zip .  # add files and subdir direct to zip
popd

mv graphrag-toolkit.zip graphrag/assets/packages/graphrag-toolkit.zip
mv lexical-graph-examples.zip graphrag/assets/packages/lexical-graph-examples.zip

popd

cp -r cloudformation-templates temp/graphrag/assets/
cp $GRAPHRAG_TOOLKIT_DIR/examples/lexical-graph/cloudformation-templates/*.json temp/graphrag/assets/cloudformation-templates/
pushd temp
zip -r graphrag.zip graphrag
cp graphrag.zip ../target/graphrag.zip
popd

rm -rf temp

pushd target
unzip graphrag.zip
cd graphrag
aws s3 cp assets/ $S3_ROOT --recursive --region "$REGION_NAME"
popd

echo ""
echo "----------------------------------------------------"
echo "GRAPHRAG_TOOLKIT_DIR     : $GRAPHRAG_TOOLKIT_DIR"
echo "LEXICAL_GRAPH_WHEEL      : $LEXICAL_GRAPH_WHEEL"
echo "BYOKG_RAG_WHEEL          : $BYOKG_RAG_WHEEL"
echo "LEXICAL_GRAPH_INSTALL_URI: $LEXICAL_GRAPH_INSTALL_URI"
echo "BYOKG_RAG_INSTALL_URI    : $BYOKG_RAG_INSTALL_URI"
echo "ENV_TYPE                 : $ENV_TYPE"
echo "S3_PREFIX                : $S3_PREFIX"
echo "S3_URL_ROOT              : $S3_URL_ROOT"
echo "S3_ROOT                  : $S3_ROOT"
echo "S3_RESULTS_BUCKET        : $S3_RESULTS_BUCKET"
echo "S3_RESULTS_PREFIX        : $S3_RESULTS_PREFIX"
echo "GRAPHRAG_TOOLKIT_S3_URI  : $GRAPHRAG_TOOLKIT_S3_URI"
echo "TOPIC_ARN                : $TOPIC_ARN"
echo "TEST_DESCRIPTION         : $TEST_DESCRIPTION"
echo "DELETE_ON_PASS           : $DELETE_ON_PASS"
echo "NEPTUNE_ENGINE_VERSION   : $NEPTUNE_ENGINE_VERSION"
echo "NEPTUNE_INSTANCE_TYPE    : $NEPTUNE_INSTANCE_TYPE"
echo "NOTEBOOK_INSTANCE_TYPE   : $NOTEBOOK_INSTANCE_TYPE"
echo "OPENSEARCH_ENGINE        : $OPENSEARCH_ENGINE"
echo "FAIL_FAST                : $FAIL_FAST"
echo "BATCH_INFERENCE_ROLE     : $BATCH_INFERENCE_ROLE"
echo "DELETE_STACK_ROLE        : $DELETE_STACK_ROLE"
echo "TEST_EXTRACTION_LLM      : $TEST_EXTRACTION_LLM"
echo "TEST_RESPONSE_LLM        : $TEST_RESPONSE_LLM"
echo "EMBEDDINGS_MODEL         : $EMBEDDINGS_MODEL"
echo "EMBEDDINGS_DIMENSIONS    : $EMBEDDINGS_DIMENSIONS"
echo "SSHCIDR                  : $SSHCIDR"
echo "TESTS                    : $TESTS"
echo "BENCHMARK_DATA_DIR       : $BENCHMARK_DATA_DIR"
echo "BENCHMARK_DATA_S3_URI    : $BENCHMARK_DATA_S3_URI"
echo "BYOKG_DATA_S3_URI        : ${BYOKG_DATA_S3_URI:-}"
echo "BENCHMARK_QA_LIMIT       : $BENCHMARK_QA_LIMIT"
echo "BENCHMARK_EXTRACT_DOC_LIMIT : ${BENCHMARK_EXTRACT_DOC_LIMIT:-}"
echo "BENCHMARK_RESTARTS       : ${BENCHMARK_RESTARTS:-}"
echo "EXTRACTION_NUM_WORKERS   : ${EXTRACTION_NUM_WORKERS:-}"
echo "EXTRACTION_BATCH_SIZE    : ${EXTRACTION_BATCH_SIZE:-}"
echo "EXTRACTION_NUM_THREADS_PER_WORKER : ${EXTRACTION_NUM_THREADS_PER_WORKER:-}"
echo "BENCHMARK_MAX_BATCH_SIZE : ${BENCHMARK_MAX_BATCH_SIZE:-}"
echo "BENCHMARK_MAX_NUM_CONCURRENT_BATCHES : ${BENCHMARK_MAX_NUM_CONCURRENT_BATCHES:-}"
echo "BENCHMARK_AUTO_TUNE      : ${BENCHMARK_AUTO_TUNE:-}"
echo "BENCHMARK_ALL_RETRIEVERS : ${BENCHMARK_ALL_RETRIEVERS:-}"
echo "BENCHMARK_DATASET        : ${BENCHMARK_DATASET:-}"
echo "EXISTING_VPC_ID          : $EXISTING_VPC_ID"
echo "EXISTING_SUBNET_IDS      : $EXISTING_SUBNET_IDS"
echo "PREV_STACK_NAME          : $PREV_STACK_NAME"
echo "----------------------------------------------------"
echo ""

for setting in EXTRACTION_NUM_WORKERS EXTRACTION_BATCH_SIZE EXTRACTION_NUM_THREADS_PER_WORKER \
	BENCHMARK_MAX_BATCH_SIZE BENCHMARK_MAX_NUM_CONCURRENT_BATCHES BYOKG_TEXT_TOPK \
	BYOKG_TRAVERSAL_STEPS BYOKG_AGENT_MAX_CALLS; do
  if [[ "${!setting:-}" && ! "${!setting}" =~ ^[1-9][0-9]*$ ]]; then
    echo "ERROR: $setting must be a positive integer, got '${!setting}'."
    exit 1
  fi
done

if [[ "${BENCHMARK_MAX_BATCH_SIZE:-}" ]] && (( BENCHMARK_MAX_BATCH_SIZE < 100 || BENCHMARK_MAX_BATCH_SIZE > 50000 )); then
  echo "ERROR: BENCHMARK_MAX_BATCH_SIZE must be between 100 and 50000, got '${BENCHMARK_MAX_BATCH_SIZE}'."
  exit 1
fi

# One query and an answer at the least (GraphQueryAgentConfig).
if [[ "${BYOKG_AGENT_MAX_CALLS:-}" ]] && (( BYOKG_AGENT_MAX_CALLS < 2 )); then
  echo "ERROR: BYOKG_AGENT_MAX_CALLS must be at least 2, got '${BYOKG_AGENT_MAX_CALLS}'."
  exit 1
fi

if [[ "${BYOKG_NEPTUNE_GRAPH:-}" && ! "${BYOKG_NEPTUNE_GRAPH}" =~ ^neptune-graph://g-[a-z0-9]{10}$ ]]; then
  echo "ERROR: BYOKG_NEPTUNE_GRAPH must look like neptune-graph://g-0123456789, got '${BYOKG_NEPTUNE_GRAPH}'."
  exit 1
fi

# The notebook accepts only true or false, in any case (benchmark_env.env_bool).
for setting in BYOKG_TEXT_RETRIEVAL BYOKG_TEXT_LEXICAL BYOKG_GRAPH_QUERY_AGENT; do
  value="$(printf '%s' "${!setting:-}" | tr '[:upper:]' '[:lower:]')"
  if [[ "$value" && "$value" != true && "$value" != false ]]; then
    echo "ERROR: $setting must be true or false, got '${!setting}'."
    exit 1
  fi
done

# Only the neptune-graph env types create the Neptune Analytics graph the baseline loads into;
# without BYOKG_NEPTUNE_GRAPH it would otherwise fail after the stack is up.
if [[ "$(printf '%s' "${BYOKG_GRAPH_QUERY_AGENT:-}" | tr '[:upper:]' '[:lower:]')" == true \
	&& -z "${BYOKG_NEPTUNE_GRAPH:-}" && "$ENV_TYPE" != neptune-graph* ]]; then
  echo "ERROR: BYOKG_GRAPH_QUERY_AGENT=true needs a neptune-graph env type (got '$ENV_TYPE') or BYOKG_NEPTUNE_GRAPH naming a graph."
  exit 1
fi

if [[ -z "$DRY_RUN" ]]; then

  validate_model() {
    local label="$1"
    local model_id="$2"
    local prefix="${model_id%%.*}"

    echo "Validating $label: $model_id (region: $REGION_NAME)..."

    if [[ "$prefix" == "us" || "$prefix" == "eu" || "$prefix" == "au" || "$prefix" == "jp" || "$prefix" == "global" ]]; then
      if ! aws bedrock get-inference-profile --inference-profile-identifier "$model_id" --region "$REGION_NAME" > /dev/null 2>&1; then
        echo ""
        echo "ERROR: $label model '$model_id' is not available in region '$REGION_NAME'."
        echo "  The inference profile could not be found or is not accessible."
        echo "  Check the latest supported models: https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards.html"
        exit 1
      fi
    else
      if ! aws bedrock get-foundation-model --model-identifier "$model_id" --region "$REGION_NAME" > /dev/null 2>&1; then
        echo ""
        echo "ERROR: $label model '$model_id' is not available in region '$REGION_NAME'."
        echo "  The foundation model could not be found or is not accessible."
        echo "  Check the latest supported models: https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards.html"
        exit 1
      fi
    fi

    echo "✓ $label: $model_id"
  }

  validate_model "Extraction LLM" "$TEST_EXTRACTION_LLM"
  validate_model "Response LLM" "$TEST_RESPONSE_LLM"

  if [[ "$PREV_STACK_NAME" ]]; then
    echo "Deleting previous stack: $PREV_STACK_NAME"
    aws cloudformation delete-stack --stack-name "$PREV_STACK_NAME" --region $REGION_NAME
    echo "Waiting for previous stack to be deleted"
    if ! aws cloudformation wait stack-delete-complete --stack-name "$PREV_STACK_NAME" --region "$REGION_NAME"; then
      echo "ERROR: Previous stack $PREV_STACK_NAME did not finish deleting. Check its status in the CloudFormation console."
      exit 1
    fi
  fi
	aws cloudformation create-stack --stack-name "$GRAPH_NAME-tests" \
	  --template-url "$S3_URL_ROOT/cloudformation-templates/graphrag-toolkit-tests.json" \
	  --parameters \
		ParameterKey=ApplicationId,ParameterValue="$GRAPH_NAME" \
	  ParameterKey=S3Bucket,ParameterValue="$BUCKET_NAME" \
		ParameterKey=EnvType,ParameterValue="$ENV_TYPE" \
		ParameterKey=TopicArn,ParameterValue="$TOPIC_ARN" \
		ParameterKey=DeleteStackRoleArn,ParameterValue="$DELETE_STACK_ROLE" \
		ParameterKey=NeptuneEngineVersion,ParameterValue="$NEPTUNE_ENGINE_VERSION" \
    ParameterKey=NeptuneInstanceType,ParameterValue="$NEPTUNE_INSTANCE_TYPE" \
    ParameterKey=NotebookInstanceType,ParameterValue="$NOTEBOOK_INSTANCE_TYPE" \
		ParameterKey=IamPolicyArn,ParameterValue="$ADDITIONAL_IAM_POLICY_ARN" \
		ParameterKey=SSHCIDR,ParameterValue="$SSHCIDR" \
		ParameterKey=DbPassword,ParameterValue="$DB_PASSWORD" \
		ParameterKey=ExistingVpcId,ParameterValue="${EXISTING_VPC_ID:-}" \
		"ParameterKey=ExistingSubnetIds,ParameterValue=${EXISTING_SUBNET_IDS//,/\\,}" \
	  --capabilities CAPABILITY_NAMED_IAM \
	  --tags \
	    Key=ApplicationName,Value="graphrag-toolkit test" \
	    Key=GraphName,Value=$GRAPH_NAME \
	    Key=S3Location,Value="$S3_ROOT/results/" \
			Key=Description,Value="$TEST_DESCRIPTION" \
			Key=EnvType,Value="$ENV_TYPE" \
	  --region $REGION_NAME
fi




