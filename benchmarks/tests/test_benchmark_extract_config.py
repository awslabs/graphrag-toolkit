# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""
Guards against the benchmark harness choosing its own inference mode.

WikihowBenchmarkExtract used to omit use_batch and inherit a default of True,
so runs measured Bedrock batch queue time rather than the pipeline. Two runs on
byte-identical config finished 22.5h and 3.96h apart. Nothing errored, so only
the timings gave it away.

Two halves. TestEnvBool and TestEnvInt are ordinary unit tests of the readers.
Everything below them checks the shape of benchmark_extract.py by parsing it
with ast, because the module imports graphrag_toolkit and llama_index and
benchmarks/tests runs without either installed.
"""

import ast
import os
import pathlib
import re
import subprocess

import pytest

from benchmarks.utils.benchmark_env import env_bool, env_int, env_string

SCRIPT = (
    pathlib.Path(__file__).resolve().parents[1] / 'scripts' / 'benchmark_extract.py'
)


# ---------------------------------------------------------------- helpers


def _tree():
    return ast.parse(SCRIPT.read_text())


def _function(name, scope=None):
    for node in ast.walk(scope or _tree()):
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    raise AssertionError(f'{name} not found in {SCRIPT.name}')


def _class(name):
    for node in ast.walk(_tree()):
        if isinstance(node, ast.ClassDef) and node.name == name:
            return node
    raise AssertionError(f'class {name} not found in {SCRIPT.name}')


def _defaults_by_param(fn):
    """Map each positional parameter to its default node, or None if it has none."""
    args = fn.args.args
    defaults = fn.args.defaults
    offset = len(args) - len(defaults)
    return {
        a.arg: (defaults[i - offset] if i >= offset else None)
        for i, a in enumerate(args)
    }


def _env_bool_calls(scope, name=None):
    """Every env_bool call in `scope`, optionally filtered to one variable."""
    calls = [
        n for n in ast.walk(scope)
        if isinstance(n, ast.Call) and getattr(n.func, 'id', None) == 'env_bool'
    ]
    if name is None:
        return calls
    return [c for c in calls if c.args and getattr(c.args[0], 'value', None) == name]


def _call_kwargs(class_name, callee='run_benchmark_extract'):
    run_test = _function('_run_test', scope=_class(class_name))
    for node in ast.walk(run_test):
        if isinstance(node, ast.Call) and getattr(node.func, 'id', None) == callee:
            return [kw.arg for kw in node.keywords]
    raise AssertionError(f'{class_name}._run_test does not call {callee}')


# ------------------------------------------------- unit tests: env readers


class TestEnvBool:

    def test_returns_default_when_unset(self, monkeypatch):
        monkeypatch.delenv('X_FLAG', raising=False)
        assert env_bool('X_FLAG', True) is True
        assert env_bool('X_FLAG', False) is False

    @pytest.mark.parametrize('raw', ['true', 'True', 'TRUE', ' true '])
    def test_truthy_spellings(self, monkeypatch, raw):
        monkeypatch.setenv('X_FLAG', raw)
        assert env_bool('X_FLAG', False) is True

    @pytest.mark.parametrize('raw', ['false', 'False', 'FALSE', ' false '])
    def test_falsey_spellings(self, monkeypatch, raw):
        monkeypatch.setenv('X_FLAG', raw)
        assert env_bool('X_FLAG', True) is False

    def test_empty_string_falls_back_to_default(self, monkeypatch):
        # The harness exports unset variables as empty strings.
        monkeypatch.setenv('X_FLAG', '')
        assert env_bool('X_FLAG', True) is True

    @pytest.mark.parametrize('raw', ['flase', 'yes', '1', 'on', 'no', '0', 'off'])
    def test_unrecognised_value_raises(self, monkeypatch, raw):
        monkeypatch.setenv('X_FLAG', raw)
        with pytest.raises(ValueError, match='X_FLAG'):
            env_bool('X_FLAG', True)

    def test_omitting_default_makes_the_variable_required(self, monkeypatch):
        monkeypatch.delenv('X_FLAG', raising=False)
        with pytest.raises(ValueError, match='X_FLAG'):
            env_bool('X_FLAG')

    def test_empty_string_is_required_too(self, monkeypatch):
        monkeypatch.setenv('X_FLAG', '')
        with pytest.raises(ValueError, match='X_FLAG'):
            env_bool('X_FLAG')


class TestEnvInt:

    def test_returns_default_when_unset(self, monkeypatch):
        monkeypatch.delenv('X_NUM', raising=False)
        assert env_int('X_NUM', 2) == 2

    def test_empty_string_falls_back_to_default(self, monkeypatch):
        monkeypatch.setenv('X_NUM', '')
        assert env_int('X_NUM', 15000) == 15000

    def test_parses_value(self, monkeypatch):
        monkeypatch.setenv('X_NUM', '64')
        assert env_int('X_NUM', 2) == 64

    def test_omitting_default_makes_the_variable_required(self, monkeypatch):
        monkeypatch.delenv('X_NUM', raising=False)
        with pytest.raises(ValueError, match='X_NUM'):
            env_int('X_NUM')

    def test_non_numeric_raises(self, monkeypatch):
        monkeypatch.setenv('X_NUM', 'many')
        with pytest.raises(ValueError, match='X_NUM'):
            env_int('X_NUM', 2)

    @pytest.mark.parametrize('value', ['0', '-2'])
    def test_below_the_minimum_raises_naming_the_variable(self, monkeypatch, value):
        monkeypatch.setenv('X_NUM', value)
        with pytest.raises(ValueError, match='X_NUM'):
            env_int('X_NUM', 1, minimum=1)

    def test_value_at_the_minimum_is_accepted(self, monkeypatch):
        monkeypatch.setenv('X_NUM', '1')
        assert env_int('X_NUM', 3, minimum=1) == 1

    def test_the_default_is_not_checked_against_the_minimum(self, monkeypatch):
        monkeypatch.delenv('X_NUM', raising=False)
        assert env_int('X_NUM', 0, minimum=1) == 0

    def test_above_the_maximum_raises_naming_the_variable(self, monkeypatch):
        monkeypatch.setenv('X_NUM', '11')
        with pytest.raises(ValueError, match='X_NUM'):
            env_int('X_NUM', 1, maximum=10)

    def test_value_at_the_maximum_is_accepted(self, monkeypatch):
        monkeypatch.setenv('X_NUM', '10')
        assert env_int('X_NUM', 1, maximum=10) == 10


class TestEnvString:

    def test_returns_default_when_unset(self, monkeypatch):
        monkeypatch.delenv('X_STR', raising=False)
        assert env_string('X_STR', 'fallback') == 'fallback'

    def test_empty_string_falls_back_to_default(self, monkeypatch):
        # An empty model id would otherwise reach Bedrock verbatim.
        monkeypatch.setenv('X_STR', '   ')
        assert env_string('X_STR', 'fallback') == 'fallback'

    def test_returns_value(self, monkeypatch):
        monkeypatch.setenv('X_STR', 'us.anthropic.claude-sonnet-4-6')
        assert env_string('X_STR', 'fallback') == 'us.anthropic.claude-sonnet-4-6'

    def test_omitting_default_makes_the_variable_required(self, monkeypatch):
        monkeypatch.delenv('X_STR', raising=False)
        with pytest.raises(ValueError, match='X_STR'):
            env_string('X_STR')


# --------------------------------------- structural: benchmark_extract.py


class TestInferenceModeIsExplicit:
    """
    Dropping the signature default is not enough on its own. A call site
    reading env_bool('BENCHMARK_USE_BATCH', True) re-arms the same trap one
    layer down, since anyone unaware of the variable still gets batch.
    """


    def test_run_benchmark_extract_has_no_use_batch_default(self):
        fn = _function('run_benchmark_extract')
        defaults = _defaults_by_param(fn)
        assert 'use_batch' in defaults, 'run_benchmark_extract lost its use_batch parameter'
        assert defaults['use_batch'] is None, (
            'use_batch must have no default so every caller states its inference '
            'mode explicitly'
        )

    @pytest.mark.parametrize(
        'class_name', ['WikihowBenchmarkExtract', 'PgaBenchmarkExtract', 'ConcurrentQaBenchmarkExtract', 'CuadBenchmarkExtract']
    )
    def test_every_benchmark_passes_use_batch(self, class_name):
        assert 'use_batch' in _call_kwargs(class_name), (
            f'{class_name} must pass use_batch explicitly'
        )


    @pytest.mark.parametrize(
        'class_name', ['WikihowBenchmarkExtract', 'PgaBenchmarkExtract', 'CuadBenchmarkExtract']
    )
    def test_call_site_does_not_default_the_env_read(self, class_name):
        run_test = _function('_run_test', scope=_class(class_name))
        for node in _env_bool_calls(run_test, 'BENCHMARK_USE_BATCH'):
            # Any second argument re-arms the trap, literal or not: a
            # module constant is an ast.Name and used to slip through.
            assert not node.args[1:] and not node.keywords, (
                f'{class_name} gives BENCHMARK_USE_BATCH a default, which restores the implicit inference mode'
            )

    def test_concurrentqa_derives_its_mode_and_does_not_read_the_variable(self):
        # Keys off BENCHMARK_IS_PROTOTYPE instead. Asserted so the exemption
        # is deliberate rather than a test that passes vacuously.
        run_test = _function('_run_test', scope=_class('ConcurrentQaBenchmarkExtract'))
        assert not _env_bool_calls(run_test, 'BENCHMARK_USE_BATCH')
        assert _env_bool_calls(run_test, 'BENCHMARK_IS_PROTOTYPE')


class TestOnDemandSkipsTheBatchConfig:
    """
    `use_batch=False` has to change what runs, not only what gets logged. The
    guard used to live inside build_indexing_config; it now sits at the call
    site, so that is where it gets pinned.
    """

    def test_call_site_is_guarded_by_use_batch(self):
        fn = _function('run_benchmark_extract')
        guarded = [
            n for n in ast.walk(fn)
            if isinstance(n, ast.IfExp)
            and getattr(n.test, 'id', None) == 'use_batch'
            and isinstance(n.body, ast.Call)
            and getattr(n.body.func, 'id', None) == 'build_indexing_config'
            and getattr(n.orelse, 'value', 'missing') is None
        ]
        assert guarded, (
            'build_indexing_config must be called only when use_batch is true, '
            'otherwise on-demand runs still build a BatchConfig'
        )


class TestExtractionConfigIsOverridable:

    def _assigned_value(self, attribute):
        for node in ast.walk(_tree()):
            if not isinstance(node, ast.Assign):
                continue
            for target in node.targets:
                if isinstance(target, ast.Attribute) and target.attr == attribute:
                    return node.value
        raise AssertionError(f'no assignment to {attribute} in {SCRIPT.name}')

    @pytest.mark.parametrize(
        'attribute',
        [
            'extraction_batch_size',
            'extraction_num_workers',
            'extraction_num_threads_per_worker',
        ],
    )
    def test_not_a_hardcoded_constant(self, attribute):
        value = self._assigned_value(attribute)
        assert not isinstance(value, ast.Constant), (
            f'GraphRAGConfig.{attribute} is hardcoded, so the environment cannot '
            f'override it and a sweep silently reports the fixed value'
        )


class TestBatchConfigIsOverridable:

    def _batch_config_keywords(self):
        for node in ast.walk(_function('build_indexing_config')):
            if isinstance(node, ast.Call) and getattr(node.func, 'id', '') == 'BatchConfig':
                return {k.arg: k.value for k in node.keywords}
        raise AssertionError('no BatchConfig call in build_indexing_config')

    @pytest.mark.parametrize(
        'keyword, variable, default',
        [
            ('max_batch_size', 'BENCHMARK_MAX_BATCH_SIZE', 40000),
            ('max_num_concurrent_batches', 'BENCHMARK_MAX_NUM_CONCURRENT_BATCHES', 1),
        ],
    )
    def test_read_from_the_environment_with_the_old_default(self, keyword, variable, default):
        value = self._batch_config_keywords()[keyword]
        assert isinstance(value, ast.Call) and getattr(value.func, 'id', '') == 'env_int', (
            f'{keyword} is not read through env_int, so {variable} cannot override it'
        )
        assert [getattr(a, 'value', None) for a in value.args[:2]] == [variable, default], (
            f'{keyword} must read {variable} with the default it had before it was configurable'
        )

    def test_auto_tune_is_read_from_the_environment_and_off_by_default(self):
        value = self._batch_config_keywords()['auto_tune']
        assert getattr(value.func, 'id', '') == 'env_bool'
        assert [getattr(a, 'value', None) for a in value.args] == ['BENCHMARK_AUTO_TUNE', False]

    def test_concurrency_has_a_floor_that_names_the_variable(self):
        value = self._batch_config_keywords()['max_num_concurrent_batches']
        assert {k.arg: getattr(k.value, 'value', None) for k in value.keywords} == {'minimum': 1}

    def test_batch_size_is_bounded_by_the_bedrock_limits(self):
        value = self._batch_config_keywords()['max_batch_size']
        assert {k.arg: getattr(k.value, 'value', None) for k in value.keywords} == {'minimum': 100, 'maximum': 50000}


class TestRunRecordsTheBatchSettings:

    def test_batch_settings_are_written_to_the_run_outputs(self):
        names = set()
        for node in ast.walk(_function('run_benchmark_extract')):
            if (isinstance(node, ast.Call)
                    and getattr(node.func, 'attr', '') == 'add_output'
                    and node.args and isinstance(node.args[0], ast.Constant)):
                names.add(node.args[0].value)
        missing = {'max_batch_size', 'max_num_concurrent_batches', 'auto_tune', 'num_workers'} - names
        assert not missing, f'run outputs do not record {sorted(missing)}, so runs with different batch settings look identical'


class TestVariableNameIsPinned:
    """
    The Python call sites and the harness export are joined only by the string
    'BENCHMARK_USE_BATCH'. A typo in either file leaves the benchmark requiring
    a variable nothing sets, and every test above still passed when I renamed
    the call to BENCHMARK_USE_BACTH.
    """

    BUILD_TESTS = (
        pathlib.Path(__file__).resolve().parents[2]
        / 'integration-tests' / 'build-tests.sh'
    )

    EXPECTED_BOOL_VARS = {
        'BENCHMARK_USE_BATCH',
        'BENCHMARK_IS_PROTOTYPE',
        'BENCHMARK_S3_JSONL',
        'BENCHMARK_AUTO_TUNE',
    }

    def test_call_sites_read_the_expected_names(self):
        names = {c.args[0].value for c in _env_bool_calls(_tree())}
        assert names == self.EXPECTED_BOOL_VARS, (
            f'unexpected env_bool variable name(s): '
            f'{sorted(names ^ self.EXPECTED_BOOL_VARS)}'
        )

    def test_harness_exports_the_same_name(self):
        assert 'BENCHMARK_USE_BATCH' in self.BUILD_TESTS.read_text(), (
            'build-tests.sh does not export BENCHMARK_USE_BATCH, so the '
            'benchmarks would require a variable that never reaches the notebook'
        )

    ENV_TEMPLATE = (
        pathlib.Path(__file__).resolve().parents[2]
        / 'integration-tests' / 'env.template'
    )

    def _forwarded_settings(self):
        """The names build-tests.sh copies into the notebook's .env.testing."""
        text = self.BUILD_TESTS.read_text()
        loop = re.search(r'for setting in (.+?); do', text, re.S)
        assert loop, 'build-tests.sh no longer has the settings forwarding loop'
        return set(loop.group(1).replace('\\\n', ' ').split())

    @pytest.mark.parametrize(
        'name',
        [
            'EXTRACTION_NUM_WORKERS',
            'EXTRACTION_BATCH_SIZE',
            'EXTRACTION_NUM_THREADS_PER_WORKER',
            'BENCHMARK_MAX_BATCH_SIZE',
            'BENCHMARK_MAX_NUM_CONCURRENT_BATCHES',
            'BENCHMARK_AUTO_TUNE',
        ],
    )
    def test_harness_forwards_the_extraction_variables(self, name):
        # Naming the variable in a flag or an echo is not forwarding it: the
        # notebook reads .env.testing, so it has to be in the loop's list.
        assert name in self._forwarded_settings(), (
            f'{name} is not forwarded to .env.testing, so a value set locally '
            f'never reaches the extraction run'
        )

    @pytest.mark.parametrize(
        'name',
        [
            'EXTRACTION_NUM_WORKERS',
            'EXTRACTION_BATCH_SIZE',
            'EXTRACTION_NUM_THREADS_PER_WORKER',
            'BENCHMARK_MAX_BATCH_SIZE',
            'BENCHMARK_MAX_NUM_CONCURRENT_BATCHES',
        ],
    )
    def test_harness_checks_the_integer_settings_before_launch(self, name):
        result = self._run_guard({name: 'many'})
        assert result.returncode != 0, (
            f'{name} is not checked before the stack launches, so a typo only fails on the notebook'
        )
        assert f'{name} must be a positive integer' in result.stdout

    def _run_guard(self, env):
        """Run the pre-launch setting checks from build-tests.sh on their own."""
        text = self.BUILD_TESTS.read_text()
        guard = re.search(
            r'^for setting in [^;]+; do\s+if [^\n]*\n[^\n]*must be a positive integer.*?(?=^if \[\[ -z "\$DRY_RUN" \]\])',
            text, re.DOTALL | re.MULTILINE,
        )
        assert guard, 'build-tests.sh no longer has the pre-launch setting checks'
        return subprocess.run(
            ['bash', '-c', guard.group(0)],
            env={'PATH': os.environ['PATH'], **env},
            capture_output=True, text=True, check=False,
        )

    @pytest.mark.parametrize('value', ['99', '60', '50001', '60000'])
    def test_harness_rejects_a_batch_size_outside_the_bedrock_limits(self, value):
        result = self._run_guard({'BENCHMARK_MAX_BATCH_SIZE': value})
        assert result.returncode != 0, (
            f'BENCHMARK_MAX_BATCH_SIZE={value} passes the pre-launch check, so the stack '
            f'launches and the run fails on the notebook'
        )
        assert 'BENCHMARK_MAX_BATCH_SIZE must be between 100 and 50000' in result.stdout

    @pytest.mark.parametrize('value', ['100', '40000', '50000'])
    def test_harness_accepts_a_batch_size_inside_the_bedrock_limits(self, value):
        result = self._run_guard({'BENCHMARK_MAX_BATCH_SIZE': value})
        assert result.returncode == 0, result.stdout

    def test_harness_rejects_a_concurrency_below_one(self):
        result = self._run_guard({'BENCHMARK_MAX_NUM_CONCURRENT_BATCHES': '0'})
        assert result.returncode != 0
        assert 'BENCHMARK_MAX_NUM_CONCURRENT_BATCHES must be a positive integer' in result.stdout

    @pytest.mark.parametrize('env_type', ['neptune-db-aoss', 'neptune-db-postgresql', 'neo4j-aoss'])
    def test_graph_query_baseline_is_refused_on_an_env_type_without_a_neptune_analytics_graph(self, env_type):
        result = self._run_guard({'BYOKG_GRAPH_QUERY_AGENT': 'TRUE', 'ENV_TYPE': env_type})
        assert result.returncode != 0
        assert 'needs a neptune-graph env type' in result.stdout

    @pytest.mark.parametrize('env', [
        {'ENV_TYPE': 'neptune-graph'}, {'ENV_TYPE': 'neptune-graph-aoss'},
        {'ENV_TYPE': 'neptune-db-aoss', 'BYOKG_NEPTUNE_GRAPH': 'neptune-graph://g-0123456789'},
        {'ENV_TYPE': 'neptune-db-aoss', 'BYOKG_GRAPH_QUERY_AGENT': 'false'}])
    def test_graph_query_baseline_is_allowed_where_a_graph_exists_or_it_is_off(self, env):
        assert self._run_guard({'BYOKG_GRAPH_QUERY_AGENT': 'true', **env}).returncode == 0

    def test_harness_accepts_the_settings_unset(self):
        assert self._run_guard({}).returncode == 0

    def test_every_documented_variable_is_known_to_the_harness(self):
        # SOURCE_ID_WIDTH and DETECT_SOURCE_ID_COLLISIONS were documented here
        # and never forwarded, so a run silently used the library defaults.
        documented = re.findall(
            r'^export ([A-Z0-9_]+)=', self.ENV_TEMPLATE.read_text(), re.M
        )
        harness = self.BUILD_TESTS.read_text()
        unused = [name for name in documented if name not in harness]
        assert not unused, (
            f'env.template documents {unused}, which build-tests.sh never reads, '
            f'so setting them has no effect on a run'
        )


class TestTheDocumentCapIsApplied:
    """
    The cap has two halves in this file, and each is useless alone: capping the
    documents without lowering the asserted count turns every capped run into a
    failed assertion on the full corpus's size, and lowering the count without
    capping the documents extracts the whole corpus anyway.
    """

    def test_loaded_documents_pass_through_the_cap(self):
        fn = _function('run_benchmark_extract')
        capped = [
            n for n in ast.walk(fn)
            if isinstance(n, ast.Call)
            and getattr(n.func, 'id', None) == 'apply_extraction_doc_limit'
        ]
        assert capped, (
            'run_benchmark_extract does not pass its loaded documents through '
            'apply_extraction_doc_limit, so BENCHMARK_EXTRACT_DOC_LIMIT is inert'
        )
        assert any(
            isinstance(arg, ast.Call)
            and getattr(arg.func, 'attr', None) == 'load_data'
            for call in capped
            for arg in call.args
        ), 'the cap is applied to something other than the reader\'s documents'

    def test_the_asserted_count_is_capped_too(self):
        fn = _function('run_benchmark_extract')
        assert any(
            isinstance(n, ast.Call)
            and getattr(n.func, 'id', None) == 'capped_expected_docs'
            for n in ast.walk(fn)
        ), (
            'the expected document count is not capped, so a capped run asserts '
            'the full corpus size and fails'
        )

    def test_harness_exports_the_cap(self):
        assert 'BENCHMARK_EXTRACT_DOC_LIMIT' in TestVariableNameIsPinned.BUILD_TESTS.read_text(), (
            'build-tests.sh does not export BENCHMARK_EXTRACT_DOC_LIMIT, so the '
            'cap never reaches the notebook'
        )
