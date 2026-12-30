# Contributing Guidelines

Thank you for your interest in contributing to our project. Whether it's a bug report, new feature, correction, or additional
documentation, we greatly value feedback and contributions from our community.

Please read through this document before submitting any issues or pull requests to ensure we have all the necessary
information to effectively respond to your bug report or contribution.


## Reporting Bugs/Feature Requests

We welcome you to use the GitHub issue tracker to report bugs or suggest features.

When filing an issue, please check existing open, or recently closed, issues to make sure somebody else hasn't already
reported the issue. Please try to include as much information as you can. Details like these are incredibly useful:

* A reproducible test case or series of steps
* The version of our code being used
* Any modifications you've made relevant to the bug
* Anything unusual about your environment or deployment


## Contributing via Pull Requests
Contributions via pull requests are much appreciated. Before sending us a pull request, please ensure that:

1. You are working against the latest source on the *main* branch (or on a release branch, see [Release process](#release-process)).
2. You check existing open, and recently merged, pull requests to make sure someone else hasn't addressed the problem already.
3. You have a GitHub issue for the change. Every pull request must link an issue, including small fixes. Open one first if none exists. For significant work, wait for a maintainer to reply before you start - we would hate for your time to be wasted.

To send us a pull request, please:

1. Fork the repository.
2. Modify the source; please focus on the specific change you are contributing. If you also reformat all the code, it will be hard for us to focus on your change.
3. Add or update tests, and ensure local tests pass (see [Running the tests](#running-the-tests)).
4. Commit to your fork using clear commit messages.
5. Send us a pull request, answering any default questions in the pull request interface.
6. Pay attention to any automated CI failures reported in the pull request, and stay involved in the conversation.

### Pull request guidelines

* **Link an issue.** Put `Fixes #123` in the description. We will ask you to add an issue to a pull request that has none.
* **Partial fixes.** Aim for a pull request that fixes the whole issue and writes `Fixes #123`. Use `Partially fixes #123` only when one pull request cannot close the issue, for example when the issue is too big to fix in one change. Say in the description which part is done and which part remains.
* **Title format.** Start the title with `[FIX]`, `[FEATURE]` or `[CHORE]`, followed by a short description, for example `[FIX] Return Postgres embeddings as lists with pgvector 0.5`. Documentation-only changes use `[CHORE]`.
* **One purpose, one package.** Keep a pull request small and focused on one change, and keep it to one package (`lexical-graph` or `byokg-rag`). If a change is large, split it into separate pull requests that can each be reviewed on its own.
* **Tests.** A bug fix needs a test that fails on `main` and passes with your change. A new feature needs tests for its main paths and its failure cases.
* **Say what you tested.** Name the vector store and graph store you tried (for example Postgres, OpenSearch, S3 Vectors or Neptune), the Python version, the operating system, and the versions of the third-party packages involved. Behavior often differs between backends and package versions.
* **Fill in the pull request template.** Describe the change as a short bullet list under *Changes*, and say why when you leave a checklist item unchecked.
* **Review.** A maintainer reviews every pull request. We may ask for changes, and we may push a small fix to your branch. Reply to review comments, and resolve a conversation only after you have addressed it.

### Running the tests

Unit tests run without AWS credentials or network access. Run them from the package folder before you open a pull request.

For `lexical-graph`:

```bash
cd lexical-graph
pip install -r src/graphrag_toolkit/lexical_graph/requirements.txt
pip install -e '.[test]'
PYTHONPATH=src pytest tests/unit
```

For `byokg-rag`:

```bash
cd byokg-rag
pip install -r src/graphrag_toolkit/byokg_rag/requirements.txt
pip install pytest pytest-cov pytest-mock hypothesis
PYTHONPATH=src pytest tests/unit
```

CI runs the tests on Python 3.10, 3.11 and 3.12, and fails a package whose coverage is below 80%.

#### Windows

We do not yet fully support Windows. CI runs on Linux, and we do not test on Windows. We are open to Windows contributions, and all of them are welcome. If you send one, say which Windows and Python versions you used and how you tested it.

### Setting up pre-commit hooks

This repository uses [pre-commit](https://pre-commit.com/) to run security checks (e.g., secrets scanning via [git-secrets](https://github.com/awslabs/git-secrets)) before each commit. To set it up:

```bash
# Install git-secrets
brew install git-secrets  # macOS
# or: git clone https://github.com/awslabs/git-secrets && cd git-secrets && make install

# Install pre-commit and activate hooks
pip install pre-commit
pre-commit install

# Register AWS secret patterns
git secrets --register-aws
```

The pre-commit framework will automatically run git-secrets on staged files before each commit, preventing accidental secret leaks.

### If the secret scan flags a commit

The Secret Scan workflow runs gitleaks on every pull request and push to `main` and the `v*.*.x` release branches. Findings are attached to the workflow run as a SARIF report and appear in the repository's Security tab.

The pull request check fails when the files on the branch contain a secret, and warns when the secret is only in the commit history. Either way, rotate the credential before the pull request is merged and say in the pull request that you have. Then remove the secret from the history: squash the commits that introduced it, or ask a maintainer to rewrite the branch.

GitHub provides additional document on [forking a repository](https://help.github.com/articles/fork-a-repo/) and
[creating a pull request](https://help.github.com/articles/creating-a-pull-request/).


## Finding contributions to work on
Looking at the existing issues is a great way to find something to contribute on. Issues labeled `good first issue` or `help wanted` are a good place to start. New issues get the `triage_needed` label until a maintainer has looked at them.


## Release process
`graphrag-lexical-graph` and `graphrag-byokg` are released separately, each with its own version and tags (`graphrag-lexical-graph/vX.Y.Z`, `graphrag-byokg/vX.Y.Z`). [lexical-graph/RELEASE.md](lexical-graph/RELEASE.md) and [byokg-rag/RELEASE.md](byokg-rag/RELEASE.md) have the steps for tagging and publishing. This section covers which branch a change belongs on.

### Branches

* `main` is the development branch.
* Each `X.Y` release line has a release branch named `vX.Y.x` (for example `v3.20.x`), cut from `main`. It holds the changes for `X.Y.0` and for the patch releases that follow it.
* Open your pull request against the release branch if the change is for that release line, and against `main` otherwise. The package test workflows run on pull requests to both.
* Changes flow from a release branch down to `main`, not the other way around. Do not cherry-pick a change from `main` into a release branch; merge it to the release branch and downmerge it.

### Downmerging a release branch into `main`

1. Cut a branch from the release branch, for example `downmerge/v3.20.x-to-main`.
2. Open a pull request from it into `main`, titled `[CHORE] Downmerge vX.Y.x to main`, and list the pull requests it carries in the description.
3. If it conflicts with `main`, merge `main` into the downmerge branch and resolve the conflicts there, so the release branch is left unchanged.
4. Merge the pull request with a merge commit. A squash leaves the release branch's commits out of `main`'s history, so the next downmerge from the same branch lists them again and can conflict.

### Tagging work to a release

The target release of an issue or pull request is its GitHub milestone. Milestones are named for the package and version, for example `lexical-graph 3.19.0`.


## Code of Conduct
This project has adopted the [Amazon Open Source Code of Conduct](https://aws.github.io/code-of-conduct).
For more information see the [Code of Conduct FAQ](https://aws.github.io/code-of-conduct-faq) or contact
opensource-codeofconduct@amazon.com with any additional questions or comments.


## Security issue notifications
If you discover a potential security issue in this project we ask that you notify AWS/Amazon Security via our [vulnerability reporting page](http://aws.amazon.com/security/vulnerability-reporting/). Please do **not** create a public github issue.


## Licensing

See the [LICENSE](LICENSE) file for our project's licensing. We will ask you to confirm the licensing of your contribution.
