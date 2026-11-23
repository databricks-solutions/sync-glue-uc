# Contributing

Thank you for helping improve sync-glue-uc.

- **Bugs and feature requests**: open a GitHub issue with what you expected, what happened, your (redacted)
  `sync_config`, and the relevant Lambda or job log lines.
- **Code changes**: fork, branch, and open a pull request against `main`. Keep each PR to one concern. The
  maintainers in [`.github/CODEOWNERS`](.github/CODEOWNERS) review every PR.

## Development

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
cd tests && ../.venv/bin/python -m pytest -q
terraform -chdir=terraform init -backend=false && terraform -chdir=terraform validate
```

- Add or update unit tests with every behaviour change.
- Keep both directions consistent: naming logic belongs in `src/common/uc_glue_sync_common`, never in one component.
- Never hard-code account IDs, regions, catalog names or credentials; add an input and document it in
  `CONFIGURATION.md`.
- For changes to the Lambdas, jobs or Terraform, run the relevant `e2e/` scenarios against a sandbox and mention the
  results in the PR.

## Releases

Maintainers cut releases by tagging `main` with `vX.Y.Z` (semantic versioning). The `release` workflow builds the
release in CI after the tests, secret scan and dependency audit pass. Do not upload release assets by hand.

## Security

Do not open issues for vulnerabilities; see [SECURITY.md](SECURITY.md). Every PR runs a gitleaks scan of the full
history and a `pip-audit` of all Python dependencies, including what is packaged into each Lambda.
