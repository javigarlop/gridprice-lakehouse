# Security

gridprice-lakehouse is a portfolio and learning project, not a production system. The
open-source twin is meant to run locally in Docker Compose; bind its services to `127.0.0.1`
and don't expose the stack to a network you don't trust. The Databricks target runs on a
personal Free Edition workspace.

Secrets, such as the ENTSO-E API token, live in a git-ignored `.env` locally and in GitHub
Actions secrets in CI. The values in `.env.example` are placeholders.

All personal data in the project is synthetic; see [PRIVACY.md](PRIVACY.md).

## Reporting a vulnerability

Please report a vulnerability privately through
[GitHub's private vulnerability reporting](https://github.com/javigarlop/gridprice-lakehouse/security/advisories/new)
rather than a public issue. Include what you found, how to reproduce it and the commit you
tested. I'll reply as soon as I can; this is a one-person project, so there is no fixed
response time.

Only the latest commit on `main` is supported.
