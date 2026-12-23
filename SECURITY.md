# Security Policy

This policy covers Morphium and PoppyDB. For securing your own deployment, see the
[Security Guide](docs/security-guide.md).

## Supported versions

| Version | Security fixes |
|---------|----------------|
| [Latest release](https://github.com/sboesebeck/morphium/releases/latest) | Yes |
| All older releases | No, please upgrade |
| Snapshots and pre-releases | No |

Fixes ship in a new release and are not backported.

## Reporting a vulnerability

**Please do not open a public issue, pull request or discussion for a security problem.**

Use GitHub's private reporting form instead:
[**Report a vulnerability**](https://github.com/sboesebeck/morphium/security/advisories/new).
You need a GitHub account. The report is visible only to you and the maintainers.

Please include:

- the affected version, driver (e.g. pooled, single-connection, in-memory) or PoppyDB setup
- what an attacker can do, and what access they need
- steps to reproduce, ideally a minimal example
- a suggested fix or workaround, if you have one

Leave out real credentials, production data and personal data, even in a private report.

If you are not sure whether something is a security problem, report it privately anyway.

## What happens next

| Step | Target |
|------|--------|
| We acknowledge your report | within 7 days |
| We send a first assessment | within 14 days |
| We publish the details | once a fix is released, at the latest 90 days after the report |

We work on the fix with you in the private report and agree on the publication date there. Please keep the
details private until then. We then publish a GitHub security advisory and credit you, unless you prefer
to stay anonymous.
