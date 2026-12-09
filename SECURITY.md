# Security policy

## Supported versions

| Version | Supported |
| ------- | --------- |
| 1.x     | Yes       |
| < 1.0   | No        |

Security fixes are released as patch versions of the latest minor release.

## Reporting a vulnerability

**Do not open a public issue for a security problem.**

Report it privately through GitHub:
[Security → Report a vulnerability](https://github.com/Finverity/kafka-connect-toolkit/security/advisories/new).

Please include:

- the affected version and how you run it (CLI or library, secret provider);
- a description of the issue and its impact;
- steps to reproduce, or a proof of concept;
- any suggested fix.

We acknowledge reports within 5 working days, keep you informed of the progress, and credit you in
the advisory unless you prefer otherwise. Please give us reasonable time to release a fix before
disclosing the issue publicly.

## Scope

In scope: the code of this repository and the published package — for example credential leakage
through logs, `render` or `plan` output, injection through configuration values into SQL or REST
calls, path traversal in the Kubernetes secret provider, or unsafe defaults.

Out of scope: vulnerabilities of Kafka, Kafka Connect, Debezium, PostgreSQL or the connector plugins
themselves (report those upstream), and deployments that expose the Kafka Connect REST API without
authentication.

## Handling secrets

The toolkit writes database and Kafka credentials into connector configurations, because Kafka
Connect needs them. Kafka Connect stores them in its config topic and returns them from
`GET /connectors/<name>/config`. To limit exposure:

- keep credentials out of YAML — use environment variables or a [secret provider](docs/secret-providers.md);
- restrict access to the Kafka Connect REST API and to its internal topics;
- consider a Kafka Connect `ConfigProvider` (`${file:…}`, `${env:…}`) through
  `custom_connector_properties` so secrets never reach the REST API;
- share `render` and `plan` output (masked) rather than the stored configuration, and never commit
  `render --show-secrets` output.
