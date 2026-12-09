# Contributing

Thank you for helping improve the Kafka Connect Toolkit. Bug reports, documentation fixes and pull
requests are all welcome. By taking part you agree to follow the [Code of Conduct](CODE_OF_CONDUCT.md).

## Before you start

- **Bugs**: search the [issues](https://github.com/Finverity/kafka-connect-toolkit/issues) first,
  then open one with the bug template — versions, the command, the `render` output of the affected
  connector (masked, never `--show-secrets`) and the log with `-d`.
- **Features**: open an issue to agree on the shape before writing a large change. Connector
  properties are a contract with running clusters: a change to a generated property updates every
  existing connector on the next `sync`.
- **Security issues**: do not open a public issue — see [SECURITY.md](SECURITY.md).

## Development setup

Requirements: Node.js 20+ and npm; Docker for the end-to-end suite.

```bash
git clone https://github.com/Finverity/kafka-connect-toolkit.git
cd kafka-connect-toolkit
npm ci
```

| Command             | What it does                                                     |
| ------------------- | ---------------------------------------------------------------- |
| `npm run lint`      | ESLint (TypeScript rules, no `any`, no `console` except `error`) |
| `npm run format`    | Prettier, writing changes (`format:check` only checks)           |
| `npm run typecheck` | `tsc --noEmit`                                                   |
| `npm test`          | Unit tests (Vitest)                                              |
| `npm run test:cov`  | Unit tests with coverage                                         |
| `npm run build`     | Compile to `dist/`                                               |
| `npm run e2e:up`    | Start PostgreSQL, Kafka and Kafka Connect in Docker              |
| `npm run test:e2e`  | Run the CLI from `dist/` against that stack (build first)        |
| `npm run e2e:down`  | Stop the stack and remove its volumes                            |

Run the CLI from your checkout with `node dist/cli/bin.js …` after `npm run build`, or
`npx kafka-connect-toolkit …` from the repository root.

## Making a change

1. Branch from `main`.
2. Write the test first. Unit tests live in `__tests__/` next to the source (`src/**/__tests__/*.test.ts`)
   and mock every external system (Kafka Connect, PostgreSQL, Kafka, secret stores). Behaviour that
   only a real cluster can show belongs in `test/e2e/`.
3. Keep the code style: TypeScript strict, ES modules, no `any`, small single-purpose functions,
   named constants for magic strings. Property names in configuration types stay `snake_case`,
   matching the YAML.
4. Update the documentation in the same pull request — `README.md` and `docs/` describe what the code
   does, and the code decides when they disagree. Every command, option and environment variable
   you add must be documented; every one you remove must disappear from the docs.
5. Add an entry under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md).
6. Before pushing:

   ```bash
   npm run lint && npm run format:check && npm run typecheck && npm test && npm run build
   ```

   If you touched connector generation, sync, snapshots, `prepare` or the doctor, run the end-to-end
   suite too.

## Pull requests

- One logical change per pull request; describe what changed and why, and how you tested it.
- Call out anything that changes **generated connector properties or names**: existing users will
  see those connectors updated (or renamed: created and pruned) on their next `sync`.
- CI runs lint, format, type check, unit tests with coverage and a package-contents check on Node 20,
  22 and 24, then the end-to-end suite. All must pass.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/)
  (`feat: …`, `fix: …`, `docs: …`).

## Releases

Maintainers release by tagging: see [Release process](README.md#release-process).

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
