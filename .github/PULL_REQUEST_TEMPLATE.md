## What and why

<!-- What does this change, and why is it needed? Link the issue: Closes #123 -->

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Documentation
- [ ] Refactoring / maintenance
- [ ] Breaking change

## Impact on existing connectors

<!-- Does this change the properties or names of generated connectors? Existing users will see those
connectors updated (or recreated under a new name) on their next `sync`. Write "None" if not. -->

## How it was tested

<!-- Unit tests, `npm run test:e2e`, manual runs against a cluster, ... -->

## Checklist

- [ ] Tests added or updated, written before the change
- [ ] `npm run lint && npm run format:check && npm run typecheck && npm test && npm run build` pass
- [ ] `npm run test:e2e` passes, if connector generation, sync, snapshots, `prepare` or the doctor changed
- [ ] `README.md` / `docs/` updated for every new or changed command, option or environment variable
- [ ] `CHANGELOG.md` entry under `[Unreleased]`
- [ ] No secrets in code, tests, fixtures or examples
