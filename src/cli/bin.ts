#!/usr/bin/env node
import { runCli } from './run-cli.js';

process.on('unhandledRejection', (reason) => {
  console.error('Unhandled rejection:', reason);
  process.exit(1);
});

runCli(process.argv.slice(2))
  .then((exitCode) => process.exit(exitCode))
  .catch((error: unknown) => {
    console.error('kafka-connect-toolkit failed to start:', error);
    process.exit(1);
  });
