// Small helpers for the deploy scripts: run the AWS CLI and read the target from env vars.
import { spawnSync } from 'node:child_process';

/** Runs `aws ...args`, echoing the command; exits on failure. No argument may contain spaces. */
export function aws(...args) {
  if (args.some((a) => /\s/.test(a))) throw new Error(`Argument with spaces: ${args.join(' ')}`);
  console.log(`$ aws ${args.join(' ')}`);
  // On Windows the CLI is aws.cmd, which only resolves through a shell.
  const result = spawnSync('aws', args, { stdio: 'inherit', shell: process.platform === 'win32' });
  if (result.status !== 0) process.exit(result.status ?? 1);
}

/** A required environment variable (the Terraform outputs; GitHub repo variables in CI). */
export function env(name) {
  const value = process.env[name];
  if (!value) {
    console.error(`Set ${name} (see: terraform -chdir=infra/web output)`);
    process.exit(1);
  }
  if (/\s/.test(value)) {
    console.error(`${name} must not contain spaces`);
    process.exit(1);
  }
  return value;
}
