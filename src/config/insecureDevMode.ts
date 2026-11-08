// One explicit switch for every insecure local-development shortcut.
//
// The convention: a security default
// may open only when INSECURE_DEV_MODE=true is set AND NODE_ENV is set to
// something other than 'production'. Hosts read the flag through this helper once at start-up and
// pass the answer down as plain options (`insecure: true`, `disabled: true`);
// libraries never read the environment themselves. An unset NODE_ENV counts
// as production for every security decision: the images that forgot to set it
// are exactly the ones that used to run open.

export const INSECURE_DEV_FLAG = 'INSECURE_DEV_MODE';

/** NODE_ENV is set and not 'production'; unset counts as production. */
function isDevNodeEnv(env: NodeJS.ProcessEnv): boolean {
  const n = (env['NODE_ENV'] ?? '').trim();
  return n !== '' && n !== 'production';
}

/** The explicit dev flag is on (trimmed, case-insensitive `true`), and this is not production. */
export function insecureDevMode(env: NodeJS.ProcessEnv = process.env): boolean {
  return (env[INSECURE_DEV_FLAG] ?? '').trim().toLowerCase() === 'true' && isDevNodeEnv(env);
}

/**
 * Boot gate for a named shortcut (the retired `MNS_INSECURE_CLUSTER`, …):
 * the shortcut is set but the dev flag is not, or this is production. Throws
 * so the process refuses to start instead of running open by accident.
 */
export function assertDevShortcutAllowed(shortcut: string, env: NodeJS.ProcessEnv = process.env): void {
  const value = (env[shortcut] ?? '').trim().toLowerCase();
  if (value !== 'true' && value !== '1') return;
  if (!isDevNodeEnv(env)) {
    throw new Error(`${shortcut}=${env[shortcut]} is not allowed in production (NODE_ENV unset or 'production')`);
  }
  if (!insecureDevMode(env)) {
    throw new Error(`${shortcut}=${env[shortcut]} requires ${INSECURE_DEV_FLAG}=true (local development only)`);
  }
}

let announced = false;
/**
 * Log the one loud line a process in dev mode must print at start-up (once per
 * process). Returns the mode so a host can write `const insecure = announceInsecureDevMode()`.
 */
export function announceInsecureDevMode(
  env: NodeJS.ProcessEnv = process.env,
  log: (line: string) => void = (line) => console.warn(line),
): boolean {
  const on = insecureDevMode(env);
  if (on && !announced) {
    announced = true;
    log(`[${INSECURE_DEV_FLAG}] insecure development mode is ON: authentication, authorization and signing shortcuts are enabled. Never set this in a deployed environment.`);
  }
  return on;
}

/** Test seam: forget that the start-up line was printed. */
export function resetInsecureDevModeAnnouncement(): void { announced = false; }

/** True for a bind address that only this machine can reach. */
export function isLoopbackHost(host: string): boolean {
  const h = host.trim().toLowerCase().replace(/^\[|\]$/g, '');
  return h === 'localhost' || h === '::1' || h === '::ffff:127.0.0.1' || /^127(\.\d{1,3}){3}$/.test(h);
}

/**
 * Host boot gate for the retired `MNS_INSECURE_CLUSTER` variable. It used to
 * open plaintext Raft; the one flag is now INSECURE_DEV_MODE=true. Setting the
 * old name (to anything) is a loud start-up failure, never silently ignored.
 */
export function assertRetiredInsecureClusterUnset(env: NodeJS.ProcessEnv = process.env): void {
  const v = env['MNS_INSECURE_CLUSTER'];
  if (v === undefined || v.trim() === '') return;
  throw new Error(
    `MNS_INSECURE_CLUSTER is retired and no longer read (it is set to "${v}"). ` +
    `Use ${INSECURE_DEV_FLAG}=true with NODE_ENV set to something other than production ` +
    'for a plaintext dev cluster, or configure CLUSTER_TLS_CERT / CLUSTER_TLS_KEY / CLUSTER_TLS_CA.',
  );
}
