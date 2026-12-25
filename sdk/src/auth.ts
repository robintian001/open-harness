/**
 * `POST /auth/token` helper (§24.3, M5).
 *
 * The server self-mints JWT access tokens; this wraps that route so a caller can
 * obtain a bearer before opening the WebSocket. Kept separate from the client
 * because token minting is plain HTTP, not a JSON-RPC frame.
 */
import type { TokenResponse } from "./types.js";

/** A minimal `fetch` shape so the helper works under Node, the browser and tests. */
export type FetchLike = (
  input: string,
  init?: {
    method?: string;
    headers?: Record<string, string>;
    body?: string;
  },
) => Promise<{ ok: boolean; status: number; text: () => Promise<string> }>;

export interface FetchTokenOptions {
  /** The subject (tenant) to mint for. Defaults server-side when omitted. */
  subject?: string;
  /** Optional tenant scope claim; falls back to the subject server-side. */
  scope?: string;
  /** Bootstrap secret guarding the mint route, sent as a bearer. */
  bootstrapToken?: string;
  fetchImpl?: FetchLike;
}

/**
 * Mint an access token from a running server's `/auth/token` route.
 * Throws on a non-2xx response (e.g. 503 when no signing key is configured,
 * or 401 when a bootstrap token is required but missing/mismatched).
 */
export async function fetchToken(
  baseUrl: string,
  opts: FetchTokenOptions = {},
): Promise<TokenResponse> {
  const doFetch =
    opts.fetchImpl ?? (globalThis.fetch as unknown as FetchLike | undefined);
  if (!doFetch) {
    throw new Error("no fetch implementation available; pass opts.fetchImpl");
  }
  const url = `${baseUrl.replace(/\/+$/, "")}/auth/token`;
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (opts.bootstrapToken) headers.authorization = `Bearer ${opts.bootstrapToken}`;
  const body = JSON.stringify({
    ...(opts.subject ? { subject: opts.subject } : {}),
    ...(opts.scope ? { scope: opts.scope } : {}),
  });
  const resp = await doFetch(url, { method: "POST", headers, body });
  const text = await resp.text();
  if (!resp.ok) {
    throw new Error(`auth/token failed: ${resp.status} ${text}`);
  }
  return JSON.parse(text) as TokenResponse;
}
