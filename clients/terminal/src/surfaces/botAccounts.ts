/** Saved bot accounts — signed-in browser profiles a meeting bot can join as (ADR-0049).
 *  A sender lists them with `GET /api/bot-accounts` and passes the chosen id on `POST /api/bots`.
 *  No choice omits the field, so meeting-api picks the caller's default account. */

/** Bot accounts changed (a session saved one, one was deleted) — lists re-read. */
export const BOT_ACCOUNTS_CHANGED = "vexa:bot-accounts-changed";

export type BotAccountPlatform = "google" | "microsoft" | "zoom";

export type SavedBotAccount = {
  id: string;
  owner: string;
  platform: string;
  display_name: string;
  state: "ok" | "signed_out" | string;
  usable?: boolean;
  mine?: boolean;
};

const MEETING_PLATFORM: Record<string, BotAccountPlatform> = {
  google_meet: "google",
  teams: "microsoft",
  zoom: "zoom",
};

/** The bot-account platform for a meeting's platform slug, or null when none can join signed in. */
export function botAccountPlatform(meetingPlatform: string | null | undefined): BotAccountPlatform | null {
  return meetingPlatform ? MEETING_PLATFORM[meetingPlatform] ?? null : null;
}

/** Accounts this person can send to a meeting on `meetingPlatform`: signed in, usable, same platform. */
export function usableBotAccounts(
  accounts: readonly SavedBotAccount[],
  meetingPlatform: string | null | undefined,
): SavedBotAccount[] {
  const platform = botAccountPlatform(meetingPlatform);
  if (!platform) return [];
  return accounts.filter((a) => a.platform === platform && a.state === "ok" && a.usable !== false);
}

/** The `POST /bots` field for the chosen account. Empty means "let meeting-api pick the default". */
export function botAccountField(accountId: string): { bot_account?: string } {
  return accountId ? { bot_account: accountId } : {};
}

/** Read the caller's saved bot accounts. A deployment without them answers non-OK: treat as none. */
export async function listBotAccounts(f: typeof fetch = fetch): Promise<SavedBotAccount[]> {
  try {
    const r = await f("/api/bot-accounts", { cache: "no-store" });
    if (!r.ok) return [];
    const data = await r.json();
    return Array.isArray(data?.accounts) ? data.accounts as SavedBotAccount[] : [];
  } catch {
    return [];
  }
}
