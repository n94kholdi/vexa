"use client";
/** Bot account picker — when the caller has more than one usable saved account for the meeting's
 *  platform, choose which one the bot joins as. Shows nothing when there is no real choice. */
import { useEffect, useId, useMemo, useState } from "react";
import { useFeature } from "../platform/features";
import { BOT_ACCOUNTS_CHANGED, listBotAccounts, usableBotAccounts, type SavedBotAccount } from "./botAccounts";
import "./botAccountPicker.css";

/** The caller's saved bot accounts, read once and re-read when a session saves or deletes one. */
export function useSavedBotAccounts(): SavedBotAccount[] {
  const enabled = useFeature("browser_bots");
  const [accounts, setAccounts] = useState<SavedBotAccount[]>([]);
  useEffect(() => {
    if (!enabled) { setAccounts([]); return; }
    let alive = true;
    const load = () => { void listBotAccounts().then((next) => { if (alive) setAccounts(next); }); };
    load();
    const changed = () => load();
    window.addEventListener(BOT_ACCOUNTS_CHANGED, changed);
    return () => { alive = false; window.removeEventListener(BOT_ACCOUNTS_CHANGED, changed); };
  }, [enabled]);
  return accounts;
}

export function BotAccountPicker({ platform, value, onChange, disabled, label = "Bot account" }: {
  platform: string | null | undefined;
  value: string;
  onChange: (accountId: string) => void;
  disabled?: boolean;
  label?: string;
}) {
  const id = useId();
  const accounts = useSavedBotAccounts();
  const options = useMemo(() => usableBotAccounts(accounts, platform), [accounts, platform]);
  const ids = options.map((a) => a.id).join("|");
  useEffect(() => {
    if (value && !ids.split("|").includes(value)) onChange("");
  }, [ids, value, onChange]);

  if (options.length < 2) return null;
  const baseLabel = (a: SavedBotAccount) => `${a.display_name}${a.owner === "company" ? " (Company)" : ""}`;
  const counts = new Map<string, number>();
  for (const a of options) counts.set(baseLabel(a), (counts.get(baseLabel(a)) ?? 0) + 1);
  return (
    <div className="vx-bot-account">
      <label htmlFor={id} className="vx-bot-account-label">{label}</label>
      <select id={id} aria-label={label} className="vx-bot-account-select" disabled={disabled}
        value={options.some((a) => a.id === value) ? value : ""} onChange={(e) => onChange(e.target.value)}>
        <option value="">Automatic (newest)</option>
        {options.map((a) => {
          const base = baseLabel(a);
          return <option key={a.id} value={a.id}>
            {(counts.get(base) ?? 0) > 1 ? `${base} · ${a.id.slice(0, 6)}` : base}
          </option>;
        })}
      </select>
    </div>
  );
}
