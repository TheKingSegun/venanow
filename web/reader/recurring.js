// reader/recurring.js: subscription and repeat payment detection, ported from pipeline/recurring.py.

const KNOWN = [
  ["netflix", "Netflix"], ["spotify", "Spotify"], ["apple music", "Apple Music"], ["apple tv", "Apple TV+"], ["dstv", "DStv"],
  ["gotv", "GOtv"], ["showmax", "Showmax"], ["starplus", "Star+"], ["chatgpt", "ChatGPT Plus"], ["openai", "OpenAI"],
  ["adobe", "Adobe CC"], ["canva", "Canva Pro"], ["microsoft 365", "Microsoft 365"], ["google one", "Google One"],
  ["google workspace", "Google Workspace"], ["amazon prime", "Amazon Prime"], ["dropbox", "Dropbox"], ["notion", "Notion"],
  ["slack", "Slack"], ["zoom", "Zoom"], ["linkedin", "LinkedIn Premium"], ["vpn", "VPN Service"], ["antivirus", "Antivirus"],
];

// Python round(): halves go to the even neighbour
export function pyRound(x) {
  const f = Math.floor(x), d = x - f;
  if (Math.abs(d - 0.5) < 1e-9) return f % 2 === 0 ? f : f + 1;
  return Math.round(x);
}
const mean = (a) => a.reduce((s, v) => s + v, 0) / a.length;
const std = (a) => { const m = mean(a); return Math.sqrt(mean(a.map((v) => (v - m) ** 2))); };
const dayNo = (iso) => Date.UTC(+iso.slice(0, 4), +iso.slice(5, 7) - 1, +iso.slice(8, 10)) / 86400000;

export function merchantKey(desc) {
  let d = String(desc).toLowerCase();
  d = d.replace(/\b(pos|atm|trf|transfer|payment|purchase|via|from|to|online|card|web|mobile)\b/g, "");
  d = d.replace(/[^a-z\s]/g, "");
  return d.split(/\s+/).filter(Boolean).join(" ").slice(0, 40);
}

function regular(gaps) {
  if (!gaps.length) return false;
  const avg = mean(gaps), sd = std(gaps);
  return [7, 14, 28, 30, 31, 90, 365].some((iv) => Math.abs(avg - iv) / iv <= 0.35 && sd <= iv * 0.4);
}

/** Adds is_recurring and recurring_group to each row (in place). */
export function detectRecurring(rows) {
  for (const r of rows) { r.is_recurring = false; r.recurring_group = null; }
  for (const [kw, name] of KNOWN) for (const r of rows) {
    if (r.description.toLowerCase().includes(kw)) { r.is_recurring = true; r.recurring_group = name; }
  }
  const groups = new Map();
  for (const r of rows) {
    if (r.tx_type !== "debit") continue;
    const key = merchantKey(r.description) + "\u0000" + pyRound(r.amount / 100) * 100;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(r);
  }
  for (const [key, g] of groups) {
    if (g.length < 2) continue;
    const days = g.map((r) => dayNo(r.tx_date)).sort((a, b) => a - b);
    const gaps = days.slice(1).map((d, i) => d - days[i]);
    if (regular(gaps)) {
      const name = key.split("\u0000")[0].replace(/[A-Za-z]+/g, (w) => w[0].toUpperCase() + w.slice(1).toLowerCase()).trim();
      for (const r of g) { r.is_recurring = true; r.recurring_group = name; }
    }
  }
  return rows;
}
