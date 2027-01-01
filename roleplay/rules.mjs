// The game's rules. Nothing here talks to the AI, and the AI cannot change
// anything here: it is only told what the dice already decided.
import { randomInt } from "node:crypto";

// Same numbers as netlify/functions/resolve-breakthrough-battle.js.
export const HEAVEN_POWER = {
  1: 20, 2: 40, 3: 70, 4: 110, 5: 160, 6: 220, 7: 290, 8: 370, 9: 460, 10: 600
};
export const ROLL_MODIFIERS = { 1: 0.5, 2: 0.75, 3: 1.0, 4: 1.0, 5: 1.5, 6: 2.0 };

// Same names as REALM_MAP in netlify/functions/load-dashboard-state.js.
export const REALMS = {
  1: "Mortal Realm", 2: "Qi Gathering Realm", 3: "Foundation Realm",
  4: "Core Formation Realm", 5: "Nascent Soul Realm", 6: "Soul Transformation Realm",
  7: "Void Refinement Realm", 8: "Body Integration Realm", 9: "Mahayana Realm",
  10: "Tribulation Realm"
};

export const STATS = ["vitality", "will", "resonance", "insight"];
export const PATHS = {
  body: { name: "Body Tempering", stat: "vitality" },
  sword: { name: "Sword Heart", stat: "will" },
  spirit: { name: "Spirit Melody", stat: "resonance" },
  scholar: { name: "Dao Scholar", stat: "insight" }
};
export const INSIGHTS_NEEDED = 3;

export const d6 = () => randomInt(1, 7);

export function newCultivator(path) {
  if (!Object.hasOwn(PATHS, path)) throw new Error("Unknown path");
  const sheet = { realm: 1, insights: 0 };
  for (const stat of STATS) sheet[stat] = PATHS[path].stat === stat ? 18 : 9;
  return sheet;
}

// A test of one stat: d6 plus 0 to 2, depending on how the stat compares with
// the realm. 5 or more succeeds, 3 or 4 succeeds at a cost, less fails.
export function testStat(sheet, stat, roll = d6()) {
  if (!STATS.includes(stat)) throw new Error("Unknown stat");
  const bonus = Math.min(2, Math.floor((sheet[stat] / HEAVEN_POWER[sheet.realm]) * 2));
  const total = roll + bonus;
  const outcome = total >= 5 ? "success" : total >= 3 ? "cost" : "failure";
  const gain = { success: 5, cost: 2, failure: 0 }[outcome];
  const next = { ...sheet, [stat]: sheet[stat] + gain };
  if (outcome === "success") next.insights = Math.min(INSIGHTS_NEEDED, sheet.insights + 1);
  return { sheet: next, result: { type: "test", stat, roll, bonus, total, outcome, gain } };
}

export const canBreakThrough = (sheet) => sheet.insights >= INSIGHTS_NEEDED && sheet.realm < 10;

// The Ascendant Path's own tribulation formula.
export function breakThrough(sheet, roll = d6()) {
  if (!canBreakThrough(sheet)) throw new Error("Not ready to break through");
  const base = sheet.vitality * 0.2 + sheet.will * 0.3 + sheet.resonance * 0.25 + sheet.insight * 0.25;
  const power = Math.round(base * ROLL_MODIFIERS[roll] * 100) / 100;
  const heaven = HEAVEN_POWER[sheet.realm];
  const success = power >= heaven;
  const gap = heaven - power;
  const severity = success ? null : gap <= heaven * 0.2 ? "stable" : gap <= heaven * 0.5 ? "minor" : "severe";
  const next = { ...sheet, insights: 0, realm: sheet.realm + (success ? 1 : 0) };
  return {
    sheet: next,
    result: { type: "breakthrough", roll, power, heaven, outcome: success ? "success" : "failure", severity, realm: REALMS[next.realm] }
  };
}

const cap = (s) => s[0].toUpperCase() + s.slice(1);
export function describe(r) {
  if (!r) return "";
  if (r.type === "test") {
    const end = { success: "success", cost: "success, but at a cost", failure: "failure" }[r.outcome];
    return `${cap(r.stat)} test: rolled ${r.roll}${r.bonus ? ` + ${r.bonus}` : ""} = ${r.total}, ${end}`;
  }
  return r.outcome === "success"
    ? `Breakthrough: rolled ${r.roll}, power ${r.power} against Heaven's ${r.heaven}. Success! Now in the ${r.realm}`
    : `Breakthrough: rolled ${r.roll}, power ${r.power} against Heaven's ${r.heaven}. Failed (${r.severity} backlash)`;
}
