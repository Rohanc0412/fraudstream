/** Made-up answers of the console API, the same on every run. Reasons are worded as in config/reason_text.yaml. */
import type { DecisionEvent } from "@/api/decisions";
import type { ModelStatus } from "@/api/modelStatus";

const CATEGORIES = ["grocery_pos", "gas_transport", "shopping_net", "home", "misc_pos", "travel"];
const FIRST_TS = Date.UTC(2020, 6, 14, 22, 41, 7);

/** ID in the form of the data set: 32 hexadecimal digits. */
function makeTransNum(index: number): string {
  let state = index + 1;
  return Array.from({ length: 32 }, () => {
    state = (state * 48271) % 2147483647;
    return (state % 16).toString(16);
  }).join("");
}

type Flagged = Pick<DecisionEvent, "decision" | "score"> & {
  amt: number;
  category: string;
  reasons: [string, number | string, number, string][];
};

const FLAGGED: Flagged[] = [
  {
    decision: "decline",
    score: 0.9731,
    amt: 1129.47,
    category: "shopping_net",
    reasons: [
      ["amt_to_card_avg", 14.2, 3.1, "Amount 14.2x card average"],
      ["hour", 22, 1.4, "Time of day 22:00 to 22:59 UTC"],
      ["cnt_24h", 6, 0.8, "Transactions in the last 24 hours: 6"],
    ],
  },
  {
    decision: "review",
    score: 0.0412,
    amt: 311.8,
    category: "grocery_pos",
    reasons: [
      ["sum_amt_1h", 640.2, 1.9, "1-hour spend 8.0x card average"],
      ["amt", 311.8, 1.2, "Amount $311.80"],
      ["dist_km", 74.1, -0.4, "Merchant 74 km from home (lowers the risk)"],
    ],
  },
  {
    decision: "decline",
    score: 0.7954,
    amt: 1540.15,
    category: "misc_net",
    reasons: [
      ["amt", 1540.15, 2.8, "Amount $1,540.15"],
      ["amt_to_card_avg", 28.8, 2.2, "Amount 28.8x card average"],
      ["category", "misc_net", 0.9, "Merchant category misc_net"],
    ],
  },
  {
    decision: "review",
    score: 0.0388,
    amt: 18.06,
    category: "gas_transport",
    reasons: [
      ["cnt_1h", 5, 2.1, "Transactions in the last hour: 5"],
      ["max_amt_24h", 902.11, 1.1, "Largest amount in the last 24 hours $902.11"],
      ["amt", 18.06, -0.6, "Amount $18.06 (lowers the risk)"],
    ],
  },
];

function makeDecision(index: number, flagged?: Flagged): DecisionEvent {
  const amt = flagged?.amt ?? 4 + ((index * 3791) % 14000) / 100;
  return {
    trans_num: makeTransNum(index),
    ts: new Date(FIRST_TS - index * 47_000).toISOString(),
    features: {
      amt,
      category: flagged?.category ?? CATEGORIES[index % CATEGORIES.length] ?? "home",
      hour: 22,
      dist_km: 74.1 + index,
      cnt_1h: 5,
      sum_amt_1h: 640.2,
      max_amt_1h: 311.8,
      cnt_24h: 6,
      sum_amt_24h: 1012.45,
      max_amt_24h: 902.11,
      cnt_7d: 21,
      sum_amt_7d: 2304.9,
      max_amt_7d: 902.11,
      amt_to_card_avg: 14.2,
      secs_since_last: 1260,
    },
    score: flagged?.score ?? ((index * 37) % 90) / 10_000,
    decision: flagged?.decision ?? "approve",
    model_version: index % 9 === 4 ? "13" : "12",
    model_role: index % 9 === 4 ? "challenger" : "champion",
    reasons: (flagged?.reasons ?? []).map(([feature, value, shap, text]) => ({
      feature,
      value,
      shap,
      text,
    })),
  };
}

/** Decisions as the stream sends them, newest first; every fifth one is flagged. */
export const feedDecisions = Array.from({ length: 30 }, (_, index) =>
  makeDecision(
    index,
    index % 5 === 1 ? FLAGGED[Math.floor(index / 5) % FLAGGED.length] : undefined,
  ),
);

/** Open cases, newest first. */
export const openCases = Array.from({ length: 24 }, (_, index) =>
  makeDecision(100 + index * 13, FLAGGED[(index * 7 + (index >> 2)) % FLAGGED.length]),
);

export const modelStatus: ModelStatus = {
  champion_version: "12",
  challenger_version: "13",
  canary_pct: 10,
  shadow: false,
  open_alerts: [
    {
      name: "LiveCaptureRateLow",
      severity: "warning",
      summary: "The live model catches less fraud than on its holdout",
      active_since: "2026-12-28T10:04:12Z",
    },
  ],
};
