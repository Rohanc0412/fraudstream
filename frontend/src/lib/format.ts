/** Turn values of the API into the text that the ledger shows. */

const NOT_RECORDED = "–";

const dollars = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });

type FeatureValue = number | string | undefined;

function formatNumber(value: FeatureValue, format: (number: number) => string): string {
  return typeof value === "number" ? format(value) : NOT_RECORDED;
}

/** Date and time in UTC, the time zone of the events. */
export function formatTime(iso: string): string {
  return new Date(iso).toISOString().slice(0, 19).replace("T", " ");
}

export function formatScore(score: number): string {
  return score.toFixed(4);
}

export function formatAmount(value: FeatureValue): string {
  return formatNumber(value, (amount) => dollars.format(amount));
}

export function formatCount(value: FeatureValue): string {
  return formatNumber(value, (count) => count.toFixed(0));
}

export function formatDistance(value: FeatureValue): string {
  return formatNumber(value, (km) => `${km.toFixed(1)} km`);
}

export function formatText(value: FeatureValue): string {
  return value === undefined ? NOT_RECORDED : String(value);
}

/** A negative number of seconds means that the card has no earlier transaction. */
export function formatSinceLast(value: FeatureValue): string {
  return formatNumber(value, (seconds) =>
    seconds < 0 ? "first transaction" : `${(seconds / 3600).toFixed(1)} h`,
  );
}
