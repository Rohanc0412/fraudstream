/** Store an analyst's verdict on a transaction. */
import { postJson } from "@/api/apiRequest";

export type Label = "fraud" | "legit";

export function storeLabel(transNum: string, label: Label): Promise<void> {
  return postJson("/api/labels", { trans_num: transNum, label });
}
