/**
 * Starts tests/fixtures/review_backend.py: a scorer, an API and a replay for one run. If CONSOLE_URL
 * names the console in the kind cluster, kind_review_backend.py uses those of the cluster instead.
 */
import { spawn } from "node:child_process";
import { once } from "node:events";
import { closeSync, mkdirSync, openSync } from "node:fs";
import path from "node:path";
import { createInterface } from "node:readline";

import type { Credentials } from "@/api/session";

const API_PORT = 4174;
export const API_ADDRESS = `http://127.0.0.1:${API_PORT}`;

/** Address of a console that runs already; without it, the tests start the build in dist/. */
export const CONSOLE_URL = process.env.CONSOLE_URL;

const PROGRAM = CONSOLE_URL
  ? ["tests.fixtures.kind_review_backend"]
  : ["tests.fixtures.review_backend", "--port", `${API_PORT}`];
const REPOSITORY = path.join(import.meta.dirname, "../..");

interface StoredLabel {
  trans_num: string;
  is_fraud: boolean;
  source: string;
}

/** Start the backend; its log goes to `logPath`. Call `stop` even if `login` fails. */
export function startReviewBackend(logPath: string) {
  mkdirSync(path.dirname(logPath), { recursive: true });
  const log = openSync(logPath, "w");
  const backend = spawn("uv", ["run", "python", "-m", ...PROGRAM], {
    cwd: REPOSITORY,
    // MLflow prints an emoji.
    env: { ...process.env, PYTHONUTF8: "1" },
    stdio: ["pipe", "pipe", log],
  });
  closeSync(log);
  const { stdin, stdout } = backend;
  if (!stdin || !stdout) {
    throw new Error("the backend has no pipes");
  }
  const exited = once(backend, "exit");
  const answers = createInterface({ input: stdout })[Symbol.asyncIterator]();

  const readAnswer = async <T>(): Promise<T> => {
    const answer = await answers.next();
    if (answer.done) {
      throw new Error(`the backend has stopped, see ${logPath}`);
    }
    return JSON.parse(answer.value) as T;
  };
  const ask = <T>(request: string): Promise<T> => {
    stdin.write(`${request}\n`);
    return readAnswer<T>();
  };

  return {
    /** Name and password of this run, as soon as the API answers. */
    login: readAnswer<Credentials>(),
    /** Replay one day, about 24 seconds; resolves to its size when every decision is stored. */
    replay: () => ask<number>("replay"),
    /** Read the labels table. */
    readLabels: () => ask<StoredLabel[]>("labels"),
    /** Delete everything the backend has made, and fail if that fails. */
    stop: async () => {
      stdin.end();
      const [code] = (await exited) as [number | null];
      if (code !== 0) {
        throw new Error(`the backend failed with code ${code}, see ${logPath}`);
      }
    },
  };
}
