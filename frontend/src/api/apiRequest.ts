/** Send requests to the console API with the session cookie, and turn error answers into ApiError. */

class ApiError extends Error {
  readonly status: number;

  constructor(path: string, status: number) {
    super(`${path} answered ${status}`);
    this.name = "ApiError";
    this.status = status;
  }
}

/** Tell whether a request failed because nobody is logged in, or with a wrong password. */
export function isUnauthorized(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

async function send(path: string, init?: RequestInit): Promise<Response> {
  const response = await fetch(path, { ...init, credentials: "include" });
  if (!response.ok) {
    throw new ApiError(path, response.status);
  }
  return response;
}

export async function getJson<T>(path: string, signal: AbortSignal): Promise<T> {
  const response = await send(path, { signal });
  return (await response.json()) as T;
}

export async function postJson(path: string, body: unknown): Promise<void> {
  await send(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}
