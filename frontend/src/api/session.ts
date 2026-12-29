/** Log in. The session is an HttpOnly cookie, so scripts neither see nor store it. */
import { postJson } from "@/api/apiRequest";

export interface Credentials {
  username: string;
  password: string;
}

export function logIn(credentials: Credentials): Promise<void> {
  return postJson("/api/login", credentials);
}
