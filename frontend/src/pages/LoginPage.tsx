import type { SyntheticEvent } from "react";
import { useNavigate } from "react-router";

import { isUnauthorized } from "@/api/apiRequest";
import { ThemeToggle } from "@/components/ThemeToggle";
import { Button } from "@/components/ui/Button";
import { TextField } from "@/components/ui/TextField";
import { useLogIn } from "@/hooks/useLogIn";

export function LoginPage() {
  const navigate = useNavigate();
  const { mutate, error, isPending } = useLogIn(() => {
    void navigate("/", { replace: true });
  });

  const submit = (event: SyntheticEvent<HTMLFormElement>) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    mutate({
      username: form.get("username") as string,
      password: form.get("password") as string,
    });
  };

  return (
    <main className="mx-auto flex min-h-screen max-w-form flex-col justify-center px-group">
      <title>Log in · FraudStream</title>
      <div className="rule-double-t rule-double-b py-section">
        <h1 className="font-serif text-title font-bold">FraudStream</h1>
        <p className="mb-section text-ink-faded">Case ledger. Log in to open it.</p>
        <form onSubmit={submit} className="flex flex-col gap-group">
          <TextField label="Name" name="username" autoComplete="username" required />
          <TextField
            label="Password"
            name="password"
            type="password"
            autoComplete="current-password"
            required
          />
          {error ? (
            <p role="alert" className="font-semibold">
              {isUnauthorized(error)
                ? "Wrong name or password."
                : "The API does not answer. Start it with make api, then try again."}
            </p>
          ) : null}
          <Button variant="solid" size="large" type="submit" disabled={isPending}>
            Log in
          </Button>
        </form>
      </div>
      <div className="mt-group self-end">
        <ThemeToggle />
      </div>
    </main>
  );
}
