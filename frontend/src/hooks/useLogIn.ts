import { useMutation, useQueryClient } from "@tanstack/react-query";

import { logIn } from "@/api/session";

/** Log in and forget what an earlier session has read. */
export function useLogIn(onLoggedIn: () => void) {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: logIn,
    onSuccess: () => {
      queryClient.removeQueries();
      onLoggedIn();
    },
  });
}
