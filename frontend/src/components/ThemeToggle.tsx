import { Button } from "@/components/ui/Button";
import { useTheme } from "@/hooks/useTheme";

export function ThemeToggle() {
  const { theme, toggleTheme } = useTheme();
  return (
    <Button variant="outline" size="small" onClick={toggleTheme}>
      {theme === "paper" ? "Carbon copy" : "Paper"}
    </Button>
  );
}
