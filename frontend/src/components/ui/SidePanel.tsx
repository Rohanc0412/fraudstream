import { Dialog } from "radix-ui";
import type { ReactNode } from "react";

import { Button } from "@/components/ui/Button";

interface SidePanelProps {
  title: string;
  description: ReactNode;
  /** What stands out in the header. */
  mark: ReactNode;
  children: ReactNode;
  footer: ReactNode;
  onClose: () => void;
  /** Move the focus, because the element that opened the panel may be gone. */
  onClosed: () => void;
}

/** A sheet laid over the right side of the page. */
export function SidePanel({
  title,
  description,
  mark,
  children,
  footer,
  onClose,
  onClosed,
}: SidePanelProps) {
  return (
    <Dialog.Root
      open
      onOpenChange={(isOpen) => {
        if (!isOpen) {
          onClose();
        }
      }}
    >
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 bg-veil" />
        <Dialog.Content
          className="fixed inset-y-0 right-0 flex w-full max-w-panel flex-col border-l border-ink bg-paper"
          onCloseAutoFocus={(event) => {
            event.preventDefault();
            onClosed();
          }}
        >
          <header className="flex items-start justify-between gap-group border-b border-ink px-section py-group">
            <div>
              <div className="mb-snug flex items-center gap-group">
                <Dialog.Title className="font-serif text-title font-medium">{title}</Dialog.Title>
                {mark}
              </div>
              <Dialog.Description className="font-mono text-body break-all text-ink-faded">
                {description}
              </Dialog.Description>
            </div>
            <Dialog.Close asChild>
              <Button variant="outline" size="small">
                Close
              </Button>
            </Dialog.Close>
          </header>
          <div className="grow overflow-y-auto px-section py-group">{children}</div>
          <footer className="border-t border-ink px-section py-group">{footer}</footer>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}
