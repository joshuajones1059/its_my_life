import type { ComponentProps } from "react";
import { Slot } from "@radix-ui/react-slot";
import { cva, type VariantProps } from "class-variance-authority";
import { cn } from "../../lib/utils";

// The shadcn/ui Button primitive, styled with Pulse Atlas's theme tokens.
const buttonVariants = cva("inline-flex items-center justify-center", {
  variants: { size: { default: "", icon: "icon-button" } },
  defaultVariants: { size: "default" },
});

type ButtonProps = ComponentProps<"button"> & VariantProps<typeof buttonVariants> & { asChild?: boolean };

export function Button({ className, size, asChild, type = "button", ...props }: ButtonProps) {
  const Component = asChild ? Slot : "button";
  return <Component data-slot="button" type={asChild ? undefined : type} className={cn(buttonVariants({ size }), className)} {...props} />;
}
