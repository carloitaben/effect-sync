import type { AccessRole } from "./AccessRole.ts"

export type PermissionStatus =
  | { readonly _tag: "Checking" }
  | {
      readonly _tag: "Member"
      readonly role: AccessRole
      readonly refreshError: string | undefined
    }
  | {
      readonly _tag: "NoAccess"
      readonly refreshError: string | undefined
    }
  | { readonly _tag: "Unavailable"; readonly error: string }
