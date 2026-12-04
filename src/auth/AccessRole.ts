import * as Schema from "effect/Schema"

export const AccessRole = Schema.Literals(["owner", "editor", "viewer"])
export type AccessRole = typeof AccessRole.Type
