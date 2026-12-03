import * as Schema from "effect/Schema"

export interface Any {
  readonly name: string
  readonly version: number
  readonly key: Schema.Top
  readonly schema: Schema.Top
}

export const make = <
  const Name extends string,
  const Version extends number,
  Key extends Schema.Top,
  Value extends Schema.Top,
>(
  name: Name,
  options: {
    readonly version: Version
    readonly key: Key
    readonly schema: Value
  },
) => Object.freeze({ name, ...options })

export type Key<M extends Any> = M["key"]["Type"]
export type Value<M extends Any> = M["schema"]["Type"]
