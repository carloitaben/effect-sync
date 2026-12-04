/** DEV ONLY demo data, shared by the seed script and the UI selectors. */
export const DEV_USERS = ["alice", "bob", "charlie"] as const
export type DevUser = (typeof DEV_USERS)[number]

export const DEV_CHARACTERS = [
  { id: "fox", name: "Fox", species: "Fox", bio: "A fox with blue eyes." },
  { id: "wolf", name: "Wolf", species: "Wolf", bio: "A lone wolf." },
] as const

export const Roles = ["owner", "editor", "viewer"] as const
export type Role = (typeof Roles)[number]

/** Alice owns both characters, Bob can edit them, and Charlie can only read. */
export const DEV_ROLES: Record<DevUser, Role> = {
  alice: "owner",
  bob: "editor",
  charlie: "viewer",
}
