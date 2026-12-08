import { ApplicationDefinition } from "./app/AppReplicas.ts"
import * as Definition from "./replication/Definition.ts"

export const ApplicationLog = Definition.eventLogSchema(ApplicationDefinition)
