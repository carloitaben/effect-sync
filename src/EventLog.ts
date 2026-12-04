import { ApplicationDefinition } from "./replication/ApplicationReplicaContract.ts"
import * as Definition from "./replication/Definition.ts"

export const ApplicationLog = Definition.eventLogSchema(ApplicationDefinition)
