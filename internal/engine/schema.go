package engine

import _ "embed"

// SchemaVersion is the version string a definition must declare. It is
// pinned from the first commit so a file written today keeps loading as the
// format grows, the same discipline the permission rule strings follow.
const SchemaVersion = "v1"

//go:embed schema/agent.v1.schema.json
var schemaV1 []byte

// Schema returns the published JSON Schema for the agent definition
// format. It is embedded in the binary, so `agentworker agent validate`
// works offline and third-party tooling can read the same contract the
// loader enforces.
//
// The returned slice is a copy. Callers cannot corrupt the embedded copy
// for everyone else in the process.
func Schema() []byte {
	out := make([]byte, len(schemaV1))
	copy(out, schemaV1)
	return out
}
