package kafka

// Exposes the record conversion to the external test package.
var (
	ToRecord  = toRecord
	ToMessage = toMessage
)
