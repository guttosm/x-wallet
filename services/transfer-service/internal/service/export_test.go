package service

// Exposes the clock of the service to the external test package.
var Now = now

// SagaOutcome exposes how a final state ends the saga, for the metrics.
var SagaOutcome = sagaOutcome

// FailureCode exposes the code a failed transfer is logged with.
var FailureCode = failureCode
