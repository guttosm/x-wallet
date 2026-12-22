package entity

// Statuses returns every state a transfer can be in.
//
// It returns the states, in the order a transfer goes through them.
func Statuses() []TransferStatus {
	return append([]TransferStatus(nil), allStatuses...)
}
