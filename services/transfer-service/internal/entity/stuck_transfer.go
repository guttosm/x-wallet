package entity

// StuckTransfer is a transfer the watchdog just sent to review.
type StuckTransfer struct {
	// The transfer.
	ID string
	// The state it was stuck in.
	Status TransferStatus
}
