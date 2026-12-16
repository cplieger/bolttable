package bolttable

// ContractErrorWithCause is a *ContractError whose first callback finding
// failed with cause, as an open's plan pass builds it.
func ContractErrorWithCause(differences []Difference, cause *CallbackError) *ContractError {
	return &ContractError{Differences: differences, cause: cause}
}
