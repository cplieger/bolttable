package bolttable

func ContractErrorWithCause(differences []Difference, cause *CallbackError) *ContractError {
	return &ContractError{Differences: differences, cause: cause}
}
