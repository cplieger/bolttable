package bolttable

// ContractErrorWithCause is a *ContractError whose first callback finding
// failed with cause, as an open's plan pass builds it.
func ContractErrorWithCause(tables []TableDifference, storedBuild string, cause *CallbackError) *ContractError {
	return &ContractError{Tables: tables, StoredBuild: storedBuild, cause: cause}
}
