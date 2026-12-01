package streampolicy

// AuthorizeMappingControl checks query and mapping management grants for the
// same principal and scope in one policy snapshot. Use it for applying mappings
// and reading their build status.
func (e *Engine) AuthorizeMappingControl(principal string, scope Scope) error {
	_, _, err := e.admit(principal, scope, manageMappings)
	return err
}
