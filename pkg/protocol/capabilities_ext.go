package protocol

// Extended commercial capabilities for Data API, Hosted Fusebox MCP Server, and Enterprise SSO.
const (
	CapDataAPI    = "data_api"
	CapFuseboxMCP = "fusebox_mcp"
	CapSSOSAML    = "sso_saml"
)

// Additional header & error code constants for Proxy Fleet and Scoped API Keys.
const (
	HeaderProxyID            = "X-Fusebox-Proxy-Id"
	ErrCodeInvalidAPIKey     = "fusebox_invalid_api_key"
	ErrCodeInsufficientScope = "fusebox_insufficient_scope"
)
