// Package docs embeds the committed OpenAPI document served at
// /database/q/openapi.
package docs

import _ "embed"

// OpenAPI is the OpenAPI 3.1.0 document of qits-database.
//
//go:embed openapi.yml
var OpenAPI []byte
