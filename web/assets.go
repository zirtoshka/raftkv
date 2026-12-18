// Package web embeds the dashboard into the Gateway binary.
package web

import (
	"embed"
	"io/fs"
)

//go:embed static
var assets embed.FS

func Static() fs.FS {
	static, err := fs.Sub(assets, "static")
	if err != nil {
		panic(err)
	}
	return static
}
