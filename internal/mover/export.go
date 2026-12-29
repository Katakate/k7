// Copyright 2026 Katakate. Licensed under the Apache License, Version 2.0.
package mover

import (
	"fmt"
	"strings"
)

func Transport(parameters map[string]string) (string, error) {
	transport := parameters["transport"]
	if transport != "file" && transport != "s3" {
		return "", fmt.Errorf("snapshot class transport %q is not file or s3", transport)
	}
	return transport, nil
}
func FilePath(parameters map[string]string) (string, error) {
	path := parameters["path"]
	if path == "" || !strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("file export requires an absolute path parameter")
	}
	return path, nil
}
