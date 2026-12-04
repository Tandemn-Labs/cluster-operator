/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package utils

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
)

// DynamoCRDPath uses the same upstream schema version as the imported Go API.
func DynamoCRDPath() (string, error) {
	output, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}",
		"github.com/ai-dynamo/dynamo/deploy/operator").CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("locating Dynamo module: %s: %w", output, err)
	}
	return filepath.Join(strings.TrimSpace(string(output)), "config", "crd", "bases",
		"nvidia.com_dynamographdeployments.yaml"), nil
}
