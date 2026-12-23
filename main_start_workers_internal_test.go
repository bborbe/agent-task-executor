// Copyright (c) 2026 Benjamin Borbe All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package main

import (
	"context"
	"strings"
	"testing"
)

// TestValidateRejectsNegativeStartWorkers pins the startup gate: a negative
// START_WORKERS must fail validation rather than reaching the starter pool.
func TestValidateRejectsNegativeStartWorkers(t *testing.T) {
	a := &application{StartWorkers: -1, VaultName: "shared"}
	err := a.validate(context.Background())
	if err == nil {
		t.Fatal("validate accepted StartWorkers=-1")
	}
	if !strings.Contains(err.Error(), "start-workers") {
		t.Fatalf("error = %v, want start-workers", err)
	}
}
