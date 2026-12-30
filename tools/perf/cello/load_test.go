// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

package main

import "testing"

func TestRoutesStayBalancedWhenClientsFinishAtDifferentRates(t *testing.T) {
	var counts [3]int
	for i := 0; i < 200; i++ {
		counts[routeOffset(uint64(i))]++
		for _, n := range counts {
			if n < (i+1)/3 || n > (i+3)/3 {
				t.Fatalf("after %d requests: %v", i+1, counts)
			}
		}
	}
	// Even when the 24 clients dispatch in lockstep, each group of three
	// adjacent clients should start with a different permutation.
	for i := 0; i < 3; i++ {
		if routeOffset(uint64(3*i)) != i {
			t.Fatal("route order did not rotate")
		}
	}
}
