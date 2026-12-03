package utils

import "math/rand"

func SimulateHealth() bool {
	// Randomly simulate dead/alive state for demo/testing
	return rand.Intn(10) > 1
}
