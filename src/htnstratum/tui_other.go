//go:build !windows

package htnstratum

func enableVT() func() { return func() {} }
