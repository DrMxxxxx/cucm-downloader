//go:build linux

package main

import "syscall"

// serviceUmask keeps group write access on the logs tree: the Elastic Agent shares the group and
// must be able to delete the files it has read.
const serviceUmask = 0o007

// setServiceUmask sets the process umask to serviceUmask. It never fails on Linux.
func setServiceUmask() error {
	syscall.Umask(serviceUmask)
	return nil
}
