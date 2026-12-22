package spool

import (
	"errors"
	"os"
	"testing"
)

func TestWithRoot_FunctionFails_ClosesTheRootAndReturnsItsError(t *testing.T) {
	// Catches: a root that stays open on the error path and leaks a descriptor per failed call.
	s := &Spool{root: t.TempDir()}
	failure := errors.New("fn failed")
	var seen *os.Root
	err := s.withRoot("test", func(root *os.Root) error {
		seen = root
		return failure
	})
	if err != failure {
		t.Fatalf("err = %v, want the error of fn unchanged", err)
	}
	if _, statErr := seen.Stat("."); statErr == nil {
		t.Fatal("root is still open after fn returned an error")
	}
}

func TestWithRoot_FunctionSucceeds_ClosesTheRoot(t *testing.T) {
	// Catches: a root that stays open on the success path.
	s := &Spool{root: t.TempDir()}
	var seen *os.Root
	if err := s.withRoot("test", func(root *os.Root) error {
		seen = root
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, statErr := seen.Stat("."); statErr == nil {
		t.Fatal("root is still open after fn returned")
	}
}

func TestWithRoot_RootMissing_NamesTheOperationAndSkipsFn(t *testing.T) {
	// Catches: a missing root that runs fn with a nil root, or an error without the operation.
	s := &Spool{root: t.TempDir() + "/missing"}
	called := false
	err := s.withRoot("exists x", func(*os.Root) error {
		called = true
		return nil
	})
	if called || err == nil || err.Error()[:len("spool: exists x: ")] != "spool: exists x: " {
		t.Fatalf("called = %v, err = %v", called, err)
	}
}
